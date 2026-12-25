package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
)

// Configuration is resolved and validated by the coordinator.
type config struct {
	Operation, URL, Topic, Compression, Payload     string
	Messages, Warmup, Size, Partitions, Concurrency int
	Batching                                        bool
	BatchSize                                       int `json:"batch_size"`
	BatchDelayMS                                    int `json:"batch_delay_ms"`
	ReceiverQueue                                   int `json:"receiver_queue"`
	TimeoutMS                                       int `json:"timeout_ms"`
}

type result struct {
	Messages   int           `json:"messages"`
	DurationUS int64         `json:"duration_us"`
	LatencyUS  map[int64]int `json:"latency_us,omitempty"`
}

type completion struct {
	ended     time.Time
	latencies map[int64]int
	err       error
}

func share(count, workers, index int) int {
	return count/workers + btoi(index < count%workers)
}

func btoi(value bool) int {
	if value {
		return 1
	}
	return 0
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		return err
	}
	var c config
	if err = json.Unmarshal(data, &c); err != nil {
		return err
	}
	client, err := pulsar.NewClient(pulsar.ClientOptions{
		URL: c.URL, OperationTimeout: time.Duration(c.TimeoutMS) * time.Millisecond,
		ConnectionTimeout: time.Duration(c.TimeoutMS) * time.Millisecond,
	})
	if err != nil {
		return err
	}
	defer client.Close()
	var output result
	switch c.Operation {
	case "producer":
		output, err = produce(client, c)
	case "consumer":
		output, err = consume(client, c)
	case "prepare":
		for partition := 0; partition < c.Partitions; partition++ {
			part := c
			part.Topic = fmt.Sprintf("%s-partition-%d", c.Topic, partition)
			part.Messages = share(c.Messages, c.Partitions, partition) + share(c.Warmup, c.Partitions, partition)
			part.Warmup = 0
			// Establish a durable cursor before publishing so retention settings cannot discard the backlog.
			consumer, subErr := subscribe(client, part, part.Topic)
			if subErr != nil {
				return subErr
			}
			consumer.Close()
			if _, err = produce(client, part); err != nil {
				return err
			}
			output.Messages += part.Messages
		}
	default:
		return fmt.Errorf("unknown operation: %s", c.Operation)
	}
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(output)
}

func produce(client pulsar.Client, c config) (result, error) {
	compression := pulsar.NoCompression
	if c.Compression == "zstd" {
		compression = pulsar.ZSTD
	}
	producer, err := client.CreateProducer(pulsar.ProducerOptions{
		Topic: c.Topic, MaxPendingMessages: c.Concurrency, DisableBlockIfQueueFull: true,
		DisableBatching: !c.Batching, BatchingMaxMessages: uint(c.BatchSize),
		BatchingMaxPublishDelay: time.Duration(c.BatchDelayMS) * time.Millisecond,
		SendTimeout:             time.Duration(c.TimeoutMS) * time.Millisecond, CompressionType: compression,
	})
	if err != nil {
		return result{}, err
	}
	defer producer.Close()
	payload := make([]byte, c.Size)
	if c.Payload == "high-entropy" {
		state := uint32(0xA5A5A5A5)
		for i := range payload {
			state ^= state << 13
			state ^= state >> 17
			state ^= state << 5
			payload[i] = byte(state >> 24)
		}
	}
	phase := func(count int, measured bool) (result, error) {
		workers := min(c.Concurrency, count)
		ready, done := make(chan struct{}, workers), make(chan completion, workers)
		start := make(chan struct{})
		for worker := 0; worker < workers; worker++ {
			go func(n int) {
				latencies := make(map[int64]int)
				ack := make(chan error, 1)
				ready <- struct{}{}
				<-start
				for i := 0; i < n; i++ {
					before := time.Now()
					// Send() forces a flush in the Go client; async + await preserves batching.
					producer.SendAsync(context.Background(), &pulsar.ProducerMessage{Payload: payload},
						func(_ pulsar.MessageID, _ *pulsar.ProducerMessage, err error) { ack <- err })
					err := <-ack
					elapsed := time.Since(before).Microseconds()
					if err != nil {
						done <- completion{err: err}
						return
					}
					latencies[elapsed]++
				}
				done <- completion{ended: time.Now(), latencies: latencies}
			}(share(count, workers, worker))
		}
		for i := 0; i < workers; i++ {
			<-ready
		}
		if measured {
			monitor("START")
		}
		started := time.Now()
		close(start)
		output := result{Messages: count, LatencyUS: make(map[int64]int)}
		var failure error
		completions := make([]completion, 0, workers)
		for i := 0; i < workers; i++ {
			finished := <-done
			if finished.err != nil {
				failure = finished.err
				continue
			}
			output.DurationUS = max(output.DurationUS, finished.ended.Sub(started).Microseconds())
			completions = append(completions, finished)
		}
		if measured {
			monitor("STOP")
		}
		for _, finished := range completions {
			for bucket, n := range finished.latencies {
				output.LatencyUS[bucket] += n
			}
		}
		return output, failure
	}
	if _, err := phase(c.Warmup, false); err != nil {
		return result{}, err
	}
	return phase(c.Messages, c.Operation != "prepare")
}

func subscribe(client pulsar.Client, c config, topic string) (pulsar.Consumer, error) {
	return client.Subscribe(pulsar.ConsumerOptions{
		Topic: topic, SubscriptionName: "benchmark", Type: pulsar.Shared,
		SubscriptionInitialPosition: pulsar.SubscriptionPositionEarliest, ReceiverQueueSize: c.ReceiverQueue,
	})
}

func consume(client pulsar.Client, c config) (result, error) {
	consumers := make([]pulsar.Consumer, 0, c.Partitions)
	defer func() {
		for _, consumer := range consumers {
			consumer.Close()
		}
	}()
	for partition := 0; partition < c.Partitions; partition++ {
		consumer, err := subscribe(client, c, fmt.Sprintf("%s-partition-%d", c.Topic, partition))
		if err != nil {
			return result{}, err
		}
		consumers = append(consumers, consumer)
	}
	ready := make(chan error, c.Partitions)
	done := make(chan completion, c.Partitions)
	start := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(c.TimeoutMS)*time.Millisecond)
	defer cancel()
	for partition, consumer := range consumers {
		go func(partition int, consumer pulsar.Consumer) {
			warmup := share(c.Warmup, c.Partitions, partition)
			count := share(c.Messages, c.Partitions, partition)
			for i := 0; i < warmup; i++ {
				message, err := consumer.Receive(ctx)
				if err == nil {
					err = consumer.Ack(message)
				}
				if err != nil {
					ready <- err
					return
				}
			}
			// Hold the first measured delivery at a barrier, just like the Elixir callback.
			message, err := consumer.Receive(ctx)
			ready <- err
			if err != nil {
				return
			}
			<-start
			for i := 0; i < count; i++ {
				if i > 0 {
					message, err = consumer.Receive(ctx)
				}
				if err == nil && len(message.Payload()) != c.Size {
					err = fmt.Errorf("unexpected payload size")
				}
				if err == nil {
					err = consumer.Ack(message)
				}
				if err != nil {
					done <- completion{err: err}
					return
				}
			}
			done <- completion{ended: time.Now()}
		}(partition, consumer)
	}
	for range consumers {
		if err := <-ready; err != nil {
			close(start)
			return result{}, err
		}
	}
	monitor("START")
	started := time.Now()
	close(start)
	output := result{Messages: c.Messages}
	for range consumers {
		finished := <-done
		if finished.err != nil {
			return result{}, finished.err
		}
		output.DurationUS = max(output.DurationUS, finished.ended.Sub(started).Microseconds())
	}
	monitor("STOP")
	return output, nil
}

var control = bufio.NewReader(os.Stdin)

func monitor(event string) {
	if os.Getenv("MEASURE_CGROUP") != "1" {
		return
	}
	fmt.Println("BENCHMARK_" + event)
	line, err := control.ReadString('\n')
	if err != nil || line != "continue\n" {
		panic("monitor handshake failed")
	}
}

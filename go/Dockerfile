FROM golang:1.24.13-bookworm AS build
WORKDIR /src
COPY go/go.mod go/go.sum ./
RUN go mod download
COPY go/main.go ./
RUN go build -o /benchmark .
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends python3 ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /benchmark /benchmark
COPY scripts/monitor.py /monitor.py
ENTRYPOINT ["python3", "/monitor.py", "/benchmark"]

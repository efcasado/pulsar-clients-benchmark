FROM golang:1.26-bookworm AS build
WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY main.go ./
RUN go build -o /benchmark .

FROM debian:bookworm-slim
COPY --from=build /benchmark /benchmark
ENTRYPOINT ["/benchmark"]

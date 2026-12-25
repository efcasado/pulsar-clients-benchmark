FROM elixir:1.20.0-otp-29-slim AS base
RUN apt-get update && apt-get install -y --no-install-recommends python3 build-essential cmake git ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
RUN mix local.hex --force && mix local.rebar --force
COPY elixir/mix.exs elixir/mix.lock ./
COPY elixir/benchmark.exs ./
COPY scripts/monitor.py /monitor.py
ENTRYPOINT ["python3", "/monitor.py", "mix", "run", "--no-compile", "/app/benchmark.exs"]
FROM base AS local
COPY --from=pulsar_local / /client
ENV PULSAR_ELIXIR_PATH=/client
RUN mix deps.get && mix compile
FROM base AS released
RUN mix deps.get && mix compile

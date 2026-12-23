# Hyperliquid Kafka Producer

[![CI](https://github.com/stitch80-trading-system/hyperliquid-kafka-producer/actions/workflows/ci.yml/badge.svg?branch=develop)](https://github.com/stitch80-trading-system/hyperliquid-kafka-producer/actions/workflows/ci.yml)

> [!WARNING]
> **Portfolio project. Not for real trading.**
> This repository is part of a trading system built as a systems-engineering example.
> It is not financial advice and must not be used to trade real money. The strategy it
> implements was reviewed and **failed** its own pre-registered test
> ([review](https://github.com/stitch80-trading-system/docs/blob/main/reports/2026-12-22-ema-wave-go-no-go-review.md)).
> The system only generates signals; it contains no order-execution code. It is provided
> as is, with no warranty, and the author accepts no liability for any use of it.

Streams Hyperliquid WebSocket market data into Kafka.

Part of a multi-repository system; the architecture and reports are in the [docs repository](https://github.com/stitch80-trading-system/docs).

## What it does

A standalone Kotlin application (no web framework). On start it loads recent candles over
REST so that downstream indicators are not cold, then subscribes to the Hyperliquid candle
WebSocket and publishes the updates to Kafka as Avro. The default configuration covers
BTC, ETH, SOL and seven HIP-3 assets on 1h, 4h and 1d.

## How it works

```mermaid
flowchart LR
    R[Hyperliquid REST /info] -- "warmup and gap backfill: candleSnapshot" --> A[Producer]
    W[Hyperliquid WebSocket] -- "candle updates" --> A
    A -- "Avro" --> K[(Kafka)]
    A -. schema .-> SR[Schema Registry]
    K -- "raw.hyperliquid.klines.*" --> P[Processing core]
    A -- ":8087/metrics" --> M[Prometheus]
```

Startup order: load config, start the metrics server, create missing topics, run the warmup
and flush, then connect the WebSocket. If any of these steps fails, for example a topic cannot
be created or warmup gives up, the process logs the error and exits with status 1.

- **Warmup.** `POST https://api.hyperliquid.xyz/info` with `type: candleSnapshot`, 50 days
  back by default, one coin and interval at a time, 1100 ms between pages (20 weight per call
  out of 1200 per minute). The range is walked in windows of 500 candles that advance by time,
  so an empty or short response does not end it. Only candles that have already closed are
  published, once each and oldest first. A series with fewer candles than the time range
  implies is reported in a WARN line. A request that fails with an IO error, 429 or 5xx is tried
  up to 5 times, waiting 1, 2, 4 and 8 s; other errors fail at once. All
  series are fetched before any is published, so a warmup that fails publishes nothing.
- **Streaming.** `wss://api.hyperliquid.xyz/ws`, one `candle` subscription per coin and
  interval on a single connection. Reconnects with exponential backoff from 1 s to 30 s.
- **Gap backfill.** Candles that closed without their final values being published are
  fetched over REST after every connect, and whenever a live update is for a later candle than
  the next one expected. They are published before the live updates of that coin and interval,
  which are held back meanwhile. For a skipped candle found on the stream, one response is
  accepted even if candles are missing, with a WARN. A failed request is logged at ERROR and retried
  with the same backoff until it succeeds. A response with candles still missing is retried
  too; after five such responses the gap is accepted with a WARN. An update for a candle that
  is already published as closed is dropped. Backfill uses `warmup.rest-base-url` and
  `warmup.request-delay-ms` and `warmup.close-margin-ms`, also when warmup is disabled.
- **Closing time.** Warmup and backfill treat a candle as closed once its close time is more
  than `warmup.close-margin-ms` in the past by the local clock. In a backfill, a newer candle
  on the stream also proves the older ones closed. A backfill that starts within the margin
  after a candle's end waits for the margin to pass.
- **Closed candles.** Hyperliquid does not mark a candle as closed. Live and backfilled
  records are sent with `isClosed = false`, and the processing core treats a candle as closed
  when an update with a later open time arrives. Warmup records are sent with `isClosed = true`.
- **Topics.** `raw.hyperliquid.klines.<coin>.<interval>`, lowercased, with `:` replaced by
  `_` (`raw.hyperliquid.klines.xyz_gold.1h`). Created with 3 partitions, replication factor 1
  and 7 days of retention; existing topics are not altered.
- **Records.** Schema [`KlineEvent.avsc`](src/main/resources/avro/KlineEvent.avsc). The key is
  the uppercase coin. Fields Hyperliquid does not provide are `"0"`. Warmup records carry
  `X-Warmup`, and the first of each coin and interval also `X-Warmup-Reset`.
- **Delivery.** `acks=all`, idempotent producer, snappy. Sends are asynchronous; failures are
  logged and counted.

## Configuration

[`application.conf`](src/main/resources/application.conf) (HOCON), under `app`:

| Key | Default | Environment variable |
|---|---|---|
| `hyperliquid.ws-url` | `wss://api.hyperliquid.xyz/ws` | `HYPERLIQUID_WS_URL` |
| `hyperliquid.coins` | 10 coins | |
| `hyperliquid.kline-intervals` | `1h`, `4h`, `1d` | |
| `kafka.bootstrap-servers` | `localhost:9092` | `KAFKA_BOOTSTRAP_SERVERS` |
| `kafka.schema-registry-url` | `http://localhost:8081` | `SCHEMA_REGISTRY_URL` |
| `kafka.kline-topic-prefix` | `raw.hyperliquid.klines` | |
| `kafka.topics.replication-factor` | `1` | `KAFKA_REPLICATION_FACTOR` |
| `warmup.enabled` | `true` | `WARMUP_ENABLED` |
| `warmup.start-offset` | `50d` (or an ISO timestamp) | `WARMUP_START_OFFSET` |
| `warmup.rest-base-url` | `https://api.hyperliquid.xyz` | `HYPERLIQUID_REST_BASE_URL` |
| `warmup.request-delay-ms` | `1100` | `WARMUP_REQUEST_DELAY_MS` |
| `warmup.max-attempts` | `5` | `WARMUP_MAX_ATTEMPTS` |
| `warmup.close-margin-ms` | `2000` | `WARMUP_CLOSE_MARGIN_MS` |
| `metrics.enabled` | `true` | `METRICS_ENABLED` |
| `metrics.port` | `8087` | `METRICS_PORT` |

Supported kline intervals are `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h`,
`1d`, `3d` and `1w`. Any other value, including `1M`, stops startup.

`application.conf` also references `HYPERLIQUID_COINS` and `HYPERLIQUID_KLINE_INTERVALS`, but
setting either one stops startup with a `WrongType` error: the value arrives as a string, and
both keys are read as lists (neither `BTC,ETH` nor `["BTC","ETH"]` is parsed). To override a
list, set indexed system properties, for example with the installed distribution:

```bash
./gradlew installDist
JAVA_OPTS="-Dapp.hyperliquid.coins.0=BTC -Dapp.hyperliquid.coins.1=xyz:GOLD" \
  build/install/hyperliquid-kafka-producer/bin/hyperliquid-kafka-producer
```

## Build, run, test

It needs a JDK 17 toolchain, and at run time Kafka and a Confluent Schema Registry, both in
the Compose stack of the [devops repository](https://github.com/stitch80-trading-system/devops).

```bash
./gradlew build   # compile and package
./gradlew run     # start the producer; Ctrl+C flushes and stops
```

`./gradlew build` also runs the tests, which need no network or Kafka; CI runs the same.

Metrics at `http://localhost:8087/metrics` include `hyperliquid_producer_kafka_records_sent_total`,
`..._records_failed_total`, `..._websocket_messages_processed_total`,
`..._websocket_reconnects_total` and the standard JVM and process metrics.

## Known limitations

- The published position is kept in memory only, so after a restart the candles that closed
  while the producer was stopped come from warmup alone. A processing core with state processes
  the warmup candles newer than its last processed one, so catch-up reaches only as far back as
  `warmup.start-offset`; a longer outage leaves a gap, which the core logs as a warning. With
  `warmup.enabled = false` those candles are not published, and the candle that was in progress at
  shutdown can still be buffered in the core and be closed with its partial values by the next
  candle.
- A Kafka send that fails asynchronously is logged and counted, but the record is not sent
  again.

## License

[MIT](LICENSE)

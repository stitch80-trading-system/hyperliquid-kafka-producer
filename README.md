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
WebSocket and publishes every update to Kafka as Avro. The default configuration covers
BTC, ETH, SOL and seven HIP-3 assets on 1h, 4h and 1d.

## How it works

```mermaid
flowchart LR
    R[Hyperliquid REST /info] -- "warmup: candleSnapshot" --> A[Producer]
    W[Hyperliquid WebSocket] -- "candle updates" --> A
    A -- "Avro" --> K[(Kafka)]
    A -. schema .-> SR[Schema Registry]
    K -- "raw.hyperliquid.klines.*" --> P[Processing core]
    A -- ":8087/metrics" --> M[Prometheus]
```

Startup order: load config, start the metrics server, create missing topics, run the warmup
and flush, then connect the WebSocket.

- **Warmup.** `POST https://api.hyperliquid.xyz/info` with `type: candleSnapshot`, 50 days
  back by default, one coin and interval at a time, 1100 ms between pages (20 weight per call
  out of 1200 per minute). The next page starts after the last candle's close time.
- **Streaming.** `wss://api.hyperliquid.xyz/ws`, one `candle` subscription per coin and
  interval on a single connection. Reconnects with exponential backoff from 1 s to 30 s.
- **Closed candles.** Hyperliquid does not mark a candle as closed. Live records are sent
  with `isClosed = false`, and the processing core treats a candle as closed when an update
  with a new open time arrives.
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
| `metrics.enabled` | `true` | `METRICS_ENABLED` |
| `metrics.port` | `8087` | `METRICS_PORT` |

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

The repository has no automated tests; CI only checks that it builds.

Metrics at `http://localhost:8087/metrics` include `hyperliquid_producer_kafka_records_sent_total`,
`..._records_failed_total`, `..._websocket_messages_processed_total`,
`..._websocket_reconnects_total` and the standard JVM and process metrics.

## Known limitations

- Warmup stops at the first empty or short page. The
  [historical loader](https://github.com/stitch80-trading-system/hyperliquid-historical-data-loader)
  found that the API can return such pages before the end of the data, so warmup can be
  incomplete without an error. The effect on warmup was found by code reading, not reproduced.
- The warmup also publishes the still-open candle, marked as closed. The processing core would
  process it at once and again when the live stream closes it, counting it twice in indicator
  state. Found by code reading, not reproduced.
- Candles that close while the WebSocket is disconnected are not backfilled on reconnect.
- A failure to create a topic is logged and startup continues, so records for that topic would
  then fail to send. Found by code reading, not reproduced.

## License

[MIT](LICENSE)

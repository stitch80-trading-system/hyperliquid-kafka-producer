package com.stitch80.warmup

import com.stitch80.config.KafkaConfig
import com.stitch80.config.WarmupConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.kline.CandleTracker
import com.stitch80.kline.closedCandleCount
import com.stitch80.kline.isClosed
import com.stitch80.serialization.KlineAvroMapper
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import mu.KotlinLogging
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.header.internals.RecordHeaders
import java.time.Clock
import java.time.Instant
import java.time.temporal.ChronoUnit

private val logger = KotlinLogging.logger {}

/**
 * Warmup orchestrator: pre-loads historical klines from the Hyperliquid REST API
 * into Kafka topics before the WebSocket starts streaming real-time data.
 *
 * This seeds the indicator state in the downstream processing-core so
 * indicators (RSI, EMA, ATR, etc.) are not cold when the first live
 * candle arrives.
 *
 * Records are published to the same `raw.hyperliquid.klines.<coin>.<interval>`
 * topics used by the WebSocket flow. The processing-core's signal age guard
 * (maxSignalAgeMs) keeps signals of candles older than that limit from being forwarded.
 *
 * Warmup runs synchronously — it completes and flushes before the WebSocket connects,
 * guaranteeing chronological order within each topic partition. It records what it has
 * published in [CandleTracker], so the stream does not send those candles again.
 */
class WarmupService(
    private val warmupConfig: WarmupConfig,
    private val kafkaConfig: KafkaConfig,
    private val kafkaProducer: KafkaAvroProducer,
    private val klineAvroMapper: KlineAvroMapper,
    private val tracker: CandleTracker,
    private val clock: Clock = Clock.systemUTC(),
    private val retryPause: suspend (Long) -> Unit = { delay(it) },
) {
    private val restClient = HyperliquidRestClient(warmupConfig, warmupConfig.maxAttempts, retryPause)

    /**
     * Fetches historical klines for all coin × interval combinations
     * and publishes them to Kafka.
     *
     * @param coins Hyperliquid coin identifiers, e.g. ["BTC", "ETH", "xyz:GOLD"]
     * @param intervals Kline intervals, e.g. ["1h", "4h", "1d"]
     */
    fun execute(coins: List<String>, intervals: List<String>) {
        val startTime = parseStartOffset(warmupConfig.startOffset, clock)
        val endTime = clock.millis()

        logger.info {
            "Warmup starting — ${coins.size} coins × ${intervals.size} intervals, " +
                "range: ${Instant.ofEpochMilli(startTime)} to ${Instant.ofEpochMilli(endTime)}"
        }

        // Every series is fetched before the first one is published, so a warmup that fails
        // publishes nothing. A processing core with state for a series drops only the warmup
        // candles it has already processed and processes the newer ones. Held in memory: with
        // the defaults about 15,500 candles (10 coins, 50 days of 1h, 4h and 1d); it grows
        // with the number of coins, the range and shorter intervals.
        val fetched = coins.flatMap { coin ->
            intervals.map { interval -> fetch(coin, interval, startTime) }
        }

        val totalRecords = fetched.sumOf { publish(it, startTime) }

        // Ensure all warmup records are written before WebSocket starts
        kafkaProducer.flush()

        logger.info { "Warmup complete — $totalRecords total records published and flushed" }
    }

    private class FetchedSeries(
        val coin: String,
        val interval: String,
        val requestedAt: Long,
        val klines: List<KlineData>,
    )

    private fun fetch(coin: String, interval: String, startTime: Long): FetchedSeries {
        // Taken before the request: a candle that closes while it is in flight may
        // come back with partial values, so it must still count as open.
        val now = clock.millis()
        val klines = runBlocking {
            restClient.fetchKlines(coin, interval, startTime, now).toList()
        }
        // The response includes the candle that is still forming
        return FetchedSeries(coin, interval, now, klines.filter { isClosed(it.closeTime, now, warmupConfig.closeMarginMs) })
    }

    /** Returns the number of records published. */
    private fun publish(series: FetchedSeries, startTime: Long): Long {
        val coin = series.coin
        val interval = series.interval
        val topic = kafkaConfig.klineTopic(coin, interval)
        var count = 0L
        var countInRange = 0L
        var firstRecord = true

        for (kline in series.klines) {
            tracker.publishClosed(coin, interval, kline.openTime) {
                val avroRecord = toAvroRecord(kline, coin, interval)

                // Tag ALL warmup candles with X-Warmup header so the processor
                // can distinguish them from live candles. The first candle of each
                // (coin, interval) additionally gets X-Warmup-Reset to trigger
                // state reset in backtest mode.
                val headers = RecordHeaders().apply {
                    add(WARMUP_HEADER, "true".toByteArray())
                    if (firstRecord) {
                        firstRecord = false
                        add(RESET_STATE_HEADER, "true".toByteArray())
                    }
                }

                kafkaProducer.send(topic, coin.uppercase(), avroRecord, headers)
                count++
                if (kline.openTime >= startTime) countInRange++
            }
        }

        logger.info { "Warmup: published $count klines to $topic" }
        val implied = closedCandleCount(interval, startTime, series.requestedAt - warmupConfig.closeMarginMs)
        if (countInRange < implied) {
            logger.warn {
                "Warmup incomplete for $coin/$interval — published $countInRange of $implied " +
                    "candles implied by the time range"
            }
        }
        return count
    }

    /**
     * Converts a REST API kline response to an Avro GenericRecord
     * matching the KlineEvent schema used by the WebSocket flow.
     */
    private fun toAvroRecord(kline: KlineData, coin: String, interval: String): GenericRecord {
        return GenericData.Record(klineAvroMapper.schema).apply {
            put("symbol", coin.uppercase())
            put("eventTime", kline.closeTime)       // No WebSocket event time for REST data; use closeTime
            put("interval", interval)
            put("openTime", kline.openTime)
            put("closeTime", kline.closeTime)
            put("open", kline.open)
            put("high", kline.high)
            put("low", kline.low)
            put("close", kline.close)
            put("baseVolume", kline.volume)
            put("quoteVolume", "0")                  // Not provided by Hyperliquid
            put("numberOfTrades", kline.numberOfTrades)
            put("isClosed", true)                    // All historical candles are closed
            put("takerBuyBaseVolume", "0")            // Not provided by Hyperliquid
            put("takerBuyQuoteVolume", "0")           // Not provided by Hyperliquid
            put("ingestionTime", clock.millis())
        }
    }

    companion object {
        /** Kafka header present on ALL warmup candles — lets the processor identify warmup data. */
        const val WARMUP_HEADER = "X-Warmup"

        /** Kafka header on the FIRST warmup candle per (coin, interval) — triggers state reset in backtest. */
        const val RESET_STATE_HEADER = "X-Warmup-Reset"

        /**
         * Parses the start-offset config value into an epoch millisecond timestamp.
         *
         * Supports two formats:
         *   - Relative duration: "30d", "7d", "90d" -> parsed as days before now
         *   - ISO timestamp: "2024-06-01T00:00:00Z" -> absolute start time
         */
        fun parseStartOffset(offset: String, clock: Clock = Clock.systemUTC()): Long {
            // Try relative format first: digits followed by 'd' (days)
            val daysMatch = Regex("""^(\d+)d$""").matchEntire(offset.trim())
            if (daysMatch != null) {
                val days = daysMatch.groupValues[1].toLong()
                return clock.instant().minus(days, ChronoUnit.DAYS).toEpochMilli()
            }

            // Try ISO timestamp format
            return try {
                Instant.parse(offset.trim()).toEpochMilli()
            } catch (e: Exception) {
                throw IllegalArgumentException(
                    "Invalid warmup start-offset: '$offset'. " +
                        "Expected relative duration (e.g. '50d') or ISO timestamp (e.g. '2024-06-01T00:00:00Z')"
                )
            }
        }
    }
}

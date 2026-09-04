package com.stitch80.warmup

import com.stitch80.config.KafkaConfig
import com.stitch80.config.WarmupConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.serialization.KlineAvroMapper
import kotlinx.coroutines.runBlocking
import mu.KotlinLogging
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.header.internals.RecordHeaders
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
 * (maxSignalAgeMs) ensures these historical records don't generate live signals.
 *
 * Warmup runs synchronously — it completes and flushes before the WebSocket connects,
 * guaranteeing chronological order within each topic partition.
 */
class WarmupService(
    private val warmupConfig: WarmupConfig,
    private val kafkaConfig: KafkaConfig,
    private val kafkaProducer: KafkaAvroProducer,
    private val klineAvroMapper: KlineAvroMapper,
) {
    private val restClient = HyperliquidRestClient(warmupConfig)

    /**
     * Fetches historical klines for all coin × interval combinations
     * and publishes them to Kafka.
     *
     * @param coins Hyperliquid coin identifiers, e.g. ["BTC", "ETH", "xyz:GOLD"]
     * @param intervals Kline intervals, e.g. ["1h", "4h", "1d"]
     */
    fun execute(coins: List<String>, intervals: List<String>) {
        val startTime = parseStartOffset(warmupConfig.startOffset)
        val endTime = System.currentTimeMillis()

        logger.info {
            "Warmup starting — ${coins.size} coins × ${intervals.size} intervals, " +
                "range: ${Instant.ofEpochMilli(startTime)} to ${Instant.ofEpochMilli(endTime)}"
        }

        var totalRecords = 0L

        for (coin in coins) {
            for (interval in intervals) {
                val topic = kafkaConfig.klineTopic(coin, interval)
                var count = 0L
                var firstRecord = true

                runBlocking {
                    restClient.fetchKlines(coin, interval, startTime, endTime).collect { kline ->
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
                    }
                }

                logger.info { "Warmup: published $count klines to $topic" }
                totalRecords += count
            }
        }

        // Ensure all warmup records are written before WebSocket starts
        kafkaProducer.flush()

        logger.info { "Warmup complete — $totalRecords total records published and flushed" }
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
            put("ingestionTime", System.currentTimeMillis())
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
        fun parseStartOffset(offset: String): Long {
            // Try relative format first: digits followed by 'd' (days)
            val daysMatch = Regex("""^(\d+)d$""").matchEntire(offset.trim())
            if (daysMatch != null) {
                val days = daysMatch.groupValues[1].toLong()
                return Instant.now().minus(days, ChronoUnit.DAYS).toEpochMilli()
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

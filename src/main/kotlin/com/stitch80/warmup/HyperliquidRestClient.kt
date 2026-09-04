package com.stitch80.warmup

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.stitch80.config.WarmupConfig
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import mu.KotlinLogging
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.util.concurrent.TimeUnit

private val logger = KotlinLogging.logger {}

/**
 * Hyperliquid REST API client for fetching historical kline data during warmup.
 *
 * Uses POST /info with candleSnapshot type. No authentication required.
 * Handles pagination automatically: each request returns up to ~500 candles,
 * so large date ranges are fetched via sequential paginated calls using
 * startTime/endTime windowing.
 *
 * Sequential pagination preserves chronological ordering for Kafka and
 * respects Hyperliquid rate limits (20 weight per candleSnapshot, 1200 weight/min).
 */
class HyperliquidRestClient(
    private val config: WarmupConfig,
) {
    private val objectMapper: ObjectMapper = jacksonObjectMapper()
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()

    /**
     * Fetches historical kline data as a Flow, paginating through the Hyperliquid API.
     *
     * Each emission is a single KlineData record in chronological order.
     * The flow completes when all data for the given time range has been fetched.
     *
     * @param coin  Hyperliquid coin identifier (e.g. "BTC", "ETH", or HIP-3 "xyz:GOLD")
     * @param interval  Kline interval (e.g. "1h", "4h", "1d")
     * @param startTime  Start of time range (epoch ms, inclusive)
     * @param endTime  End of time range (epoch ms, inclusive)
     */
    fun fetchKlines(
        coin: String,
        interval: String,
        startTime: Long,
        endTime: Long,
    ): Flow<KlineData> = flow {
        var cursor = startTime
        var apiCallCount = 0L

        logger.info {
            "Starting kline fetch — coin=$coin, interval=$interval, " +
                "startTime=$startTime, endTime=$endTime"
        }

        while (cursor < endTime) {
            val batch = fetchBatch(coin, interval, cursor, endTime)
            apiCallCount++

            if (batch.isEmpty()) {
                logger.info { "Empty batch received at cursor=$cursor — no more data available" }
                break
            }

            logger.debug {
                "Batch $apiCallCount: fetched ${batch.size} klines " +
                    "(${batch.first().openTime} -> ${batch.last().closeTime})"
            }

            for (kline in batch) {
                emit(kline)
            }

            // Move cursor past the last kline's close time to avoid duplicates
            cursor = batch.last().closeTime + 1

            // If we got fewer records than expected, we've likely reached the end
            if (batch.size < config.maxCandlesPerRequest) {
                logger.info { "Received partial batch (${batch.size} < ${config.maxCandlesPerRequest}) — data complete" }
                break
            }

            // Delay between calls to respect Hyperliquid rate limits
            // candleSnapshot = 20 weight, limit = 1200/min → ~60 req/min max
            delay(config.requestDelayMs)
        }

        logger.info { "Kline fetch complete — $apiCallCount API call(s) made for $coin/$interval" }
    }

    /**
     * Fetches a single batch of candles from the Hyperliquid API.
     *
     * Hyperliquid uses POST /info with JSON body:
     * {
     *   "type": "candleSnapshot",
     *   "req": { "coin": "BTC", "interval": "1h", "startTime": ..., "endTime": ... }
     * }
     */
    private fun fetchBatch(
        coin: String,
        interval: String,
        startTime: Long,
        endTime: Long,
    ): List<KlineData> {
        val requestBody = objectMapper.writeValueAsString(
            mapOf(
                "type" to "candleSnapshot",
                "req" to mapOf(
                    "coin" to coin,
                    "interval" to interval,
                    "startTime" to startTime,
                    "endTime" to endTime,
                ),
            )
        )

        val request = Request.Builder()
            .url("${config.restBaseUrl}${config.infoPath}")
            .post(requestBody.toRequestBody("application/json".toMediaType()))
            .build()

        val response = httpClient.newCall(request).execute()
        response.use { resp ->
            if (!resp.isSuccessful) {
                val body = resp.body?.string() ?: "no body"
                throw RuntimeException(
                    "Hyperliquid REST API returned ${resp.code} for $coin:$interval: $body"
                )
            }

            val body = resp.body?.string()
                ?: throw RuntimeException("Hyperliquid REST API returned empty body for $coin:$interval")

            val objects: List<Map<String, Any>> = objectMapper.readValue(
                body,
                objectMapper.typeFactory.constructCollectionType(
                    List::class.java,
                    objectMapper.typeFactory.constructMapType(
                        Map::class.java, String::class.java, Any::class.java
                    )
                )
            )

            return objects.map { KlineData.fromHyperliquidObject(it) }
        }
    }
}

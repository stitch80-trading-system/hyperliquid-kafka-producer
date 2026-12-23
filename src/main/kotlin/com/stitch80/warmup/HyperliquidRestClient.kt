package com.stitch80.warmup

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.stitch80.config.WarmupConfig
import com.stitch80.kline.intervalMillis
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import mu.KotlinLogging
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import java.io.IOException
import java.util.TreeMap
import java.util.concurrent.TimeUnit

private val logger = KotlinLogging.logger {}

private const val INITIAL_BACKOFF_MS = 1_000L
private const val MAX_BACKOFF_MS = 30_000L

private class RestStatusException(val status: Int, message: String) : RuntimeException(message)

/**
 * Hyperliquid REST API client for fetching historical kline data.
 *
 * Uses POST /info with candleSnapshot type. No authentication required.
 *
 * The range is walked in fixed-size windows of ~500 candles that advance by time. An empty
 * or short response does not mean the data is exhausted: the API can return either before
 * the end, so every window up to endTime is requested.
 *
 * Requests are sequential to respect Hyperliquid rate limits (20 weight per candleSnapshot,
 * 1200 weight/min).
 */
class HyperliquidRestClient(
    private val config: WarmupConfig,
    /** Attempts per request. The default leaves retrying to the caller. */
    private val maxAttempts: Int = 1,
    private val retryPause: suspend (Long) -> Unit = { delay(it) },
) {
    private val objectMapper: ObjectMapper = jacksonObjectMapper()
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .build()

    /**
     * Fetches historical kline data as a Flow, walking the time range window by window.
     *
     * Emissions are unique by open time and in ascending open-time order; they start once
     * the last window has been received.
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
        val windowSpan = config.maxCandlesPerRequest * intervalMillis(interval)
        // Keyed by open time: adjacent windows can overlap by a candle
        val klines = TreeMap<Long, KlineData>()
        var windowStart = startTime
        var apiCallCount = 0L

        logger.info {
            "Starting kline fetch — coin=$coin, interval=$interval, " +
                "startTime=$startTime, endTime=$endTime"
        }

        while (windowStart < endTime) {
            val windowEnd = minOf(windowStart + windowSpan - 1, endTime)
            val batch = fetchWithRetry(coin, interval, windowStart, windowEnd)
            apiCallCount++

            logger.debug { "Window $windowStart -> $windowEnd: fetched ${batch.size} klines" }

            for (kline in batch) {
                if (kline.closeTime >= startTime) klines[kline.openTime] = kline
            }

            windowStart = windowEnd + 1

            // Delay between calls to respect Hyperliquid rate limits
            // candleSnapshot = 20 weight, limit = 1200/min → ~60 req/min max
            if (windowStart < endTime) delay(config.requestDelayMs)
        }

        logger.info { "Kline fetch complete — $apiCallCount API call(s) made for $coin/$interval" }

        for (kline in klines.values) {
            emit(kline)
        }
    }

    /** IO errors, 429 and 5xx are retried with exponential backoff; other errors are not. */
    private suspend fun fetchWithRetry(
        coin: String,
        interval: String,
        startTime: Long,
        endTime: Long,
    ): List<KlineData> {
        var backoff = INITIAL_BACKOFF_MS
        var attempt = 1
        while (true) {
            try {
                return fetchBatch(coin, interval, startTime, endTime)
            } catch (e: Exception) {
                val retryable = e is IOException ||
                    (e is RestStatusException && (e.status == 429 || e.status >= 500))
                if (!retryable || attempt >= maxAttempts) throw e
                logger.warn {
                    "Request for $coin:$interval failed (attempt $attempt of $maxAttempts), " +
                        "retrying in ${backoff}ms: ${e.message}"
                }
            }
            retryPause(backoff)
            backoff = (backoff * 2).coerceAtMost(MAX_BACKOFF_MS)
            attempt++
        }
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
                throw RestStatusException(
                    resp.code,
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

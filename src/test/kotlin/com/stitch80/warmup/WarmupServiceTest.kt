package com.stitch80.warmup

import com.stitch80.HOUR
import com.stitch80.MutableClock
import com.stitch80.T0
import com.stitch80.captureLogs
import com.stitch80.candles
import com.stitch80.candlesResponse
import com.stitch80.kafkaConfig
import com.stitch80.kline.CandleTracker
import com.stitch80.mockProducer
import com.stitch80.openTime
import com.stitch80.producer
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmupConfig
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.SocketPolicy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Instant

class WarmupServiceTest {
    private val server = MockWebServer()
    private val kafka = mockProducer()

    @AfterEach
    fun stop() = server.shutdown()

    private val pauses = mutableListOf<Long>()

    private fun warmup(
        clock: MutableClock,
        maxCandles: Int = 500,
        coins: List<String> = listOf("BTC"),
    ) = WarmupService(
        warmupConfig(server.url("").toString().trimEnd('/'), Instant.ofEpochMilli(T0).toString(), maxCandles),
        kafkaConfig(),
        producer(kafka),
        KlineAvroMapper(),
        CandleTracker(),
        clock = clock,
        retryPause = { pauses += it },
    ).execute(coins, listOf("1h"))

    private fun published() = kafka.history().map { it.openTime }

    @Test
    fun `does not publish the candle that is still open`() {
        server.candles { _, _ -> candlesResponse(listOf(T0, T0 + HOUR, T0 + 2 * HOUR)) }

        warmup(MutableClock(T0 + 2 * HOUR + 60_000))

        assertEquals(listOf(T0, T0 + HOUR), published())
    }

    @Test
    fun `a candle closing exactly now is not yet published`() {
        server.candles { _, _ -> candlesResponse(listOf(T0, T0 + HOUR)) }

        warmup(MutableClock(T0 + 2 * HOUR - 1))

        assertEquals(listOf(T0), published())
    }

    /** Windows of two candles over six closed hours: empty, short, then one repeating an earlier candle. */
    private fun patchyHistory() = server.candles { start, _ ->
        when (start) {
            T0 -> candlesResponse(emptyList())
            T0 + 2 * HOUR -> candlesResponse(listOf(T0 + 2 * HOUR))
            else -> candlesResponse(listOf(T0 + 5 * HOUR, T0 + 4 * HOUR, T0 + 2 * HOUR))
        }
    }

    @Test
    fun `continues past empty and short windows and publishes each candle once in order`() {
        patchyHistory()

        warmup(MutableClock(T0 + 6 * HOUR + 60_000), maxCandles = 2)

        assertEquals(listOf(T0 + 2 * HOUR, T0 + 4 * HOUR, T0 + 5 * HOUR), published())
        assertEquals(4, server.requestCount)
    }

    @Test
    fun `warns when fewer candles were published than the range implies`() {
        patchyHistory()

        val warnings = captureLogs("WARN") { warmup(MutableClock(T0 + 6 * HOUR + 60_000), maxCandles = 2) }

        assertEquals(1, warnings.size, warnings.toString())
        assertTrue("published 3 of 6" in warnings.single(), warnings.single())
    }

    @Test
    fun `does not warn when the range is complete`() {
        server.candles { _, _ -> candlesResponse(listOf(T0, T0 + HOUR)) }

        val warnings = captureLogs("WARN") { warmup(MutableClock(T0 + 2 * HOUR + 60_000)) }

        assertEquals(emptyList<String>(), warnings)
    }

    @Test
    fun `waits for the clock margin before treating a candle as closed`() {
        server.candles { _, _ -> candlesResponse(listOf(T0, T0 + HOUR)) }

        warmup(MutableClock(T0 + 2 * HOUR - 1 + 2000))

        assertEquals(listOf(T0), published())
    }

    @Test
    fun `publishes a candle once it is older than the clock margin`() {
        server.candles { _, _ -> candlesResponse(listOf(T0, T0 + HOUR)) }

        warmup(MutableClock(T0 + 2 * HOUR + 2000))

        assertEquals(listOf(T0, T0 + HOUR), published())
    }

    @Test
    fun `retries IO errors, 429 and 5xx with backoff`() {
        val failures = ArrayDeque(
            listOf(
                MockResponse().setSocketPolicy(SocketPolicy.DISCONNECT_AFTER_REQUEST),
                MockResponse().setResponseCode(429),
                MockResponse().setResponseCode(503),
                MockResponse().setResponseCode(500),
            )
        )
        server.candles { _, _ -> failures.removeFirstOrNull() ?: candlesResponse(listOf(T0)) }

        warmup(MutableClock(T0 + HOUR + 60_000))

        assertEquals(listOf(T0), published())
        assertEquals(listOf(1000L, 2000L, 4000L, 8000L), pauses)
    }

    @Test
    fun `gives up after five attempts`() {
        server.candles { _, _ -> MockResponse().setResponseCode(503) }

        assertThrows(RuntimeException::class.java) { warmup(MutableClock(T0 + HOUR + 60_000)) }

        assertEquals(5, server.requestCount)
    }

    @Test
    fun `does not retry other client errors`() {
        server.candles { _, _ -> MockResponse().setResponseCode(422) }

        assertThrows(RuntimeException::class.java) { warmup(MutableClock(T0 + HOUR + 60_000)) }

        assertEquals(1, server.requestCount)
    }

    @Test
    fun `publishes nothing when the last series cannot be fetched`() {
        server.enqueue(candlesResponse(listOf(T0)))
        server.enqueue(MockResponse().setResponseCode(422))

        assertThrows(RuntimeException::class.java) {
            warmup(MutableClock(T0 + HOUR + 60_000), coins = listOf("BTC", "ETH"))
        }

        assertEquals(emptyList<Long>(), published())
    }
}

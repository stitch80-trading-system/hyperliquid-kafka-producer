package com.stitch80.websocket

import com.stitch80.HOUR
import com.stitch80.MutableClock
import com.stitch80.T0
import com.stitch80.candles
import com.stitch80.candlesResponse
import com.stitch80.captureLogs
import com.stitch80.config.HyperliquidConfig
import com.stitch80.kafkaConfig
import com.stitch80.kline.CandleTracker
import com.stitch80.mockProducer
import com.stitch80.model.HyperliquidCandle
import com.stitch80.openTime
import com.stitch80.producer
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmup.HyperliquidRestClient
import com.stitch80.warmupConfig
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.util.concurrent.AbstractExecutorService
import java.util.concurrent.TimeUnit

/** Runs the backfill on the calling thread. */
private class DirectExecutor : AbstractExecutorService() {
    override fun execute(command: Runnable) = command.run()
    override fun shutdown() = Unit
    override fun shutdownNow(): List<Runnable> = emptyList()
    override fun isShutdown() = false
    override fun isTerminated() = false
    override fun awaitTermination(timeout: Long, unit: TimeUnit) = true
}

/** Queues the backfill until the test runs it. */
private class ManualExecutor : AbstractExecutorService() {
    private val tasks = ArrayDeque<Runnable>()

    fun runNext() = tasks.removeFirst().run()

    override fun execute(command: Runnable) {
        tasks.addLast(command)
    }

    override fun shutdown() = Unit
    override fun shutdownNow(): List<Runnable> = emptyList()
    override fun isShutdown() = false
    override fun isTerminated() = false
    override fun awaitTermination(timeout: Long, unit: TimeUnit) = true
}

/** The timeout turns an endless retry loop into a failure. */
@Timeout(20)
class CandleStreamPublisherTest {
    private val server = MockWebServer()
    private val kafka = mockProducer()
    private val tracker = CandleTracker()
    private val clock = MutableClock(T0 + HOUR + 60_000)
    private val delays = mutableListOf<Long>()
    private var onSleep: (Long) -> Unit = {}
    private var requestDelayMs = 0L
    private var executor: AbstractExecutorService = DirectExecutor()

    private val publisher by lazy {
        CandleStreamPublisher(
            HyperliquidConfig("unused", listOf("BTC"), listOf("1h"), 10, 40, 2.0),
            kafkaConfig(),
            producer(kafka),
            KlineAvroMapper(),
            tracker,
            HyperliquidRestClient(warmupConfig(server.url("").toString().trimEnd('/'), "1d")),
            requestDelayMs = requestDelayMs,
            closeMarginMs = 2000,
            clock = clock,
            // Zero delays are not of interest
            sleep = { if (it > 0) { delays += it; onSleep(it) } },
            executor = executor,
        )
    }

    @AfterEach
    fun stop() = server.shutdown()

    private fun stream(hour: Int, close: String = "1") = publisher.publish(
        HyperliquidCandle(T0 + hour * HOUR, T0 + (hour + 1) * HOUR - 1, "BTC", "1h", "1", "1", "1", close, "1", 1),
        clock.millis(),
    )

    private fun warmedUpTo(hour: Int) = tracker.publishClosed("BTC", "1h", T0 + hour * HOUR) {}

    private fun reconnect() = publisher.onConnected(listOf("BTC"), listOf("1h"))

    private fun rest(vararg hours: Int) = candlesResponse(hours.map { T0 + it * HOUR })

    private fun publishedHours() = kafka.history().map { ((it.openTime - T0) / HOUR).toInt() }

    @Test
    fun `does not publish a streamed candle that warmup already published`() {
        warmedUpTo(0)

        stream(0)
        stream(1)

        assertEquals(listOf(1), publishedHours())
    }

    @Test
    fun `backfills the candles that closed while disconnected`() {
        warmedUpTo(0)
        stream(1, close = "partial")
        clock.now = T0 + 4 * HOUR + 60_000
        server.candles { _, _ -> rest(1, 2, 3, 4) }

        reconnect()
        stream(3)
        stream(4)

        // Hour 1 appears twice: the live update, then its final values
        assertEquals(listOf(1, 1, 2, 3, 4), publishedHours())
        assertEquals("1", kafka.history()[1].value().get("close"))
        assertFalse(kafka.history().any { it.value().get("isClosed") as Boolean })
        assertFalse(kafka.history().any { it.headers().iterator().hasNext() })
    }

    @Test
    fun `backfills from the last streamed candle when none was published closed`() {
        stream(0, close = "partial")
        clock.now = T0 + 2 * HOUR + 60_000
        server.candles { _, _ -> rest(0, 1) }

        reconnect()

        assertEquals(listOf(0, 0, 1), publishedHours())
    }

    @Test
    fun `holds live updates and retries with bounded backoff until REST answers`() {
        warmedUpTo(0)
        clock.now = T0 + 3 * HOUR + 60_000
        var failures = 4
        server.candles { _, _ -> if (failures-- > 0) MockResponse().setResponseCode(500) else rest(1, 2) }
        var publishedWhileFailing = -1
        onSleep = {
            stream(3)
            publishedWhileFailing = kafka.history().size
        }

        val errors = captureLogs("ERROR") { reconnect() }

        assertEquals(0, publishedWhileFailing)
        assertEquals(listOf(1, 2, 3), publishedHours())
        assertEquals(listOf(10L, 20L, 40L, 40L), delays)
        assertEquals(4, errors.size, errors.toString())
    }

    @Test
    fun `retries an incomplete response, then accepts the gap with a warning`() {
        warmedUpTo(0)
        clock.now = T0 + 3 * HOUR + 60_000
        server.candles { _, _ -> rest() }
        onSleep = { stream(3) }

        val warnings = captureLogs("WARN") { reconnect() }

        assertEquals(5, server.requestCount)
        assertEquals(listOf(3), publishedHours())
        assertEquals(1, warnings.size, warnings.toString())
    }

    @Test
    fun `combines the candles of partial responses`() {
        warmedUpTo(0)
        clock.now = T0 + 3 * HOUR + 60_000
        var calls = 0
        server.candles { _, _ -> if (calls++ == 0) rest(2) else rest(1) }

        reconnect()

        assertEquals(listOf(1, 2), publishedHours())
    }

    @Test
    fun `does not call REST when no candle can have closed`() {
        warmedUpTo(0)

        reconnect()
        stream(1)

        assertEquals(0, server.requestCount)
        assertEquals(listOf(1), publishedHours())
    }

    @Test
    fun `a failed send does not advance the published position`() {
        runCatching { tracker.publishClosed("BTC", "1h", T0) { error("send failed") } }

        assertNull(tracker.firstUnfinishedOpenTime("BTC", "1h"))
    }

    @Test
    fun `paces requests that fail`() {
        requestDelayMs = 1100
        val coins = listOf("BTC", "ETH", "SOL")
        coins.forEach { tracker.publishClosed(it, "1h", T0) {} }
        clock.now = T0 + 2 * HOUR + 60_000
        var requests = 0
        server.candles { _, _ -> if (requests++ < 3) MockResponse().setResponseCode(429) else rest(1) }

        publisher.onConnected(coins, listOf("1h"))

        assertEquals(listOf(1100L, 1100L, 1100L, 10L, 1100L, 1100L, 1100L), delays)
    }

    @Test
    fun `does not ask again for an accepted gap within the same candle`() {
        warmedUpTo(0)
        clock.now = T0 + 3 * HOUR + 60_000
        server.candles { _, _ -> rest() }
        stream(3)
        val requestsForTheGap = server.requestCount

        reconnect()
        stream(3)

        assertEquals(requestsForTheGap, server.requestCount)
        assertEquals(listOf(3, 3), publishedHours())
    }

    @Test
    fun `a superseded backfill makes no request`() {
        val manual = ManualExecutor().also { executor = it }
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR + 60_000
        server.candles { _, _ -> rest(1) }

        reconnect()
        reconnect()
        manual.runNext()
        assertEquals(0, server.requestCount)

        manual.runNext()
        assertEquals(listOf(1), publishedHours())
    }

    @Test
    fun `ignores the result of a backfill that a reconnect overtook`() {
        val manual = ManualExecutor().also { executor = it }
        requestDelayMs = 1100
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR + 60_000
        server.candles { _, _ -> rest(1) }
        var overtaken = false
        onSleep = { if (!overtaken) { overtaken = true; reconnect() } }

        reconnect()
        manual.runNext()
        stream(2)
        assertEquals(emptyList<Int>(), publishedHours())

        manual.runNext()
        assertEquals(listOf(1, 2), publishedHours())
    }

    @Test
    fun `discards updates held from an earlier connection`() {
        val manual = ManualExecutor().also { executor = it }
        warmedUpTo(0)
        server.candles { _, _ -> rest() }

        reconnect()
        stream(1, close = "partial")
        clock.now = T0 + 2 * HOUR + 60_000
        reconnect()
        stream(2)
        manual.runNext()
        manual.runNext()

        assertEquals(listOf(2), publishedHours())
    }

    @Test
    fun `a newer stream candle proves the older one closed when the clock lags`() {
        val manual = ManualExecutor().also { executor = it }
        warmedUpTo(0)
        server.candles { _, _ -> rest(1) }

        reconnect()
        stream(2)
        manual.runNext()

        assertEquals(listOf(1, 2), publishedHours())
    }

    @Test
    fun `drops a late update for an older candle`() {
        stream(2)
        stream(1)

        assertEquals(listOf(2), publishedHours())
    }

    @Test
    fun `releases a held update newer than the backfilled range after it`() {
        val manual = ManualExecutor().also { executor = it }
        warmedUpTo(0)
        clock.now = T0 + 4 * HOUR + 60_000
        server.candles { _, _ -> rest(1, 2, 3) }

        reconnect()
        stream(4)
        manual.runNext()

        assertEquals(listOf(1, 2, 3, 4), publishedHours())
    }

    @Test
    fun `publishes nothing from a backfill that close overtook`() {
        requestDelayMs = 1100
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR + 60_000
        server.candles { _, _ -> rest(1) }
        onSleep = { publisher.close() }

        reconnect()

        assertEquals(emptyList<Int>(), publishedHours())
    }

    @Test
    fun `a request that fails because of close is not reported`() {
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR + 60_000
        server.candles { _, _ ->
            publisher.close()
            MockResponse().setResponseCode(500)
        }
        // Ends the retry loop if the backfill does not stop by itself
        onSleep = { throw InterruptedException() }

        val errors = captureLogs("ERROR") { reconnect() }

        assertEquals(emptyList<String>(), errors)
    }

    @Test
    fun `an interrupted request stops the backfill quietly`() {
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR + 60_000
        val backfillThread = Thread.currentThread()
        server.candles { _, _ ->
            backfillThread.interrupt()
            // The body arrives later, so reading it sees the interrupt
            rest(1).setBodyDelay(50, TimeUnit.MILLISECONDS)
        }
        // Behaves like Thread.sleep on an interrupted thread
        onSleep = { if (Thread.interrupted()) throw InterruptedException() }

        val errors = captureLogs("ERROR") {
            try {
                reconnect()
            } finally {
                Thread.interrupted()
            }
        }

        assertEquals(emptyList<String>(), errors)
    }

    @Test
    fun `waits out the clock margin before backfilling a candle that has just closed`() {
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR - 1 + 1500
        server.candles { _, _ -> rest(1) }
        var requestsBeforeWaiting = -1
        onSleep = {
            requestsBeforeWaiting = server.requestCount
            clock.now += 1000
        }

        reconnect()

        assertEquals(0, requestsBeforeWaiting)
        assertEquals(listOf(1), publishedHours())
    }

    @Test
    fun `backfills a candle once it is older than the clock margin`() {
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR + 2000
        server.candles { _, _ -> rest(1) }

        reconnect()

        assertEquals(listOf(1), publishedHours())
    }

    @Test
    fun `backfills a candle that closed without an update after a reconnect just before its end`() {
        stream(0)
        stream(1, close = "partial")
        clock.now = T0 + 2 * HOUR - 1000
        server.candles { _, _ -> rest(1) }
        reconnect()

        clock.now = T0 + 2 * HOUR + 100
        stream(2)

        assertEquals(listOf(0, 1, 1, 2), publishedHours())
        assertEquals("1", kafka.history()[2].value().get("close"))
    }

    @Test
    fun `backfills the candle that was open at the reconnect when the next update is past it`() {
        warmedUpTo(0)
        stream(1, close = "partial")
        clock.now = T0 + 3 * HOUR + 50 * 60_000
        server.candles { start, _ -> if (start == T0 + HOUR) rest(1, 2) else rest(3) }
        reconnect()

        clock.now = T0 + 4 * HOUR + 100
        stream(4)

        assertEquals(listOf(1, 1, 2, 3, 4), publishedHours())
    }

    @Test
    fun `backfills the candle that was open at the first connect after warmup`() {
        warmedUpTo(0)
        server.candles { _, _ -> rest(1) }
        reconnect()

        clock.now = T0 + 2 * HOUR + 100
        stream(2)

        assertEquals(listOf(1, 2), publishedHours())
    }

    @Test
    fun `backfills candles the stream skips over`() {
        stream(0, close = "partial")
        clock.now = T0 + 2 * HOUR + 100
        server.candles { _, _ -> rest(0, 1) }

        stream(2)

        assertEquals(listOf(0, 0, 1, 2), publishedHours())
    }

    @Test
    fun `asks once for a skipped range that REST cannot fill`() {
        stream(0)
        clock.now = T0 + 2 * HOUR + 100
        server.candles { _, _ -> rest() }

        val warnings = captureLogs("WARN") {
            stream(2)
            stream(2)
            stream(3)
        }

        assertEquals(1, server.requestCount)
        assertEquals(1, warnings.size, warnings.toString())
        assertEquals(listOf(0, 2, 2, 3), publishedHours())
    }

    @Test
    fun `backfills up to an update that arrives while an earlier range is being fetched`() {
        warmedUpTo(0)
        clock.now = T0 + 2 * HOUR + 60_000
        server.candles { start, _ ->
            if (start == T0 + HOUR) {
                clock.now = T0 + 3 * HOUR + 100
                stream(3)
                rest(1)
            } else {
                rest(2)
            }
        }

        reconnect()

        assertEquals(listOf(1, 2, 3), publishedHours())
    }
}

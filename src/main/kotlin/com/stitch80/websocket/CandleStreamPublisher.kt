package com.stitch80.websocket

import com.stitch80.config.HyperliquidConfig
import com.stitch80.config.KafkaConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.kline.CandleTracker
import com.stitch80.kline.intervalMillis
import com.stitch80.kline.isClosed
import com.stitch80.model.HyperliquidCandle
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmup.HyperliquidRestClient
import com.stitch80.warmup.KlineData
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import mu.KotlinLogging
import java.time.Clock
import java.util.TreeMap
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

private val logger = KotlinLogging.logger {}

/** How many responses with candles missing are retried before the gap is accepted. */
private const val MAX_INCOMPLETE_RESPONSES = 5

/**
 * Publishes live candle updates, and backfills over REST the candles that closed without
 * their final values being published: after every (re)connect, and whenever an update is for
 * a later candle than the next one expected.
 *
 * The first update of a series after a connect is expected to be for the earliest candle not
 * yet published in final form, later ones for at most the candle after the latest one. A
 * range is requested from REST only once per connection, so a candle the venue does not have
 * cannot cause a loop.
 *
 * Live updates of a coin and interval are held back until its backfill is done, so that
 * nothing overtakes the older candles. The backfill runs on its own thread because blocking
 * the WebSocket reader would make the ping timeout drop the connection.
 *
 * Backfilled candles are sent with isClosed = false, like live updates. The stream carries no
 * closed flag, so the processing core closes a candle when an update for a later one arrives,
 * and one style per series keeps final values on that same path. The core also drops stale and
 * duplicate records, a safety net this publisher does not rely on.
 */
class CandleStreamPublisher(
    private val hlConfig: HyperliquidConfig,
    private val kafkaConfig: KafkaConfig,
    private val kafkaProducer: KafkaAvroProducer,
    private val klineAvroMapper: KlineAvroMapper,
    private val tracker: CandleTracker,
    private val restClient: HyperliquidRestClient,
    private val requestDelayMs: Long,
    private val closeMarginMs: Long,
    private val clock: Clock = Clock.systemUTC(),
    private val sleep: (Long) -> Unit = Thread::sleep,
    private val executor: ExecutorService = Executors.newSingleThreadExecutor { task ->
        Thread(task, "gap-backfill").apply { isDaemon = true }
    },
) : AutoCloseable {

    private data class Series(val coin: String, val interval: String)

    /** [maxResponses] is how many responses with candles missing are taken before giving up. */
    private class Gap(val series: Series, val maxResponses: Int) {
        val fetched = TreeMap<Long, KlineData>()
        var incompleteResponses = 0
    }

    /** Latest update per open time of each series that is waiting for its backfill. */
    private val held = HashMap<Pair<String, String>, TreeMap<Long, Pair<HyperliquidCandle, Long>>>()

    /** Series whose stream has delivered an update of this connection that left no candle out. */
    private val continuing = HashSet<Pair<String, String>>()

    /** Per series, the open time up to which REST has been asked during this connection. */
    private val askedUpTo = HashMap<Pair<String, String>, Long>()

    /** Gaps the backfill thread still has to fill. */
    private val pending = mutableListOf<Gap>()

    /** Incremented on every connect and on close; a backfill of an older one stops. */
    private var generation = 0

    /** Generation for which a backfill task is queued or running. */
    private var backfillingGeneration = -1

    fun publish(candle: HyperliquidCandle, ingestionTime: Long) {
        val task = synchronized(this) {
            val key = candle.s.uppercase() to candle.i
            val waiting = held[key]
            when {
                waiting != null -> {
                    waiting[candle.openTime] = candle to ingestionTime
                    null
                }
                skipsCandles(candle) -> {
                    held[key] = TreeMap(mapOf(candle.openTime to (candle to ingestionTime)))
                    pending += skipGap(candle)
                    newBackfillTask()
                }
                else -> {
                    send(candle, ingestionTime)
                    null
                }
            }
        }
        // Outside the lock, so that a task running on this thread does not keep it held
        task?.let(executor::execute)
    }

    private fun skipsCandles(candle: HyperliquidCandle): Boolean {
        val key = candle.s.uppercase() to candle.i
        val unfinished = tracker.firstUnfinishedOpenTime(candle.s, candle.i) ?: return false
        val expected = if (key in continuing) tracker.nextOpenTime(candle.s, candle.i) ?: unfinished else unfinished
        return candle.openTime > maxOf(expected, askedUpTo[key] ?: expected)
    }

    private fun skipGap(candle: HyperliquidCandle) = Gap(Series(candle.s, candle.i), maxResponses = 1)

    /** Returns the task to execute, or null when one for this generation will pick the gaps up. */
    private fun newBackfillTask(): Runnable? {
        if (backfillingGeneration == generation) return null
        backfillingGeneration = generation
        val current = generation
        return Runnable { backfill(current) }
    }

    /** Must be called before the first message of a new connection is published. */
    fun onConnected(coins: List<String>, intervals: List<String>) {
        val task = synchronized(this) {
            generation++
            continuing.clear()
            askedUpTo.clear()
            pending.clear()
            for (coin in coins) {
                for (interval in intervals) {
                    if (tracker.firstUnfinishedOpenTime(coin, interval) == null) continue
                    // Replaces updates held from an earlier connection: they may be partial
                    held[coin.uppercase() to interval] = TreeMap()
                    pending += Gap(Series(coin, interval), MAX_INCOMPLETE_RESPONSES)
                }
            }
            if (pending.isEmpty()) null else newBackfillTask()
        }
        task?.let(executor::execute)
    }

    private fun backfill(current: Int) {
        var retryDelay = hlConfig.reconnectDelayMs
        try {
            while (true) {
                val round = synchronized(this) {
                    if (current != generation) return
                    if (pending.isEmpty()) {
                        backfillingGeneration = -1
                        return
                    }
                    pending.toList()
                }
                var failed = false
                for (gap in round) {
                    if (isOutdated(current)) return
                    val done = try {
                        fill(current, gap)
                    } catch (e: InterruptedException) {
                        throw e
                    } catch (e: Exception) {
                        // close() interrupts this thread, which OkHttp reports as an IOException
                        if (Thread.currentThread().isInterrupted || isOutdated(current)) return
                        logger.error(e) { "Gap backfill failed for ${gap.series.coin}/${gap.series.interval} — will retry" }
                        false
                    }
                    if (done) synchronized(this) { pending.remove(gap) } else failed = true
                }
                if (failed) {
                    sleep(retryDelay)
                    retryDelay = (retryDelay * hlConfig.reconnectBackoffMultiplier).toLong()
                        .coerceAtMost(hlConfig.maxReconnectDelayMs)
                }
            }
        } catch (e: InterruptedException) {
            logger.info { "Gap backfill interrupted" }
        }
    }

    @Synchronized
    private fun isOutdated(current: Int) = current != generation

    /** Returns false when the series has to be tried again. */
    private fun fill(current: Int, gap: Gap): Boolean {
        val (coin, interval) = gap.series
        val from = tracker.firstUnfinishedOpenTime(coin, interval) ?: return true
        val now = clock.millis()
        // A newer candle on the stream proves the older ones closed, even if the local clock lags
        val newestHeld = synchronized(this) { held[coin.uppercase() to interval]?.lastEntry()?.key }
        val span = intervalMillis(interval)
        val expected = maxOf((now - closeMarginMs - from) / span, ((newestHeld ?: from) - from) / span)
        // A candle that ended within the margin is not final yet. Releasing the series now would
        // skip it, so wait for the next round.
        if ((now - from) / span > expected) return false

        if (expected > 0) {
            val klines = try {
                runBlocking { restClient.fetchKlines(coin, interval, from, now).toList() }
            } finally {
                // A failed request counts against the rate limit as well
                sleep(requestDelayMs)
            }
            klines.filter { it.openTime >= from }
                .filter { isClosed(it.closeTime, now, closeMarginMs) || it.closeTime < (newestHeld ?: from) }
                .forEach { gap.fetched[it.openTime] = it }

            if (gap.fetched.size < expected) {
                if (++gap.incompleteResponses < gap.maxResponses) return false
                logger.warn {
                    "Gap backfill incomplete for $coin/$interval — got ${gap.fetched.size} of $expected " +
                        "candles after ${gap.incompleteResponses} attempts"
                }
            }
        }

        release(current, gap, askedEnd = from + maxOf(expected, 0) * span)
        return true
    }

    @Synchronized
    private fun release(current: Int, gap: Gap, askedEnd: Long) {
        if (current != generation) return
        val (coin, interval) = gap.series
        val key = coin.uppercase() to interval

        for (kline in gap.fetched.values) {
            tracker.publishClosed(coin, interval, kline.openTime) {
                val candle = toCandle(kline, coin, interval)
                val record = klineAvroMapper.toGenericRecord(candle, clock.millis())
                kafkaProducer.send(kafkaConfig.klineTopic(coin, interval), coin.uppercase(), record)
            }
        }
        if (gap.fetched.isNotEmpty()) {
            logger.info { "Backfilled ${gap.fetched.size} candle(s) for $coin/$interval" }
        }

        askedUpTo[key] = maxOf(askedEnd, askedUpTo[key] ?: askedEnd)

        val waiting = held[key] ?: return
        while (waiting.isNotEmpty()) {
            val (candle, ingestionTime) = waiting.firstEntry().value
            // Arrived after the request was made: its own gap is filled before it goes out
            if (skipsCandles(candle)) {
                pending += skipGap(candle)
                return
            }
            send(candle, ingestionTime)
            waiting.pollFirstEntry()
        }
        held.remove(key)
    }

    private fun send(candle: HyperliquidCandle, ingestionTime: Long) {
        // A late update for an older candle says nothing about the continuity of the stream
        val unfinished = tracker.firstUnfinishedOpenTime(candle.s, candle.i)
        val current = unfinished == null || candle.openTime >= unfinished
        tracker.publishUpdate(candle.s, candle.i, candle.openTime) {
            val topic = kafkaConfig.klineTopic(candle.s, candle.i)
            kafkaProducer.send(topic, candle.s.uppercase(), klineAvroMapper.toGenericRecord(candle, ingestionTime))
        }
        if (current) continuing += candle.s.uppercase() to candle.i
    }

    private fun toCandle(kline: KlineData, coin: String, interval: String) = HyperliquidCandle(
        openTime = kline.openTime,
        closeTime = kline.closeTime,
        s = coin,
        i = interval,
        o = kline.open,
        h = kline.high,
        l = kline.low,
        c = kline.close,
        v = kline.volume,
        n = kline.numberOfTrades,
    )

    override fun close() {
        // A running backfill sends nothing after this block. A publish() call already under
        // way on the reader thread can still send.
        synchronized(this) { generation++ }
        executor.shutdownNow()
    }
}

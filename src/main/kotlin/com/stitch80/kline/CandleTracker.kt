package com.stitch80.kline

/**
 * Publication position of every coin and interval, shared by warmup, gap backfill and the
 * live stream. Every record goes through here, so each closed candle is published once and in
 * order within a run of the process. The processing core additionally drops stale records.
 *
 * A candle counts as published closed once its final values have been sent: by warmup or
 * backfill, or, for a streamed candle, when an update with a later open time follows it.
 *
 * The position only advances when `send` returns without throwing.
 */
class CandleTracker {

    private class Position {
        var lastClosed: Long? = null
        var latestStreamed: Long? = null
    }

    private val positions = HashMap<Pair<String, String>, Position>()

    private fun position(coin: String, interval: String) =
        positions.getOrPut(coin.uppercase() to interval) { Position() }

    /** Runs [send] for a candle with final values, unless it would repeat or precede one already sent. */
    @Synchronized
    fun publishClosed(coin: String, interval: String, openTime: Long, send: () -> Unit) {
        val position = position(coin, interval)
        if (position.isStale(openTime)) return
        send()
        position.lastClosed = openTime
    }

    /** Runs [send] for a live update, unless its candle is already closed or older than the latest one. */
    @Synchronized
    fun publishUpdate(coin: String, interval: String, openTime: Long, send: () -> Unit) {
        val position = position(coin, interval)
        if (position.isStale(openTime)) return
        send()
        val previous = position.latestStreamed
        if (previous != null && openTime > previous) {
            position.lastClosed = maxOf(previous, position.lastClosed ?: previous)
        }
        position.latestStreamed = openTime
    }

    private fun Position.isStale(openTime: Long): Boolean =
        lastClosed?.let { openTime <= it } == true || latestStreamed?.let { openTime < it } == true

    /**
     * Open time that the next stream update can have without skipping a candle, or null when
     * nothing has been published for this coin and interval.
     */
    @Synchronized
    fun nextOpenTime(coin: String, interval: String): Long? {
        val position = position(coin, interval)
        val latest = listOfNotNull(position.lastClosed, position.latestStreamed).maxOrNull()
        return latest?.let { it + intervalMillis(interval) }
    }

    /**
     * Earliest open time whose final values have not been sent yet, or null when nothing
     * has been published for this coin and interval.
     */
    @Synchronized
    fun firstUnfinishedOpenTime(coin: String, interval: String): Long? {
        val position = position(coin, interval)
        val afterClosed = position.lastClosed?.let { it + intervalMillis(interval) }
        // Anything older than the latest streamed candle would be dropped as stale
        return listOfNotNull(afterClosed, position.latestStreamed).maxOrNull()
    }
}

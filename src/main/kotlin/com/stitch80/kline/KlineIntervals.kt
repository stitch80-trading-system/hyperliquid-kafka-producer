package com.stitch80.kline

private const val MINUTE_MS = 60_000L
private const val HOUR_MS = 60 * MINUTE_MS
private const val DAY_MS = 24 * HOUR_MS

/**
 * Intervals with a fixed duration. The monthly "1M" is left out: gap detection computes
 * when a candle closes from its open time and a constant duration.
 */
val SUPPORTED_INTERVALS = listOf("1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "8h", "12h", "1d", "3d", "1w")

/**
 * Whether the candle ending at [closeTime] can be taken as final. The margin keeps a local
 * clock that runs ahead from treating a forming candle as closed.
 */
fun isClosed(closeTime: Long, now: Long, marginMs: Long): Boolean = closeTime + marginMs < now

/** Duration of one candle of [interval]. */
fun intervalMillis(interval: String): Long {
    val unit = when (interval.lastOrNull()) {
        'm' -> MINUTE_MS
        'h' -> HOUR_MS
        'd' -> DAY_MS
        'w' -> 7 * DAY_MS
        else -> null
    }
    val count = interval.dropLast(1).toLongOrNull()
    require(unit != null && count != null && count > 0) { "Unsupported kline interval '$interval'" }
    return count * unit
}

/**
 * Number of candles that open at or after [from] and have closed before [now].
 *
 * Intervals that divide a day open on multiples of their duration since the epoch. The
 * longer ones do not necessarily, so for them the result is a lower bound.
 */
fun closedCandleCount(interval: String, from: Long, now: Long): Long {
    val span = intervalMillis(interval)
    val count = if (DAY_MS % span == 0L) {
        Math.floorDiv(now - span, span) - Math.floorDiv(from + span - 1, span) + 1
    } else {
        Math.floorDiv(now - from, span) - 1
    }
    return count.coerceAtLeast(0)
}

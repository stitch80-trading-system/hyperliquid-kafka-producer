package com.stitch80.warmup

/**
 * Represents a single kline (candlestick) returned by Hyperliquid REST API.
 *
 * Hyperliquid returns candles as JSON objects:
 * {
 *   "t": 1681923600000,  // open time (ms)
 *   "T": 1681924499999,  // close time (ms)
 *   "s": "BTC",          // symbol
 *   "i": "1h",           // interval
 *   "o": "29295.0",      // open
 *   "h": "29309.0",      // high
 *   "l": "29250.0",      // low
 *   "c": "29258.0",      // close
 *   "v": "0.98639",      // volume
 *   "n": 189             // number of trades
 * }
 *
 * Prices are kept as Strings to preserve decimal precision (no floating-point rounding).
 */
data class KlineData(
    val openTime: Long,
    val open: String,
    val high: String,
    val low: String,
    val close: String,
    val volume: String,
    val closeTime: Long,
    val numberOfTrades: Long,
) {
    companion object {
        /**
         * Parses a candle object from Hyperliquid API response.
         */
        fun fromHyperliquidObject(obj: Map<String, Any>): KlineData = KlineData(
            openTime = (obj["t"] as Number).toLong(),
            open = obj["o"].toString(),
            high = obj["h"].toString(),
            low = obj["l"].toString(),
            close = obj["c"].toString(),
            volume = obj["v"].toString(),
            closeTime = (obj["T"] as Number).toLong(),
            numberOfTrades = (obj["n"] as Number).toLong(),
        )
    }
}

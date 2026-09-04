package com.stitch80.model

import com.fasterxml.jackson.annotation.JsonIgnoreProperties

/**
 * Hyperliquid WebSocket candle update message.
 *
 * Response format from "candle" subscription:
 * {
 *   "channel": "candle",
 *   "data": {
 *     "t": 1681923600000,  // open time (ms)
 *     "T": 1681924499999,  // close time (ms)
 *     "s": "BTC",          // symbol
 *     "i": "1h",           // interval
 *     "o": "29295.0",      // open
 *     "h": "29309.0",      // high
 *     "l": "29250.0",      // low
 *     "c": "29258.0",      // close
 *     "v": "0.98639",      // volume
 *     "n": 189             // number of trades
 *   }
 * }
 */
@JsonIgnoreProperties(ignoreUnknown = true)
data class HyperliquidWsMessage(
    val channel: String? = null,
    val data: Any? = null,
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class HyperliquidCandle(
    @get:com.fasterxml.jackson.annotation.JsonProperty("t")
    val openTime: Long = 0,      // "t" — open time
    @get:com.fasterxml.jackson.annotation.JsonProperty("T")
    val closeTime: Long = 0,     // "T" — close time
    val s: String = "",          // symbol
    val i: String = "",          // interval
    val o: String = "",          // open
    val h: String = "",          // high
    val l: String = "",          // low
    val c: String = "",          // close
    val v: String = "0",         // volume
    val n: Long = 0,             // number of trades
)

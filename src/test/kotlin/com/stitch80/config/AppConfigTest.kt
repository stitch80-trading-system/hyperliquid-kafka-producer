package com.stitch80.config

import com.typesafe.config.ConfigFactory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class AppConfigTest {

    private fun load(intervals: String) = AppConfig.load(
        ConfigFactory.parseString("app.hyperliquid.kline-intervals = $intervals")
            .withFallback(ConfigFactory.load()).resolve()
    )

    @Test
    fun `rejects the monthly interval`() {
        val error = assertThrows(IllegalArgumentException::class.java) { load("""["1h", "1M"]""") }

        assertTrue("'1M'" in error.message!!, error.message)
    }

    @Test
    fun `accepts the fixed-length intervals`() {
        val intervals = listOf("1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "8h", "12h", "1d", "3d", "1w")

        assertEquals(intervals, load(intervals.joinToString(",", "[", "]") { "\"$it\"" }).hyperliquid.klineIntervals)
    }
}

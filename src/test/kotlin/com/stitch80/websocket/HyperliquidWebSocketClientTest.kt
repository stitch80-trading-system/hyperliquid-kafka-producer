package com.stitch80.websocket

import com.stitch80.HOUR
import com.stitch80.MutableClock
import com.stitch80.T0
import com.stitch80.candleJson
import com.stitch80.candlesResponse
import com.stitch80.config.HyperliquidConfig
import com.stitch80.kafkaConfig
import com.stitch80.kline.CandleTracker
import com.stitch80.metrics.AppMetrics
import com.stitch80.mockProducer
import com.stitch80.openTime
import com.stitch80.producer
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmup.HyperliquidRestClient
import com.stitch80.warmupConfig
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.util.concurrent.TimeUnit

class HyperliquidWebSocketClientTest {

    private fun candleMessage(openTime: Long) = """{"channel":"candle","data":${candleJson(openTime)}}"""

    @Test
    fun `a reconnect publishes the missed candles before the new stream candle`() {
        val rest = MockWebServer().apply {
            enqueue(candlesResponse(listOf(T0 + HOUR, T0 + 2 * HOUR)))
        }
        val clock = MutableClock(T0 + HOUR + 60_000)

        val firstConnection = object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                webSocket.send(candleMessage(T0 + HOUR))
                // Two candles close before the client is back
                clock.now = T0 + 3 * HOUR + 60_000
                webSocket.close(1000, null)
            }
        }
        val secondConnection = object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                webSocket.send(candleMessage(T0 + 3 * HOUR))
            }

            // Completes the close handshake, so the server can shut down
            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                webSocket.close(1000, null)
            }
        }
        val stream = MockWebServer().apply {
            enqueue(MockResponse().withWebSocketUpgrade(firstConnection))
            enqueue(MockResponse().withWebSocketUpgrade(secondConnection))
        }

        val kafka = mockProducer()
        val config = HyperliquidConfig(stream.url("/ws").toString(), listOf("BTC"), listOf("1h"), 10, 40, 2.0)
        val publisher = CandleStreamPublisher(
            config, kafkaConfig(), producer(kafka), KlineAvroMapper(), CandleTracker(),
            HyperliquidRestClient(warmupConfig(rest.url("").toString().trimEnd('/'), "1d")),
            requestDelayMs = 0, closeMarginMs = 2000, clock = clock,
        )
        val client = HyperliquidWebSocketClient(config, publisher, AppMetrics())

        try {
            client.connect()
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
            while (kafka.history().size < 4 && System.nanoTime() < deadline) Thread.sleep(10)

            assertEquals(
                listOf(T0 + HOUR, T0 + HOUR, T0 + 2 * HOUR, T0 + 3 * HOUR),
                kafka.history().map { it.openTime },
            )
        } finally {
            client.close()
            stream.shutdown()
            rest.shutdown()
        }
    }
}

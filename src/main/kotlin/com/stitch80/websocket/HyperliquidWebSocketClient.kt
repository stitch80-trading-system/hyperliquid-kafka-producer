package com.stitch80.websocket

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.stitch80.config.HyperliquidConfig
import com.stitch80.config.KafkaConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.metrics.AppMetrics
import com.stitch80.model.HyperliquidCandle
import com.stitch80.serialization.KlineAvroMapper
import mu.KotlinLogging
import okhttp3.*
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * Connects to Hyperliquid WebSocket, subscribes to candle channels for configured
 * coins and intervals, and publishes every candle update to Kafka with isClosed = false
 * (the processing core detects the close).
 *
 * Hyperliquid WebSocket protocol:
 *   1. Connect to wss://api.hyperliquid.xyz/ws
 *   2. Send subscription messages:
 *      {"method": "subscribe", "subscription": {"type": "candle", "coin": "BTC", "interval": "1h"}}
 *   3. Receive candle updates:
 *      {"channel": "candle", "data": {"t":..., "T":..., "s":"BTC", "i":"1h", "o":..., ...}}
 *
 * Handles:
 * - Per-coin, per-interval subscriptions (one WebSocket connection for all)
 * - Automatic reconnection with exponential backoff
 * - Error isolation (bad messages don't kill the stream)
 * - Graceful shutdown
 */
class HyperliquidWebSocketClient(
    private val hlConfig: HyperliquidConfig,
    private val kafkaConfig: KafkaConfig,
    private val kafkaProducer: KafkaAvroProducer,
    private val klineAvroMapper: KlineAvroMapper,
    private val metrics: AppMetrics,
) : AutoCloseable {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private val objectMapper: ObjectMapper = jacksonObjectMapper()
    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .pingInterval(20, TimeUnit.SECONDS)
        .build()

    private val isRunning = AtomicBoolean(false)
    private val messageCount = AtomicLong(0)
    private var webSocket: WebSocket? = null
    private var currentReconnectDelay = hlConfig.reconnectDelayMs

    fun connect() {
        isRunning.set(true)
        doConnect()
    }

    private fun doConnect() {
        if (!isRunning.get()) return

        logger.info { "Connecting to Hyperliquid WebSocket: ${hlConfig.wsUrl}" }

        val request = Request.Builder()
            .url(hlConfig.wsUrl)
            .build()

        webSocket = httpClient.newWebSocket(request, object : WebSocketListener() {

            override fun onOpen(webSocket: WebSocket, response: Response) {
                logger.info {
                    "WebSocket connected — subscribing to ${hlConfig.coins.size} coins × " +
                        "${hlConfig.klineIntervals.size} intervals"
                }
                currentReconnectDelay = hlConfig.reconnectDelayMs
                subscribeAll(webSocket)
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                handleMessage(text)
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                logger.info { "WebSocket closing: code=$code, reason=$reason" }
                webSocket.close(1000, null)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                logger.info { "WebSocket closed: code=$code, reason=$reason" }
                scheduleReconnect()
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                logger.error(t) { "WebSocket failure — response: ${response?.code}" }
                scheduleReconnect()
            }
        })
    }

    /**
     * Sends subscription messages for all coin × interval combinations.
     */
    private fun subscribeAll(ws: WebSocket) {
        var subCount = 0
        for (coin in hlConfig.coins) {
            for (interval in hlConfig.klineIntervals) {
                val sub = objectMapper.writeValueAsString(mapOf(
                    "method" to "subscribe",
                    "subscription" to mapOf(
                        "type" to "candle",
                        "coin" to coin,
                        "interval" to interval,
                    )
                ))
                ws.send(sub)
                subCount++
            }
        }
        logger.info { "Sent $subCount subscription(s)" }
    }

    /**
     * Parses a Hyperliquid WebSocket message and routes candle data to Kafka.
     */
    private fun handleMessage(text: String) {
        if (!isRunning.get()) return
        try {
            val ingestionTime = System.currentTimeMillis()

            val root: JsonNode = objectMapper.readTree(text)
            val channel = root.get("channel")?.asText()

            // Subscription confirmations
            if (channel == "subscriptionResponse") {
                logger.debug { "Subscription confirmed: ${root.get("data")}" }
                return
            }

            if (channel != "candle") {
                // Ignore non-candle messages (e.g., pong, error)
                return
            }

            val data = root.get("data") ?: return
            val candle = objectMapper.treeToValue(data, HyperliquidCandle::class.java)

            if (candle.s.isBlank() || candle.o.isBlank()) {
                logger.warn { "Skipping invalid candle: symbol='${candle.s}', open='${candle.o}'" }
                return
            }

            // Publish to Kafka
            val topic = kafkaConfig.klineTopic(candle.s, candle.i)
            val avroRecord = klineAvroMapper.toGenericRecord(candle, ingestionTime)
            kafkaProducer.send(topic, candle.s.uppercase(), avroRecord)

            val count = messageCount.incrementAndGet()
            metrics.wsMessagesProcessed.increment()
            if (count % 100 == 0L) {
                logger.debug { "Processed $count candle updates — last: ${candle.s} ${candle.i}" }
            }
        } catch (e: Exception) {
            logger.error(e) { "Failed to process message: ${text.take(200)}" }
        }
    }

    private fun scheduleReconnect() {
        if (!isRunning.get()) {
            logger.info { "Not reconnecting — shutdown in progress" }
            return
        }

        logger.info { "Reconnecting in ${currentReconnectDelay}ms..." }
        metrics.wsReconnects.increment()
        Thread.sleep(currentReconnectDelay)

        currentReconnectDelay = (currentReconnectDelay * hlConfig.reconnectBackoffMultiplier).toLong()
            .coerceAtMost(hlConfig.maxReconnectDelayMs)

        doConnect()
    }

    fun getMessageCount(): Long = messageCount.get()

    override fun close() {
        logger.info { "Shutting down WebSocket client..." }
        isRunning.set(false)
        webSocket?.close(1000, "Client shutting down")
        httpClient.dispatcher.executorService.shutdown()
        logger.info { "WebSocket client shut down. Total messages processed: ${messageCount.get()}" }
    }
}

package com.stitch80

import com.stitch80.config.AppConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.kafka.KafkaTopicManager
import com.stitch80.metrics.AppMetrics
import com.stitch80.metrics.MetricsServer
import com.stitch80.serialization.KlineAvroMapper
import com.stitch80.warmup.WarmupService
import com.stitch80.websocket.HyperliquidWebSocketClient
import mu.KotlinLogging
import java.util.concurrent.CountDownLatch

private val logger = KotlinLogging.logger {}

/**
 * Entry point for the Hyperliquid → Kafka producer.
 *
 * Startup sequence:
 *   1. Load config
 *   2. Start metrics server (Prometheus scrape endpoint)
 *   3. Ensure all required Kafka topics exist
 *   4. Warmup (if enabled): pre-load historical klines from Hyperliquid REST API
 *   5. Start WebSocket stream (candle subscriptions)
 *   6. Block until Ctrl+C / SIGTERM, then shut down gracefully
 */
fun main() {
    logger.info { "=== Hyperliquid Kafka Producer starting ===" }

    val config = AppConfig.load()
    logger.info {
        "Config loaded — coins: ${config.hyperliquid.coins}, " +
            "kline intervals: ${config.hyperliquid.klineIntervals}, " +
            "kline topic prefix: ${config.kafka.klineTopicPrefix}"
    }

    val appMetrics = AppMetrics()

    val metricsServer = MetricsServer(appMetrics.registry, config.metrics.port)
    if (config.metrics.enabled) {
        metricsServer.start()
    }

    val topicManager = KafkaTopicManager(config.kafka)
    topicManager.ensureTopicsExist(config.allTopics())

    val klineAvroMapper = KlineAvroMapper()
    val kafkaProducer = KafkaAvroProducer(config.kafka, appMetrics)

    // Warmup phase: pre-load historical candles from Hyperliquid REST API
    // so downstream indicators are not cold when WebSocket starts.
    // Runs synchronously — completes and flushes before WebSocket connects.
    if (config.warmup.enabled) {
        logger.info { "Starting warmup phase..." }
        WarmupService(config.warmup, config.kafka, kafkaProducer, klineAvroMapper)
            .execute(config.hyperliquid.coins, config.hyperliquid.klineIntervals)
        logger.info { "Warmup complete. Starting WebSocket..." }
    }

    val webSocketClient = HyperliquidWebSocketClient(
        config.hyperliquid, config.kafka, kafkaProducer, klineAvroMapper, appMetrics
    )

    val shutdownLatch = CountDownLatch(1)

    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info { "Shutdown signal received — cleaning up..." }
        webSocketClient.close()
        kafkaProducer.close()
        metricsServer.close()
        shutdownLatch.countDown()
        logger.info { "=== Hyperliquid Kafka Producer stopped ===" }
    })

    webSocketClient.connect()

    logger.info { "Producer is running. Press Ctrl+C to stop." }
    shutdownLatch.await()
}

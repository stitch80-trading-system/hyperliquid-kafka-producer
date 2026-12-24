package com.stitch80.config

import com.stitch80.kline.SUPPORTED_INTERVALS
import com.typesafe.config.Config
import com.typesafe.config.ConfigFactory

data class HyperliquidConfig(
    val wsUrl: String,
    val coins: List<String>,
    val klineIntervals: List<String>,
    val reconnectDelayMs: Long,
    val maxReconnectDelayMs: Long,
    val reconnectBackoffMultiplier: Double,
)

data class TopicConfig(
    val partitions: Int,
    val replicationFactor: Short,
    val retentionMs: Long,
    val cleanupPolicy: String,
)

data class KafkaConfig(
    val bootstrapServers: String,
    val schemaRegistryUrl: String,
    val klineTopicPrefix: String,
    val acks: String,
    val retries: Int,
    val lingerMs: Int,
    val batchSize: Int,
    val compressionType: String,
    val topicConfig: TopicConfig,
) {
    /** Returns the per-coin, per-interval kline topic. Colons replaced with underscore for HIP-3 coins. */
    fun klineTopic(coin: String, interval: String): String {
        val safeCoin = coin.lowercase().replace(":", "_")
        return "$klineTopicPrefix.$safeCoin.$interval"
    }
}

data class MetricsConfig(
    val enabled: Boolean,
    val port: Int,
)

data class WarmupConfig(
    val enabled: Boolean,
    val startOffset: String,
    val restBaseUrl: String,
    val infoPath: String,
    val maxCandlesPerRequest: Int,
    val requestDelayMs: Long,
    val maxAttempts: Int = 5,
    val closeMarginMs: Long = 2000,
)

data class AppConfig(
    val hyperliquid: HyperliquidConfig,
    val kafka: KafkaConfig,
    val metrics: MetricsConfig,
    val warmup: WarmupConfig,
) {
    fun allTopics(): List<String> =
        hyperliquid.coins.flatMap { coin ->
            hyperliquid.klineIntervals.map { interval -> kafka.klineTopic(coin, interval) }
        }

    companion object {
        fun load(config: Config = ConfigFactory.load()): AppConfig {
            val app = config.getConfig("app")

            val hl = app.getConfig("hyperliquid").let { h ->
                HyperliquidConfig(
                    wsUrl = h.getString("ws-url"),
                    coins = h.getStringList("coins"),
                    klineIntervals = h.getStringList("kline-intervals").onEach { interval ->
                        require(interval in SUPPORTED_INTERVALS) {
                            "Unsupported kline interval '$interval' in app.hyperliquid.kline-intervals. " +
                                "Supported: ${SUPPORTED_INTERVALS.joinToString()}"
                        }
                    },
                    reconnectDelayMs = h.getLong("reconnect-delay-ms"),
                    maxReconnectDelayMs = h.getLong("max-reconnect-delay-ms"),
                    reconnectBackoffMultiplier = h.getDouble("reconnect-backoff-multiplier"),
                )
            }

            val kafka = app.getConfig("kafka").let { k ->
                val topicConfig = k.getConfig("topics").let { t ->
                    TopicConfig(
                        partitions = t.getInt("partitions"),
                        replicationFactor = t.getInt("replication-factor").toShort(),
                        retentionMs = t.getLong("retention-ms"),
                        cleanupPolicy = t.getString("cleanup-policy"),
                    )
                }
                KafkaConfig(
                    bootstrapServers = k.getString("bootstrap-servers"),
                    schemaRegistryUrl = k.getString("schema-registry-url"),
                    klineTopicPrefix = k.getString("kline-topic-prefix"),
                    acks = k.getString("acks"),
                    retries = k.getInt("retries"),
                    lingerMs = k.getInt("linger-ms"),
                    batchSize = k.getInt("batch-size"),
                    compressionType = k.getString("compression-type"),
                    topicConfig = topicConfig,
                )
            }

            val metrics = app.getConfig("metrics").let { m ->
                MetricsConfig(
                    enabled = m.getBoolean("enabled"),
                    port = m.getInt("port"),
                )
            }

            val warmup = app.getConfig("warmup").let { w ->
                WarmupConfig(
                    enabled = w.getBoolean("enabled"),
                    startOffset = w.getString("start-offset"),
                    restBaseUrl = w.getString("rest-base-url"),
                    infoPath = w.getString("info-path"),
                    maxCandlesPerRequest = w.getInt("max-candles-per-request"),
                    requestDelayMs = w.getLong("request-delay-ms"),
                    maxAttempts = w.getInt("max-attempts"),
                    closeMarginMs = w.getLong("close-margin-ms"),
                )
            }

            return AppConfig(hyperliquid = hl, kafka = kafka, metrics = metrics, warmup = warmup)
        }
    }
}

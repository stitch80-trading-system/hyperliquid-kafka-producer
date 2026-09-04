package com.stitch80.metrics

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.binder.jvm.*
import io.micrometer.core.instrument.binder.system.ProcessorMetrics
import io.micrometer.core.instrument.binder.system.UptimeMetrics
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry

class AppMetrics {

    val registry: PrometheusMeterRegistry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT)

    val kafkaRecordsSent: Counter = Counter.builder("hyperliquid_producer.kafka.records.sent")
        .description("Total Avro records successfully sent to Kafka")
        .register(registry)

    val kafkaRecordsFailed: Counter = Counter.builder("hyperliquid_producer.kafka.records.failed")
        .description("Total Kafka send failures")
        .register(registry)

    val wsMessagesProcessed: Counter = Counter.builder("hyperliquid_producer.websocket.messages.processed")
        .description("Total WebSocket messages successfully processed")
        .register(registry)

    val wsReconnects: Counter = Counter.builder("hyperliquid_producer.websocket.reconnects")
        .description("Total WebSocket reconnection attempts")
        .register(registry)

    init {
        JvmMemoryMetrics().bindTo(registry)
        JvmGcMetrics().bindTo(registry)
        JvmHeapPressureMetrics().bindTo(registry)
        JvmThreadMetrics().bindTo(registry)
        ClassLoaderMetrics().bindTo(registry)
        ProcessorMetrics().bindTo(registry)
        UptimeMetrics().bindTo(registry)
    }
}

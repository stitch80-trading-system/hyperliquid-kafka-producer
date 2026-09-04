package com.stitch80.kafka

import com.stitch80.config.KafkaConfig
import com.stitch80.metrics.AppMetrics
import io.confluent.kafka.serializers.KafkaAvroSerializer
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig
import mu.KotlinLogging
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.serialization.StringSerializer
import java.util.*
import java.util.concurrent.atomic.AtomicLong

class KafkaAvroProducer(
    private val config: KafkaConfig,
    private val metrics: AppMetrics,
) : AutoCloseable {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private val producer: KafkaProducer<String, GenericRecord>
    private val sentCount = AtomicLong(0)
    private val failedCount = AtomicLong(0)

    init {
        val props = Properties().apply {
            put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
            put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer::class.java.name)
            put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer::class.java.name)
            put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, config.schemaRegistryUrl)
            put(ProducerConfig.ACKS_CONFIG, config.acks)
            put(ProducerConfig.RETRIES_CONFIG, config.retries)
            put(ProducerConfig.LINGER_MS_CONFIG, config.lingerMs)
            put(ProducerConfig.BATCH_SIZE_CONFIG, config.batchSize)
            put(ProducerConfig.COMPRESSION_TYPE_CONFIG, config.compressionType)
            put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true)
        }
        producer = KafkaProducer(props)
        logger.info { "Kafka producer initialized — broker: ${config.bootstrapServers}, kline prefix: ${config.klineTopicPrefix}" }
    }

    fun send(topic: String, symbol: String, record: GenericRecord, headers: Headers? = null) {
        val producerRecord = if (headers != null) {
            ProducerRecord(topic, null, null, symbol, record, headers)
        } else {
            ProducerRecord(topic, symbol, record)
        }

        producer.send(producerRecord) { metadata: RecordMetadata?, exception: Exception? ->
            if (exception != null) {
                failedCount.incrementAndGet()
                metrics.kafkaRecordsFailed.increment()
                logger.error(exception) { "Failed to send record for $symbol to $topic" }
            } else {
                val count = sentCount.incrementAndGet()
                metrics.kafkaRecordsSent.increment()
                if (count % 100 == 0L) {
                    logger.info { "Sent $count records — latest: topic=${metadata?.topic()}, partition=${metadata?.partition()}" }
                }
            }
        }
    }

    fun flush() {
        logger.info { "Flushing Kafka producer — ${sentCount.get()} records sent so far..." }
        producer.flush()
    }

    fun getSentCount(): Long = sentCount.get()
    fun getFailedCount(): Long = failedCount.get()

    override fun close() {
        logger.info { "Closing Kafka producer — flushing pending records..." }
        producer.flush()
        producer.close()
        logger.info { "Kafka producer closed. Total sent: ${sentCount.get()}, failed: ${failedCount.get()}" }
    }
}

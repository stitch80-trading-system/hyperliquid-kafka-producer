package com.stitch80

import com.stitch80.config.KafkaConfig
import com.stitch80.config.TopicConfig
import com.stitch80.config.WarmupConfig
import com.stitch80.kafka.KafkaAvroProducer
import com.stitch80.metrics.AppMetrics
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.Serializer
import org.apache.kafka.common.serialization.StringSerializer
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset

const val HOUR = 3_600_000L

/** An hour boundary, used as the origin of the candle open times in tests. */
val T0: Long = Instant.parse("2026-01-10T00:00:00Z").toEpochMilli()

class MutableClock(var now: Long) : Clock() {
    override fun instant(): Instant = Instant.ofEpochMilli(now)
    override fun getZone(): ZoneId = ZoneOffset.UTC
    override fun withZone(zone: ZoneId): Clock = this
}

fun kafkaConfig() = KafkaConfig(
    bootstrapServers = "unused:9092",
    schemaRegistryUrl = "http://unused",
    klineTopicPrefix = "raw.hyperliquid.klines",
    acks = "all",
    retries = 3,
    lingerMs = 5,
    batchSize = 16384,
    compressionType = "snappy",
    topicConfig = TopicConfig(3, 1, 604_800_000, "delete"),
)

fun warmupConfig(baseUrl: String, startOffset: String, maxCandles: Int = 500) = WarmupConfig(
    enabled = true,
    startOffset = startOffset,
    restBaseUrl = baseUrl,
    infoPath = "/info",
    maxCandlesPerRequest = maxCandles,
    requestDelayMs = 0,
)

fun mockProducer(): MockProducer<String, GenericRecord> =
    MockProducer(true, StringSerializer(), Serializer<GenericRecord> { _, _ -> ByteArray(0) })

fun producer(mock: MockProducer<String, GenericRecord>) = KafkaAvroProducer(AppMetrics(), mock)

val ProducerRecord<String, GenericRecord>.openTime: Long get() = value().get("openTime") as Long

fun candleJson(openTime: Long, close: String = "1", coin: String = "BTC"): String =
    """{"t":$openTime,"T":${openTime + HOUR - 1},"s":"$coin","i":"1h","o":"1","h":"1","l":"1","c":"$close","v":"1","n":1}"""

/** Serves candleSnapshot requests; [respond] receives the requested startTime and endTime. */
fun MockWebServer.candles(respond: (Long, Long) -> MockResponse) {
    dispatcher = object : Dispatcher() {
        override fun dispatch(request: RecordedRequest): MockResponse {
            val body = request.body.readUtf8()
            fun field(name: String) = Regex("\"$name\":(\\d+)").find(body)!!.groupValues[1].toLong()
            return respond(field("startTime"), field("endTime"))
        }
    }
}

fun candlesResponse(openTimes: List<Long>) =
    MockResponse().setBody(openTimes.joinToString(",", "[", "]") { candleJson(it) })

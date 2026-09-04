package com.stitch80.serialization

import com.stitch80.model.HyperliquidCandle
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord

/**
 * Maps Hyperliquid candle data to Avro GenericRecords for Kafka serialization.
 * Schema is compatible with the Binance KlineEvent schema used by the processing core.
 */
class KlineAvroMapper {

    val schema: Schema = Schema.Parser().parse(
        this::class.java.getResourceAsStream("/avro/KlineEvent.avsc")
            ?: throw IllegalStateException("KlineEvent.avsc not found on classpath")
    )

    fun toGenericRecord(candle: HyperliquidCandle, ingestionTime: Long): GenericRecord =
        GenericData.Record(schema).apply {
            put("symbol", candle.s.uppercase())
            put("eventTime", ingestionTime)
            put("interval", candle.i)
            put("openTime", candle.openTime)
            put("closeTime", candle.closeTime)
            put("open", candle.o)
            put("high", candle.h)
            put("low", candle.l)
            put("close", candle.c)
            put("baseVolume", candle.v)
            put("quoteVolume", "0")
            put("numberOfTrades", candle.n)
            put("isClosed", false) // Close detection handled by processing core
            put("takerBuyBaseVolume", "0")
            put("takerBuyQuoteVolume", "0")
            put("ingestionTime", ingestionTime)
        }
}

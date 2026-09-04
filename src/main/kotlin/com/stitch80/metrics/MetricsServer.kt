package com.stitch80.metrics

import com.sun.net.httpserver.HttpServer
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import mu.KotlinLogging
import java.net.InetSocketAddress
import java.util.concurrent.Executors

class MetricsServer(
    private val registry: PrometheusMeterRegistry,
    private val port: Int,
) : AutoCloseable {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private lateinit var server: HttpServer

    fun start() {
        server = HttpServer.create(InetSocketAddress(port), 0)
        server.createContext("/metrics") { exchange ->
            val response = registry.scrape()
            val bytes = response.toByteArray(Charsets.UTF_8)
            exchange.responseHeaders.set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            exchange.sendResponseHeaders(200, bytes.size.toLong())
            exchange.responseBody.use { it.write(bytes) }
        }
        server.executor = Executors.newFixedThreadPool(2)
        server.start()
        logger.info { "Metrics server started — http://localhost:$port/metrics" }
    }

    override fun close() {
        if (::server.isInitialized) {
            server.stop(0)
            logger.info { "Metrics server stopped" }
        }
    }
}

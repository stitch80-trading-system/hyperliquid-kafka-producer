package com.stitch80.kafka

import com.stitch80.config.KafkaConfig
import com.stitch80.config.TopicConfig
import mu.KotlinLogging
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.common.errors.TopicExistsException
import java.util.*
import java.util.concurrent.ExecutionException
import org.apache.kafka.common.config.TopicConfig as KafkaTopicConfig

class KafkaTopicManager(
    private val config: KafkaConfig,
    private val adminFactory: (Properties) -> Admin = AdminClient::create,
) {

    companion object {
        private val logger = KotlinLogging.logger {}
    }

    private fun buildAdminClient(): Admin {
        val props = Properties().apply {
            put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers)
        }
        return adminFactory(props)
    }

    fun ensureTopicsExist(requiredTopics: List<String>) {
        logger.info { "Checking Kafka topics — required: ${requiredTopics.size} topic(s)" }

        buildAdminClient().use { admin ->
            val existingTopics: Set<String> = admin.listTopics().names().get().toSet()
            val missing = requiredTopics.filterNot { it in existingTopics }

            if (missing.isEmpty()) {
                logger.info { "All ${requiredTopics.size} topics already exist" }
                return
            }

            logger.info { "Creating ${missing.size} missing topic(s)" }
            val newTopics = missing.map { buildNewTopic(it, config.topicConfig) }
            val results = admin.createTopics(newTopics)

            var successCount = 0
            for (topicName in missing) {
                try {
                    results.values()[topicName]?.get()
                    logger.info { "Created topic '$topicName'" }
                    successCount++
                } catch (e: ExecutionException) {
                    // Another instance can create the topic between the listing and this call
                    if (e.cause !is TopicExistsException) {
                        throw IllegalStateException("Failed to create topic '$topicName': ${e.cause?.message}", e)
                    }
                    logger.info { "Topic '$topicName' already exists" }
                }
            }
            logger.info { "Topic provisioning complete — created $successCount topic(s)" }
        }
    }

    private fun buildNewTopic(name: String, cfg: TopicConfig) =
        NewTopic(name, cfg.partitions, cfg.replicationFactor).configs(
            mapOf(
                KafkaTopicConfig.RETENTION_MS_CONFIG to cfg.retentionMs.toString(),
                KafkaTopicConfig.CLEANUP_POLICY_CONFIG to cfg.cleanupPolicy,
            )
        )
}

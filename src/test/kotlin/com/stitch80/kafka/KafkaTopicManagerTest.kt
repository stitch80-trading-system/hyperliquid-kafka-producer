package com.stitch80.kafka

import com.stitch80.kafkaConfig
import io.mockk.every
import io.mockk.mockk
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.common.KafkaFuture
import org.apache.kafka.common.errors.TopicAuthorizationException
import org.apache.kafka.common.errors.TopicExistsException
import org.apache.kafka.common.internals.KafkaFutureImpl
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class KafkaTopicManagerTest {

    private fun managerWhereCreationFails(vararg failures: Pair<String, Exception>): KafkaTopicManager {
        val admin = mockk<Admin>(relaxed = true)
        every { admin.listTopics().names() } returns KafkaFuture.completedFuture(emptySet<String>())
        every { admin.createTopics(any()).values() } returns failures.associate { (topic, failure) ->
            topic to KafkaFutureImpl<Void>().apply { completeExceptionally(failure) }
        }
        return KafkaTopicManager(kafkaConfig()) { admin }
    }

    @Test
    fun `a failed topic creation stops startup and names the topic`() {
        val manager = managerWhereCreationFails("raw.btc.1h" to TopicAuthorizationException("denied"))

        val error = assertThrows(IllegalStateException::class.java) {
            manager.ensureTopicsExist(listOf("raw.btc.1h"))
        }

        assertTrue("raw.btc.1h" in error.message!!, error.message)
    }

    @Test
    fun `a topic that already exists is not an error`() {
        managerWhereCreationFails("raw.btc.1h" to TopicExistsException("exists"))
            .ensureTopicsExist(listOf("raw.btc.1h"))
    }
}

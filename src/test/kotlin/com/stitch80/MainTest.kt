package com.stitch80

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class MainTest {

    private class Exited(val status: Int) : RuntimeException()

    @Test
    fun `a startup failure is logged and ends the process with status 1`() {
        var exited: Exited? = null

        val errors = captureLogs("ERROR") {
            exited = assertThrows(Exited::class.java) {
                startOrExit<Unit>({ error("warmup failed") }) { throw Exited(it) }
            }
        }

        assertEquals(1, exited?.status)
        assertEquals(1, errors.size, errors.toString())
    }
}

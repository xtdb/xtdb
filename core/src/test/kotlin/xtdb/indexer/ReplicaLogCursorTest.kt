package xtdb.indexer

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import xtdb.api.log.InMemoryLog
import xtdb.api.log.ReplicaMessage
import xtdb.api.log.ReplicaMessage.NoOp
import java.time.InstantSource
import kotlin.time.Duration.Companion.seconds

@OptIn(ExperimentalCoroutinesApi::class)
class ReplicaLogCursorTest {

    private fun openLog() = InMemoryLog<ReplicaMessage>(InstantSource.system(), 0)

    private suspend fun InMemoryLog<ReplicaMessage>.append(count: Int) =
        repeat(count) { appendMessage(NoOp(termId = 1, termSeq = it.toLong())) }

    @Test
    fun `records are taken in log order, across polls`() = runTest {
        openLog().use { log ->
            log.withTail(0, -1) { tail ->
                val cursor = ReplicaLogCursor(tail) { 1.seconds }

                log.append(3)
                val first = List(2) { cursor.next()?.logOffset }

                log.append(2)
                val rest = List(3) { cursor.next()?.logOffset }

                assertEquals(listOf(0L, 1L, 2L, 3L, 4L), first + rest)
            }
        }
    }

    @Test
    fun `null only once every record has been taken and the timeout has passed`() = runTest {
        openLog().use { log ->
            log.append(2)

            log.withTail(0, -1) { tail ->
                val cursor = ReplicaLogCursor(tail) { 5.seconds }

                assertEquals(listOf(0L, 1L), List(2) { cursor.next()?.logOffset })
                assertEquals(0, testScheduler.currentTime)

                assertNull(cursor.next())
                assertEquals(5_000, testScheduler.currentTime)

                log.append(1)
                assertEquals(2L, cursor.next()?.logOffset, "the tip is not the end")
            }
        }
    }

    @Test
    fun `the timeout is drawn per poll, not per record`() = runTest {
        openLog().use { log ->
            log.append(3)

            log.withTail(0, -1) { tail ->
                testScheduler.runCurrent()

                var draws = 0
                val cursor = ReplicaLogCursor(tail) { draws++; 1.seconds }

                repeat(3) { cursor.next() }
                assertEquals(1, draws)

                cursor.next()
                assertEquals(2, draws)
            }
        }
    }

    @Test
    fun `a record peeked at is still the next one taken`() = runTest {
        openLog().use { log ->
            log.append(3)

            log.withTail(0, -1) { tail ->
                val cursor = ReplicaLogCursor(tail) { 1.seconds }

                assertEquals(listOf(0L, 0L), List(2) { cursor.peek()?.logOffset })
                assertEquals(0L, cursor.take().logOffset)

                assertEquals(1L, cursor.peek()?.logOffset)
                assertEquals(listOf(1L, 2L), List(2) { cursor.next()?.logOffset })
            }
        }
    }

    @Test
    fun `a peek draws one timeout, and taking what it found draws none`() = runTest {
        openLog().use { log ->
            log.withTail(0, -1) { tail ->
                var draws = 0
                val cursor = ReplicaLogCursor(tail) { draws++; 5.seconds }

                assertNull(cursor.peek())
                assertEquals(1, draws)
                assertEquals(5_000, testScheduler.currentTime)

                log.append(1)
                assertEquals(0L, cursor.peek()?.logOffset)
                assertEquals(0L, cursor.next()?.logOffset)
                assertEquals(2, draws)
            }
        }
    }
}

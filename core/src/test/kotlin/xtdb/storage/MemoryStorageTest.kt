package xtdb.storage

import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTimeoutPreemptively
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.api.storage.Storage
import xtdb.arrow.Relation
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.cache.MemoryCache
import xtdb.util.asPath
import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.concurrent.thread

class MemoryStorageTest : StorageTest() {
    override fun storage(): BufferPool = memoryStorage

    override fun openPartitionedStorage(partition: Int, totalPartitions: Int): BufferPool =
        Storage.inMemory().open(allocator, memoryCache, null, "xtdb", partition, totalPartitions)

    override lateinit var allocator: BufferAllocator
    private lateinit var memoryCache: MemoryCache
    private lateinit var memoryStorage: MemoryStorage

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
        memoryCache = MemoryCache.Factory().open(allocator)
        memoryStorage = MemoryStorage(allocator, epoch = 0)
    }

    @AfterEach
    fun tearDown() {
        memoryStorage.close()
        memoryCache.close()
        allocator.close()
    }

    private fun createArrowFileBytes(rowCount: Int = 100): ByteArray {
        val tmpKey = "tmp-arrow-file".asPath
        Relation(allocator, "a" ofType I32).use { rel ->
            val col = rel["a"]
            for (i in 0 until rowCount) {
                col.writeInt(i)
                rel.endRow()
            }
            memoryStorage.openArrowWriter(tmpKey, rel).use { writer ->
                writer.writePage()
                runBlocking { writer.end() }
            }
        }
        return memoryStorage.getByteArray(tmpKey).also {
            runBlocking { memoryStorage.deleteIfExists(tmpKey) }
        }
    }

    @Test
    fun `concurrent overwrite does not fail getByteArray, getFooter, or getRecordBatch`() {
        assertTimeoutPreemptively(Duration.ofSeconds(30)) {
            val bytesKey = "concurrent-bytes".asPath
            val payload = ByteArray(64 * 1024) { (it % 127).toByte() }
            runBlocking { memoryStorage.putObject(bytesKey, ByteBuffer.wrap(payload)) }

            val bytesStart = CountDownLatch(1)
            val bytesDone = AtomicBoolean(false)
            val bytesWriterErr = AtomicReference<Throwable?>(null)
            val bytesWriter = thread {
                try {
                    bytesStart.countDown()
                    while (!bytesDone.get()) {
                        runBlocking { memoryStorage.putObject(bytesKey, ByteBuffer.wrap(payload)) }
                    }
                } catch (t: Throwable) {
                    bytesWriterErr.set(t)
                }
            }
            try {
                bytesStart.await()
                repeat(3000) {
                    assertArrayEquals(payload, memoryStorage.getByteArray(bytesKey))
                }
            } finally {
                bytesDone.set(true)
                bytesWriter.join()
            }
            bytesWriterErr.get()?.let { throw it }

            val arrowKey = "concurrent-arrow".asPath
            val arrowBytes = createArrowFileBytes(100)
            runBlocking { memoryStorage.putObject(arrowKey, ByteBuffer.wrap(arrowBytes)) }

            val arrowStart = CountDownLatch(1)
            val arrowDone = AtomicBoolean(false)
            val arrowWriterErr = AtomicReference<Throwable?>(null)
            val arrowWriter = thread {
                try {
                    arrowStart.countDown()
                    while (!arrowDone.get()) {
                        runBlocking { memoryStorage.putObject(arrowKey, ByteBuffer.wrap(arrowBytes)) }
                    }
                } catch (t: Throwable) {
                    arrowWriterErr.set(t)
                }
            }
            try {
                arrowStart.await()
                runBlocking {
                    repeat(3000) {
                        val footer = memoryStorage.getFooter(arrowKey)
                        assertEquals(1, footer.recordBatches.size)
                        memoryStorage.getRecordBatch(arrowKey, 0).use { batch ->
                            assertEquals(100, batch.length)
                        }
                    }
                }
            } finally {
                arrowDone.set(true)
                arrowWriter.join()
            }
            arrowWriterErr.get()?.let { throw it }
        }
    }

    @Test
    fun `concurrent deleteIfExists only throws missing object and does not leak`() {
        assertTimeoutPreemptively(Duration.ofSeconds(30)) {
            val key = "concurrent-delete".asPath
            val arrowBytes = createArrowFileBytes(100)
            val missingMsg = "Object $key doesn't exist."

            val start = CountDownLatch(1)
            val done = AtomicBoolean(false)
            val writerErr = AtomicReference<Throwable?>(null)
            val writer = thread {
                try {
                    start.countDown()
                    while (!done.get()) {
                        runBlocking {
                            memoryStorage.putObject(key, ByteBuffer.wrap(arrowBytes))
                            memoryStorage.deleteIfExists(key)
                        }
                    }
                } catch (t: Throwable) {
                    writerErr.set(t)
                }
            }
            try {
                start.await()
                runBlocking {
                    repeat(2000) {
                        try {
                            assertArrayEquals(arrowBytes, memoryStorage.getByteArray(key))
                        } catch (e: IllegalStateException) {
                            assertEquals(missingMsg, e.message)
                        }
                        try {
                            assertEquals(1, memoryStorage.getFooter(key).recordBatches.size)
                        } catch (e: IllegalStateException) {
                            assertEquals(missingMsg, e.message)
                        }
                        try {
                            memoryStorage.getRecordBatch(key, 0).use { batch ->
                                assertEquals(100, batch.length)
                            }
                        } catch (e: IllegalStateException) {
                            assertTrue(
                                e.cause?.message == missingMsg,
                                "Unexpected cause for getRecordBatch failure: ${e.cause}"
                            )
                        }
                    }
                }
            } finally {
                done.set(true)
                writer.join()
            }
            writerErr.get()?.let { throw it }
        }
    }
}

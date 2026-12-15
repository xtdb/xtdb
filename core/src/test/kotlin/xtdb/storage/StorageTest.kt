package xtdb.storage

import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertTimeoutPreemptively
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import xtdb.api.error.Incorrect
import xtdb.api.storage.ObjectStore.StoredObject
import xtdb.arrow.IntVector
import xtdb.arrow.Relation
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.util.StringUtil.asLexHex
import xtdb.util.asPath
import xtdb.util.openChildAllocator
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.file.Path
import java.time.Duration
import kotlin.io.path.exists
import kotlin.io.path.listDirectoryEntries
import kotlin.io.path.readSymbolicLink

abstract class StorageTest {
    abstract fun storage(): BufferPool

    protected abstract val allocator: BufferAllocator

    /**
     * A pool for one partition of a multi-partition database.
     *
     * Only the factory-level validation below is asserted for every backend. MemoryStorage returns an
     * independent store per call, so cross-partition isolation is true by construction for it rather
     * than by path-scoping; backends whose partition pools share one underlying store assert that in
     * [PartitionedStorageTest].
     */
    abstract fun openPartitionedStorage(partition: Int, totalPartitions: Int): BufferPool

    @Test
    fun `missing object reads fail and do not poison later reads`() {
        assertTimeoutPreemptively(Duration.ofSeconds(5)) {
            val storage = storage()
            val key = "missing-object".asPath
            repeat(2) {
                assertThrows(Exception::class.java) { storage.getByteArray(key) }
            }

            val bytes = byteArrayOf(1, 2, 3)
            storage.putObjectSync(key, ByteBuffer.wrap(bytes))
            assertArrayEquals(bytes, storage.getByteArray(key))
        }
    }

    @Test
    fun listObjectTests_3545() {
        val storage = storage().apply {
            putObjectSync("a/b/c".asPath, ByteBuffer.wrap(ByteArray(10)))
            putObjectSync("a/b/d".asPath, ByteBuffer.wrap(ByteArray(10)))
            putObjectSync("a/e".asPath, ByteBuffer.wrap(ByteArray(10)))
        }

        Thread.sleep(100)

        fun storedObj(path: String) = StoredObject(path.asPath, 10)

        assertEquals(
            listOf(storedObj("a/b/c"), storedObj("a/b/d"), storedObj("a/e")),
            storage.listAllObjects("a".asPath)
        )
        assertEquals(
            listOf(storedObj("a/b/c"), storedObj("a/b/d")),
            storage.listAllObjects("a/b".asPath)
        )
    }

    protected fun BufferPool.writeBlock(blockIndex: Long, size: Int = 10) {
        putObjectSync("blocks/b${blockIndex.asLexHex}.binpb".asPath, ByteBuffer.wrap(ByteArray(size)))
    }

    @Test
    fun latestAvailableBlockIndexTest() {
        val storage = storage()
        val blockCount = 50L

        assertNull(storage.latestAvailableBlockIndex(), "no blocks yet")
        assertNull(storage.latestAvailableBlockIndex(null), "no blocks yet, explicit null")

        // pre-populate many blocks, simulating GC-off accumulation
        for (i in 0 until blockCount) {
            storage.writeBlock(i)
        }
        Thread.sleep(100)

        assertEquals(blockCount - 1, storage.latestAvailableBlockIndex(),
            "full listing finds latest block")
        assertEquals(blockCount - 1, storage.latestAvailableBlockIndex(0),
            "afterBlock=0 finds latest block")
        assertEquals(blockCount - 1, storage.latestAvailableBlockIndex(blockCount - 2),
            "afterBlock=penultimate finds latest")
        assertEquals(blockCount - 1, storage.latestAvailableBlockIndex(blockCount - 1),
            "afterBlock=latest, no new blocks, returns latest")

        // add a new block
        storage.writeBlock(blockCount)
        Thread.sleep(100)

        // invalidate cache to simulate TTL expiry — otherwise we'd get stale cached values
        storage.invalidateLatestAvailableBlockCache()

        assertEquals(blockCount, storage.latestAvailableBlockIndex(blockCount - 1),
            "afterBlock=old-latest finds new block")
        assertEquals(blockCount, storage.latestAvailableBlockIndex(blockCount),
            "afterBlock=new-latest, no newer blocks, returns new-latest")
        assertEquals(blockCount, storage.latestAvailableBlockIndex(0),
            "afterBlock=0 still finds latest across all blocks")
    }

    @Test
    fun testArrowFileSize() {
        val bp = storage()
        RootAllocator().use { al ->
            IntVector.open(al, false).use { fooVec ->
                fooVec.apply { writeInt(10); writeInt(42); writeInt(15) }
                val relation = Relation(al, linkedMapOf("foo" to fooVec), fooVec.valueCount)
                bp.openArrowWriter("foo".asPath, relation).use { writer ->
                    writer.writePage()
                    assertEquals(526, writer.endSync())
                }
            }
        }
    }

    @Test
    fun `a data file reads every page as the memory cache serves it`() {
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath
        val bp = storage()

        allocator.openChildAllocator("data-file-loader-test").use { al ->
            Relation(al, "a" ofType I32).use { rel ->
                bp.openArrowWriter(key, rel).use { writer ->
                    repeat(3) { page ->
                        repeat(4) { rel["a"].writeInt(page * 10 + it); rel.endRow() }
                        writer.writePage()
                        rel.clear()
                    }
                    writer.endSync()
                }
            }

            val cachedPages = runBlocking {
                (0 until 3).map { idx ->
                    bp.getRecordBatch(key, idx).use { rb ->
                        Relation.fromRecordBatch(al, bp.getFooter(key).schema, rb).use { it.asMaps }
                    }
                }
            }

            for (pool in listOf(bp, ReadOnlyBufferPool(bp))) {
                val loadedPages = runBlocking {
                    pool.openDataFile(key).use { dataFile ->
                        dataFile.footer.recordBatches.indices.map { idx ->
                            dataFile.getRecordBatch(idx).use { rb ->
                                Relation.fromRecordBatch(al, dataFile.footer.schema, rb).use { it.asMaps }
                            }
                        }
                    }
                }

                assertEquals(cachedPages, loadedPages, pool::class.simpleName)
            }
        }
    }

    @Test
    fun rejectsInvalidPartitionIndex() {
        assertThrows(Incorrect::class.java) { openPartitionedStorage(2, 2) }
        assertThrows(Incorrect::class.java) { openPartitionedStorage(-1, 1) }
        assertThrows(Incorrect::class.java) { openPartitionedStorage(0, 0) }
    }
}

internal fun openFilesUnder(dir: Path): List<Path>? {
    val fdDir = Path.of("/proc/self/fd")
    if (!fdDir.exists()) return null
    val root = dir.toRealPath()

    return fdDir.listDirectoryEntries().mapNotNull { fd ->
        try {
            fd.readSymbolicLink().takeIf { it.startsWith(root) }
        } catch (_: IOException) {
            null
        }
    }
}

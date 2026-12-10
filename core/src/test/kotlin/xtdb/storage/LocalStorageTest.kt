package xtdb.storage

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import xtdb.api.storage.Storage
import xtdb.arrow.Relation
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.cache.MemoryCache
import xtdb.util.asPath
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Files.createTempDirectory
import java.nio.file.Path
import kotlin.io.path.exists
import kotlin.io.path.readBytes

class LocalStorageTest : PartitionedStorageTest() {
    private lateinit var allocator: BufferAllocator
    private lateinit var memoryCache: MemoryCache
    private lateinit var localBufferPool: BufferPool

    @TempDir
    lateinit var partitionedPath: Path

    override fun storage(): BufferPool = localBufferPool

    // distinct dbName so the partitioned pools don't alias localBufferPool's namespace in the
    // shared memoryCache — they're different stores that would otherwise share cache keys
    override fun openPartitionedStorage(partition: Int, totalPartitions: Int): BufferPool =
        Storage.local(partitionedPath).open(allocator, memoryCache, null, "parted-db", partition, totalPartitions)

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
        memoryCache = MemoryCache.Factory().open(allocator)

        localBufferPool =
            Storage.local(createTempDirectory("local-buffer-pool-test"))
              .open(allocator, memoryCache, null, "xtdb")
    }

    @AfterEach
    fun tearDown() {
        localBufferPool.close()
        memoryCache.close()
        allocator.close()
    }

    @Test
    fun `partitioned pools nest under a parts-N marker on disk`() {
        openPartitionedStorage(0, 2).use { p0 ->
            openPartitionedStorage(1, 2).use { p1 ->
                p0.putObjectSync("blocks/b00.binpb".asPath, ByteBuffer.wrap(ByteArray(3)))
                p1.putObjectSync("blocks/b00.binpb".asPath, ByteBuffer.wrap(ByteArray(7)))
            }
        }

        val versionRoot = Storage.storageRoot(Storage.VERSION, 0)
        assertTrue(partitionedPath.resolve("parts/0").resolve(versionRoot).resolve("blocks/b00.binpb").exists())
        assertTrue(partitionedPath.resolve("parts/1").resolve(versionRoot).resolve("blocks/b00.binpb").exists())
    }

    @Test
    fun `single-partition pool keeps the unmarked on-disk layout`() {
        openPartitionedStorage(0, 1).use { bp ->
            bp.putObjectSync("blocks/b00.binpb".asPath, ByteBuffer.wrap(ByteArray(10)))
        }

        assertTrue(
            partitionedPath.resolve(Storage.storageRoot(Storage.VERSION, 0))
                .resolve("blocks/b00.binpb").exists()
        )
    }

    @Test
    fun `a data file's pages are read through a mapping kept once they're released, not the memory cache`() {
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath
        Relation(allocator, "a" ofType I32).use { relation ->
            localBufferPool.openArrowWriter(key, relation).use { writer ->
                repeat(10) { relation["a"].writeInt(it); relation.endRow() }
                writer.writePage()
                writer.endSync()
            }
        }

        runBlocking {
            localBufferPool.openDataFile(key).use { dataFile ->
                dataFile.getRecordBatch(0).use { rb ->
                    assertEquals(10, rb.length)
                    assertEquals(0, memoryCache.stats0.usedBytes)
                }
            }
        }

        assertEquals(1, memoryCache.dataFiles.stats.mappedFiles)
    }

    @Test
    fun `data-page reads count as record-batch requests, and mapping a data file as a memory-cache miss`() {
        val meterRegistry = SimpleMeterRegistry()
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath

        Storage.local(createTempDirectory("local-buffer-pool-test"))
            .open(allocator, memoryCache, null, "counted-db", meterRegistry = meterRegistry)
            .use { bp ->
                Relation(allocator, "a" ofType I32).use { relation ->
                    bp.openArrowWriter(key, relation).use { writer ->
                        repeat(10) { relation["a"].writeInt(it); relation.endRow() }
                        writer.writePage()
                        writer.endSync()
                    }
                }

                runBlocking {
                    bp.openDataFile(key).use { dataFile ->
                        repeat(2) { dataFile.getRecordBatch(0).close() }
                    }
                }
            }

        assertEquals(2.0, meterRegistry.counter("record-batch-requests").count())
        assertEquals(1.0, meterRegistry.counter("memory-cache-misses").count())
    }

    @Test
    fun testCopyObject() {
        val localStorage = localBufferPool as LocalStorage
        val testData = "Hello, LocalStorage copyObject test!".toByteArray()
        val srcPath = "test/original.txt".asPath
        val destPath = "test/copy.txt".asPath
        val outsidePath = "../outside/external-copy.txt".asPath
        
        // Put original object
        localStorage.putObjectSync(srcPath, ByteBuffer.wrap(testData))
        
        // Test copying within root directory
        localStorage.copyObjectSync(srcPath, destPath)
        
        // Verify both files exist on disk
        val rootPath = localStorage.rootPath
        val srcFile = rootPath.resolve(srcPath)
        val destFile = rootPath.resolve(destPath)
        
        assertTrue(srcFile.exists(), "Source file should exist")
        assertTrue(destFile.exists(), "Destination file should exist") 
        
        // Verify content is the same
        val srcContent = srcFile.readBytes()
        val destContent = destFile.readBytes()
        assertEquals(testData.contentToString(), srcContent.contentToString())
        assertEquals(testData.contentToString(), destContent.contentToString())
        
        // Test copying outside root directory (using .. to go up)
        localStorage.copyObjectSync(srcPath, outsidePath)
        
        // Verify the file exists outside root
        val outsideFile = rootPath.resolve(outsidePath).normalize()
        assertTrue(outsideFile.exists(), "Outside file should exist")
        
        val outsideContent = outsideFile.readBytes()
        assertEquals(testData.contentToString(), outsideContent.contentToString())
        
        // Verify the outside file is actually outside the root directory
        assertTrue(!outsideFile.startsWith(rootPath), "Outside file should be outside root directory")
    }
}

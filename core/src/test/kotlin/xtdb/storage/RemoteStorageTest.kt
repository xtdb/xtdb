package xtdb.storage

import java.net.URI
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD
import org.junit.jupiter.api.extension.ExtendWith
import org.junit.jupiter.api.io.TempDir
import java.util.concurrent.TimeUnit.SECONDS
import xtdb.api.Remote
import xtdb.api.RemoteAlias
import xtdb.api.error.Unavailable
import xtdb.api.storage.InMemoryBucket
import xtdb.api.storage.ObjectStore
import xtdb.api.storage.PrefixedObjectStore
import xtdb.api.storage.Storage
import xtdb.api.storage.Storage.remote
import xtdb.api.storage.StoreOperation.ABORT
import xtdb.api.storage.StoreOperation.COMPLETE
import xtdb.api.storage.StoreOperation.UPLOAD
import xtdb.arrow.Relation
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.arrow.schema
import xtdb.cache.DiskCache
import xtdb.cache.MemoryCache
import xtdb.test.AllocatorResolver
import xtdb.util.asPath
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import kotlin.io.path.listDirectoryEntries
import kotlin.io.path.readBytes
import kotlin.io.path.writeBytes
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import com.google.protobuf.Any as ProtoAny

@ExtendWith(AllocatorResolver::class)
class RemoteStorageTest : PartitionedStorageTest() {
    override fun storage(): BufferPool = remoteBufferPool

    override lateinit var allocator: BufferAllocator
    private lateinit var memoryCache: MemoryCache
    private lateinit var diskCache: DiskCache
    private lateinit var remoteBufferPool: RemoteBufferPool
    private lateinit var xtdbBucket: InMemoryBucket
    private lateinit var partedBucket: InMemoryBucket

    // hands every open a prefixing view onto one shared bucket, the way the cloud stores resolve their
    // prefix over a single durable bucket — so assertions read the pool's real key-space off the bucket
    // rather than downcasting the pool's client
    class PrefixingObjectStoreFactory(val bucket: InMemoryBucket) : ObjectStore.Factory {
        override fun openObjectStore(storageRoot: Path, remotes: Map<RemoteAlias, Remote>): ObjectStore =
            PrefixedObjectStore(storageRoot, bucket)

        override val configProto: ProtoAny
            get() = ProtoAny.newBuilder().build()
    }

    // partitioned pools get their own bucket and a distinct dbName, so they neither alias
    // remoteBufferPool's namespace in the node-shared caches nor pollute its key-space observations
    override fun openPartitionedStorage(partition: Int, totalPartitions: Int): BufferPool =
        remote(PrefixingObjectStoreFactory(partedBucket))
            .open(allocator, memoryCache, diskCache, "parted-db", partition, totalPartitions)

    @BeforeEach
    fun setUp(@TempDir localDiskCachePath: Path, al: BufferAllocator) {
        allocator = al
        memoryCache = MemoryCache.Factory().open(al)
        diskCache = DiskCache.Factory(localDiskCachePath).build()
        xtdbBucket = InMemoryBucket()
        partedBucket = InMemoryBucket()
        remoteBufferPool =
            remote(PrefixingObjectStoreFactory(xtdbBucket))
                .open(al, memoryCache, diskCache, "xtdb") as RemoteBufferPool

        // Mocking small value for MIN_MULTIPART_PART_SIZE
        RemoteBufferPool.minMultipartPartSize = 320
    }

    @AfterEach
    fun tearDown() {
        remoteBufferPool.close()
        memoryCache.close()
    }

    @Test
    fun `partitioned pools scope object keys under parts-N`() {
        openPartitionedStorage(0, 2).use { p0 ->
            openPartitionedStorage(1, 2).use { p1 ->
                p0.putObjectSync("blocks/b00.binpb".asPath, ByteBuffer.wrap(ByteArray(3)))
                p1.putObjectSync("blocks/b00.binpb".asPath, ByteBuffer.wrap(ByteArray(7)))
            }
        }

        val versionRoot = Storage.storageRoot(Storage.VERSION, 0)
        assertEquals(
            listOf(
                "parts/0".asPath.resolve(versionRoot).resolve("blocks/b00.binpb"),
                "parts/1".asPath.resolve(versionRoot).resolve("blocks/b00.binpb"),
            ),
            partedBucket.buffers.keys.toList(),
            "raw object-store keys carry the partition marker"
        )
    }

    @Test
    fun `single-partition pool keeps the unmarked key-space`() {
        openPartitionedStorage(0, 1).use { bp ->
            bp.putObjectSync("blocks/b00.binpb".asPath, ByteBuffer.wrap(ByteArray(10)))
        }

        assertEquals(
            listOf(Storage.storageRoot(Storage.VERSION, 0).resolve("blocks/b00.binpb")),
            partedBucket.buffers.keys.toList(),
            "no partition marker at partitions = 1"
        )
    }

    /**
     * Lives here rather than in [PartitionedStorageTest] because only the remote backend can express it:
     * the disk cache is durable, so p0's entry is still there when p1 reads. Local has no disk cache, and
     * MemoryCache releases an entry once the last reference drops, so p1's read is a fresh miss that
     * reloads from its own root — the assertion would pass there even with the partition dropped from the
     * cache key.
     */
    @Test
    fun `partitions get their own entries in the node-shared caches`() {
        openPartitionedStorage(0, 2).use { p0 ->
            openPartitionedStorage(1, 2).use { p1 ->
                val key = "blocks/b00.binpb".asPath
                p0.putObjectSync(key, ByteBuffer.wrap(ByteArray(3)))
                p1.putObjectSync(key, ByteBuffer.wrap(ByteArray(7)))

                // p0 reads first, seeding the shared cache under this key
                assertEquals(3, p0.getByteArray(key).size, "partition 0 reads its own bytes")
                assertEquals(7, p1.getByteArray(key).size, "partition 1 isn't served partition 0's cache entry")
            }
        }
    }

    class LocationlessObjectStoreFactory(val bucket: InMemoryBucket) : ObjectStore.Factory {
        override fun openObjectStore(storageRoot: Path, remotes: Map<RemoteAlias, Remote>): ObjectStore =
            object : ObjectStore by PrefixedObjectStore(storageRoot, bucket) {
                override val location: URI? = null
            }

        override val configProto: ProtoAny
            get() = ProtoAny.newBuilder().build()
    }

    private fun openPool(factory: ObjectStore.Factory, dbName: String = "xtdb", epoch: Int = 0): BufferPool =
        remote(factory).epoch(epoch).open(allocator, memoryCache, diskCache, dbName)

    private fun BufferPool.writeRows(key: Path, rowCount: Int) {
        Relation(allocator, "a" ofType I32).use { relation ->
            openArrowWriter(key, relation).use { writer ->
                val v = relation["a"]
                repeat(rowCount) { v.writeInt(it); relation.endRow() }
                writer.writePage()
                writer.endSync()
            }
        }
    }

    private fun BufferPool.rowCount(key: Path): Int = runBlocking { getRecordBatch(key, 0).use { it.length } }

    @Test
    fun `a database re-attached on a different store reads that store, not the previous store's cache entries`() {
        val key = "blocks/b00.binpb".asPath

        openPool(PrefixingObjectStoreFactory(InMemoryBucket())).use { x ->
            x.putObjectSync(key, ByteBuffer.wrap(ByteArray(3)))
            assertEquals(3, x.getByteArray(key).size)
        }

        openPool(PrefixingObjectStoreFactory(InMemoryBucket())).use { y ->
            y.putObjectSync(key, ByteBuffer.wrap(ByteArray(7)))
            assertEquals(7, y.getByteArray(key).size)
        }
    }

    @Test
    fun `a database re-attached on a different store reads its own written files`() {
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath

        openPool(PrefixingObjectStoreFactory(InMemoryBucket())).use { x ->
            x.writeRows(key, 10)
            assertEquals(10, x.rowCount(key))
        }

        openPool(PrefixingObjectStoreFactory(InMemoryBucket())).use { y ->
            y.writeRows(key, 3)
            assertEquals(3, y.rowCount(key))
        }
    }

    private suspend fun awaitUnpinned() {
        withTimeout(5.seconds) {
            while (diskCache.pinningCache.stats0.pinnedBytes != 0L) delay(10.milliseconds)
        }
    }

    @Test
    fun `a data file pins its disk-cache entry only while a read runs`() {
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath
        remoteBufferPool.writeRows(key, 10)

        runBlocking {
            remoteBufferPool.openDataFile(key).use { dataFile ->
                awaitUnpinned()

                dataFile.getRecordBatch(0).use { rb ->
                    assertEquals(10, rb.length)
                    awaitUnpinned()
                }
            }
        }
    }

    @Test
    fun `a data file's failed read leaves its disk-cache entry unpinned`() {
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath
        remoteBufferPool.writeRows(key, 10)

        runBlocking {
            remoteBufferPool.openDataFile(key).use { dataFile ->
                val cached = Files.walk(diskCache.rootPath).use { paths ->
                    paths.filter { it.endsWith(key) }.toList().single()
                }
                cached.writeBytes(cached.readBytes().copyOf(16))

                assertThrows(Exception::class.java) { runBlocking { dataFile.getRecordBatch(0) } }

                awaitUnpinned()
            }
        }
    }

    @Test
    fun `a data file that fails to open leaves its disk-cache entry unpinned`() {
        val key = "tables/foo/data/not-arrow.arrow".asPath
        remoteBufferPool.putObjectSync(key, ByteBuffer.wrap(ByteArray(64)))

        assertThrows(Exception::class.java) { runBlocking { remoteBufferPool.openDataFile(key) } }

        runBlocking { awaitUnpinned() }
    }

    @Test
    fun `a data file's disk-cache entry arriving after its opener is cancelled is unpinned`() {
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath
        remoteBufferPool.writeRows(key, 10)

        val fetchGate = CompletableDeferred<Unit>()

        val gatedFactory = object : ObjectStore.Factory by LocationlessObjectStoreFactory(xtdbBucket) {
            override fun openObjectStore(storageRoot: Path, remotes: Map<RemoteAlias, Remote>): ObjectStore {
                val store = LocationlessObjectStoreFactory(xtdbBucket).openObjectStore(storageRoot, remotes)

                return object : ObjectStore by store {
                    override suspend fun getObject(k: Path, outPath: Path): Path {
                        fetchGate.await()
                        return store.getObject(k, outPath)
                    }
                }
            }
        }

        val evictableBeforeFetch = diskCache.pinningCache.stats0.evictableBytes

        openPool(gatedFactory).use { bp ->
            runBlocking {
                val opener = launch(start = CoroutineStart.UNDISPATCHED) { bp.openDataFile(key).close() }
                opener.cancelAndJoin()
                fetchGate.complete(Unit)

                withTimeout(5.seconds) {
                    while (diskCache.pinningCache.stats0.evictableBytes == evictableBeforeFetch) delay(10.milliseconds)
                }
                awaitUnpinned()
            }
        }
    }

    @Test
    fun `reading a data file's footer leaves no file open`() {
        val key = "tables/foo/data/l00-rc-b00.arrow".asPath
        remoteBufferPool.writeRows(key, 10)

        assumeTrue(openFilesUnder(diskCache.rootPath) != null, "needs /proc/self/fd")

        runBlocking { remoteBufferPool.getFooter(key) }

        assertEquals(emptyList<Path>(), openFilesUnder(diskCache.rootPath))
    }

    @Test
    fun `a storage-epoch bump doesn't read the previous epoch's cache entries`() {
        val bucket = InMemoryBucket()
        val key = "blocks/b00.binpb".asPath

        openPool(PrefixingObjectStoreFactory(bucket), epoch = 1).use { e1 ->
            e1.putObjectSync(key, ByteBuffer.wrap(ByteArray(3)))
            assertEquals(3, e1.getByteArray(key).size)
        }

        openPool(PrefixingObjectStoreFactory(bucket), epoch = 2).use { e2 ->
            e2.putObjectSync(key, ByteBuffer.wrap(ByteArray(7)))
            assertEquals(7, e2.getByteArray(key).size)
        }
    }

    @Test
    fun `one store opened under two database names shares its cache entries`() {
        val bucket = InMemoryBucket()
        val key = "blocks/b00.binpb".asPath

        openPool(PrefixingObjectStoreFactory(bucket), dbName = "a").use { a ->
            a.putObjectSync(key, ByteBuffer.wrap(ByteArray(3)))
            assertEquals(3, a.getByteArray(key).size)
        }

        bucket.buffers.clear()

        openPool(PrefixingObjectStoreFactory(bucket), dbName = "b").use { b ->
            assertEquals(3, b.getByteArray(key).size)
        }
    }

    @Test
    fun `a store with no location doesn't share cache entries between opens`() {
        val bucket = InMemoryBucket()
        val key = "blocks/b00.binpb".asPath

        openPool(LocationlessObjectStoreFactory(bucket)).use { first ->
            first.putObjectSync(key, ByteBuffer.wrap(ByteArray(3)))
            assertEquals(3, first.getByteArray(key).size)
        }

        bucket.buffers.clear()

        openPool(LocationlessObjectStoreFactory(bucket)).use { second ->
            second.putObjectSync(key, ByteBuffer.wrap(ByteArray(7)))
            assertEquals(7, second.getByteArray(key).size)
        }
    }

    @Test
    fun `openArrowWriter seeds the disk cache under the pool-scoped key`(al: BufferAllocator) = runTest {
        val key = Path.of("aw")
        Relation(al, "a" ofType I32).use { relation ->
            remoteBufferPool.openArrowWriter(key, relation).use { writer ->
                val v = relation["a"]
                for (i in 0 until 10) {
                    v.writeInt(i)
                    relation.endRow()
                }
                writer.writePage()
                writer.end()
            }
        }

        // only the disk cache can serve the read once the store forgets the object
        xtdbBucket.buffers.clear()
        assertNotNull(remoteBufferPool.getFooter(key))
    }

    @Test
    fun arrowIpcTest(al: BufferAllocator) = runTest {
        val path = Path.of("aw")
        Relation(al, "a" ofType I32).use { relation ->
            remoteBufferPool.openArrowWriter(path, relation).use { writer ->
                val v = relation["a"]
                for (i in 0 until 10) {
                    v.writeInt(i)
                    relation.endRow()
                }
                writer.writePage()
                writer.end()
            }
        }
        assertEquals(listOf(UPLOAD, UPLOAD, COMPLETE), xtdbBucket.calls)

        remoteBufferPool.getRecordBatch(path, 0).use { rb ->
            val footer = remoteBufferPool.getFooter(path)
            val rel = Relation.fromRecordBatch(al, footer.schema, rb)
            rel.close()
        }
    }

    /**
     * The bound asserted here is the production [requestTimeout]: everything stays on the test
     * dispatcher, so runTest's virtual clock skips it for free and there's nothing to rig. That also
     * makes runTest's own timeout the hang-protection — a regression cancels cleanly and fails the test.
     */
    @Test
    fun `a write to a store that never answers fails rather than hanging`() = runTest {
        val stall = InMemoryBucket.Stall().also { xtdbBucket.stall = it }

        assertInstanceOf(
            Unavailable::class.java,
            runCatching {
                remoteBufferPool.putObject("blocks/b00.binpb".asPath, ByteBuffer.wrap(ByteArray(10)))
            }.exceptionOrNull(),
            "the write failed rather than hanging"
        )

        assertTrue(stall.cancelled.isCompleted, "the stalled request was cancelled, not merely abandoned")
    }

    /**
     * No runTest here: parts upload on a real dispatcher, outside the test scheduler, so the bound is
     * real-clock and has to be shortened by hand. SEPARATE_THREAD because a regression would then wedge
     * the run rather than fail it, and the default thread mode only checks the clock after the fact.
     */
    @Test
    @Timeout(value = 30, unit = SECONDS, threadMode = SEPARATE_THREAD)
    fun `a stalled part upload aborts the multipart upload`(al: BufferAllocator) {
        val stall = InMemoryBucket.Stall().also { xtdbBucket.stall = it }

        val prevTimeout = requestTimeout
        requestTimeout = 100.milliseconds

        try {
            Relation(al, "a" ofType I32).use { relation ->
                remoteBufferPool.openArrowWriter(Path.of("aw"), relation).use { writer ->
                    val v = relation["a"]
                    for (i in 0 until 10) v.writeInt(i)
                    writer.writePage()
                    assertThrows(Unavailable::class.java) { writer.endSync() }
                }
            }
        } finally {
            requestTimeout = prevTimeout
        }

        assertTrue(stall.cancelled.isCompleted, "the stalled part upload was cancelled")
        assertEquals(listOf(ABORT), xtdbBucket.calls, "the parts were aborted rather than left orphaned")
    }

    @Test
    fun bufferPoolClearsUpArrowWriterTempFiles(al: BufferAllocator) {
        val rootPath = diskCache.rootPath
        val tmpDir = rootPath.resolve(".tmp")
        val schema = schema("a" ofType I32)

        Relation(al, schema).use { relation ->
            remoteBufferPool.openArrowWriter(Path.of("aw"), relation).use { writer ->
                val v = relation["a"]
                for (i in 0 until 10) v.writeInt(i)
                writer.writePage()
                writer.endSync()
            }
        }

        assertEquals(0, tmpDir.listDirectoryEntries().size)

        val exception = assertThrows(Exception::class.java) {
            Relation(al, schema).use { relation ->
                remoteBufferPool.openArrowWriter(Path.of("aw2"), relation).use { writer ->
                    // tmp file present
                    assertEquals(1, tmpDir.listDirectoryEntries().size)

                    val v = relation["a"]
                    for (i in 0 until 10) v.writeInt(i)
                    writer.writePage()
                    writer.endSync()
                    throw Exception("Test exception")
                }
            }
        }
        assertEquals("Test exception", exception.message)

        tmpDir.toFile().listFiles()?.let { assertEquals(0, it.size) }
    }
}

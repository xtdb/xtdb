package xtdb.catalog

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.test.StandardTestDispatcher
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import xtdb.api.log.Watchers
import xtdb.api.log.ReplicaMessage.OversizedMessage
import xtdb.api.storage.Storage
import xtdb.block.proto.Block
import xtdb.block.proto.block
import xtdb.block.proto.txKey
import xtdb.cache.MemoryCache
import xtdb.catalog.TableCatalog.Companion.latestBlock
import xtdb.garbage_collector.BlockGarbageCollector
import xtdb.storage.BufferPool
import xtdb.test.AllocatorResolver
import xtdb.time.InstantUtil.asMicros
import xtdb.api.TableRef
import xtdb.table.TableSlug
import xtdb.util.StringUtil.asLexHex
import kotlinx.coroutines.flow.MutableStateFlow
import xtdb.util.asPath
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

@ExtendWith(AllocatorResolver::class)
class BlockGarbageCollectorTest {

    private fun tableCatalogAt(block: Block?) =
        TableCatalog(MutableStateFlow(TableCatalog.initialState(block)))

    private fun writeBlock(bufferPool: BufferPool, index: Long, tableNames: List<String>, basePaths: List<Path>) {
        val block = block {
            blockIndex = index
            latestCompletedTx = txKey {
                txId = index
                systemTime = Instant.now().asMicros
            }
            this.tableNames.addAll(tableNames)
        }
        val bytes = ByteBuffer.wrap(block.toByteArray())
        basePaths.forEach { bufferPool.putObjectSync(it.resolve("b${index.asLexHex}.binpb"), bytes.duplicate()) }
    }

    private fun assertBlockCount(bufferPool: BufferPool, path: Path, expected: Int) {
        val files = bufferPool.listAllObjects(path).toList()
        assertEquals(expected, files.size, "Expected $expected block files at $path, but got ${files.size}")
    }

    @Test
    fun `garbageCollectBlocks deletes oldest blocks and per-table blocks`(@TempDir tempDir: Path, al: BufferAllocator) = runTest {
        MemoryCache.Factory().open(al).use { memoryCache ->
            Storage.local(tempDir).open(al, memoryCache, null, "xtdb").use { bufferPool ->
                // Write dummy blocks and table blocks
                val blocksPath = "blocks".asPath
                val table1BlockPath = TableSlug.of(TableRef("public", "foo")).tablePath.resolve(blocksPath)
                val table2BlockPath = TableSlug.of(TableRef("public", "bar")).tablePath.resolve(blocksPath)

                (1L..10L).forEach { index ->
                    writeBlock(
                        bufferPool, index, listOf("public/foo", "public/bar"),
                        listOf(blocksPath, table1BlockPath, table2BlockPath)
                    )
                }

                assertBlockCount(bufferPool, blocksPath, 10)
                assertBlockCount(bufferPool, table1BlockPath, 10)
                assertBlockCount(bufferPool, table2BlockPath, 10)

                val blockCat = tableCatalogAt(bufferPool.latestBlock)

                val gc = BlockGarbageCollector(
                    bufferPool, blockCat,
                    blocksToKeep = 3,
                    enabled = false,
                    dbName = "xtdb",
                )

                // Validate that the latest block is correct
                val latest = blockCat.snap()
                assertEquals(10L, latest.blockIdx)
                assertEquals(10L, latest.latestCompletedTx?.txId)

                gc.garbageCollectBlocks()

                // Validate that the oldest blocks are deleted, leaving only the latest 3 blocks
                assertBlockCount(bufferPool, blocksPath, 3)
                assertBlockCount(bufferPool, table1BlockPath, 3)
                assertBlockCount(bufferPool, table2BlockPath, 3)

                // Validate latest block still exists
                val latestBlockFile = bufferPool.listAllObjects(blocksPath).toList()
                    .find { it.key == blocksPath.resolve("b${10L.asLexHex}.binpb") }
                assertNotNull(latestBlockFile, "Expected latest block file to exist after GC, but it was deleted")
            }

        }
    }

    @Test
    fun `garbageCollectBlocks collects offloaded payloads once their block ages out`(
        @TempDir tempDir: Path, al: BufferAllocator,
    ) = runTest {
        MemoryCache.Factory().open(al).use { memoryCache ->
            Storage.local(tempDir).open(al, memoryCache, null, "xtdb").use { bufferPool ->
                val blocksPath = "blocks".asPath

                (1L..10L).forEach { index -> writeBlock(bufferPool, index, listOf("public/foo"), listOf(blocksPath)) }

                fun payloadAt(blockIndex: Long) =
                    OversizedMessage(Storage.VERSION, bufferPool.epoch, blockIndex, "payload-$blockIndex", termId = 1)
                        .path
                        .also { bufferPool.putObjectSync(it, ByteBuffer.wrap(byteArrayOf(1, 2, 3))) }

                val aged = payloadAt(6L)
                val kept = payloadAt(9L)

                BlockGarbageCollector(
                    bufferPool, tableCatalogAt(bufferPool.latestBlock),
                    blocksToKeep = 3,
                    enabled = false,
                    dbName = "xtdb",
                ).garbageCollectBlocks()

                val remaining = bufferPool.listAllObjects(OversizedMessage.oversizedDir).map { it.key }.toSet()

                assertEquals(setOf(kept), remaining, "keeps a payload whose block is still within blocksToKeep")
                assertFalse(aged in remaining, "collects a payload whose block has aged out")
            }
        }
    }

    @Test
    fun `garbageCollectBlocks only touches its own partition`(@TempDir tempDir: Path, al: BufferAllocator) = runTest {
        MemoryCache.Factory().open(al).use { memoryCache ->
            Storage.local(tempDir).open(al, memoryCache, null, "xtdb", 0, 2).use { p0 ->
                Storage.local(tempDir).open(al, memoryCache, null, "xtdb", 1, 2).use { p1 ->
                    val blocksPath = "blocks".asPath
                    val tableBlockPath = TableSlug.of(TableRef("public", "foo")).tablePath.resolve(blocksPath)

                    for (pool in listOf(p0, p1)) {
                        (1L..10L).forEach { index ->
                            writeBlock(pool, index, listOf("public/foo"), listOf(blocksPath, tableBlockPath))
                        }
                    }

                    val gc = BlockGarbageCollector(
                        p0, tableCatalogAt(p0.latestBlock),
                        blocksToKeep = 3,
                        enabled = false,
                        dbName = "xtdb",
                    )

                    gc.garbageCollectBlocks()

                    assertBlockCount(p0, blocksPath, 3)
                    assertBlockCount(p0, tableBlockPath, 3)

                    assertBlockCount(p1, blocksPath, 10)
                    assertBlockCount(p1, tableBlockPath, 10)
                }
            }
        }
    }

    @Test
    fun `garbageCollectBlocks keeps at most deleteParallelism DELETEs in flight`(
        @TempDir tempDir: Path, al: BufferAllocator,
    ) = runTest {
        MemoryCache.Factory().open(al).use { memoryCache ->
            Storage.local(tempDir).open(al, memoryCache, null, "xtdb").use { bufferPool ->
                val blocksPath = "blocks".asPath
                val tableBlockPath = TableSlug.of(TableRef("public", "foo")).tablePath.resolve(blocksPath)

                (1L..40L).forEach { index ->
                    writeBlock(bufferPool, index, listOf("public/foo"), listOf(blocksPath, tableBlockPath))
                }

                // deletes that suspend, as an object store's do
                val inFlight = AtomicInteger()
                val peak = AtomicInteger()
                val slowDeletes = object : BufferPool by bufferPool {
                    override suspend fun deleteIfExists(key: Path) {
                        peak.accumulateAndGet(inFlight.incrementAndGet(), ::maxOf)
                        try {
                            delay(20)
                            bufferPool.deleteIfExists(key)
                        } finally {
                            inFlight.decrementAndGet()
                        }
                    }
                }

                BlockGarbageCollector(
                    slowDeletes, tableCatalogAt(bufferPool.latestBlock),
                    blocksToKeep = 3,
                    enabled = false,
                    deleteParallelism = 4,
                    dbName = "xtdb",
                ).garbageCollectBlocks()

                assertBlockCount(bufferPool, blocksPath, 3)
                assertBlockCount(bufferPool, tableBlockPath, 3)
                assertTrue(peak.get() <= 4, "expected at most 4 DELETEs in flight, saw ${peak.get()}")
            }
        }
    }

    @Test
    fun `a failed sweep leaves the next cycle its full deleteParallelism`(
        @TempDir tempDir: Path, al: BufferAllocator,
    ) = runTest {
        MemoryCache.Factory().open(al).use { memoryCache ->
            Storage.local(tempDir).open(al, memoryCache, null, "xtdb").use { bufferPool ->
                writeFiveBlocksOfGarbage(bufferPool)

                val failing = AtomicBoolean(true)
                val inFlight = AtomicInteger()
                val peak = AtomicInteger()
                val deletes = object : BufferPool by bufferPool {
                    override suspend fun deleteIfExists(key: Path) {
                        if (failing.get()) throw IOException("503")
                        peak.accumulateAndGet(inFlight.incrementAndGet(), ::maxOf)
                        try {
                            delay(20)
                            bufferPool.deleteIfExists(key)
                        } finally {
                            inFlight.decrementAndGet()
                        }
                    }
                }

                val gc = BlockGarbageCollector(
                    deletes, tableCatalogAt(bufferPool.latestBlock),
                    blocksToKeep = 1, enabled = false,
                    deleteParallelism = 4,
                    dispatcher = StandardTestDispatcher(testScheduler),
                    dbName = "xtdb",
                )

                gc.garbageCollectBlocks()

                failing.set(false)
                gc.garbageCollectBlocks()

                Sweep.entries.forEach { assertBlockCount(bufferPool, it.dir, 1) }
                assertEquals(4, peak.get(), "DELETEs in flight after a failed cycle")
            }
        }
    }

    enum class Sweep(val dir: Path) {
        TOP_LEVEL_BLOCKS("blocks".asPath),
        TABLE_BLOCKS(TableSlug.of(TableRef("public", "foo")).tablePath.resolve("blocks")),
        OFFLOADED_PAYLOADS(OversizedMessage.oversizedDir),
    }

    private fun writeFiveBlocksOfGarbage(bufferPool: BufferPool) {
        (1L..5L).forEach { index ->
            writeBlock(bufferPool, index, listOf("public/foo"), listOf(Sweep.TOP_LEVEL_BLOCKS.dir, Sweep.TABLE_BLOCKS.dir))
            OversizedMessage(Storage.VERSION, bufferPool.epoch, index, "payload-$index", termId = 1)
                .path.also { bufferPool.putObjectSync(it, ByteBuffer.wrap(byteArrayOf(1))) }
        }
    }

    private fun databaseScope(watchers: Watchers) =
        CoroutineScope(SupervisorJob() + CoroutineExceptionHandler { _, e -> watchers.notifyError(e) })

    @ParameterizedTest
    @EnumSource(Sweep::class)
    fun `a resignation interrupting an object-store DELETE does not stop ingestion`(
        sweep: Sweep, @TempDir tempDir: Path, al: BufferAllocator,
    ) = runBlocking {
        MemoryCache.Factory().open(al).use { memoryCache ->
            Storage.local(tempDir).open(al, memoryCache, null, "xtdb").use { bufferPool ->
                writeFiveBlocksOfGarbage(bufferPool)

                val deleteStarted = CompletableDeferred<Unit>()

                val azureDeletes = object : BufferPool by bufferPool {
                    override suspend fun deleteIfExists(key: Path) =
                        if (!key.startsWith(sweep.dir)) bufferPool.deleteIfExists(key)
                        else runInterruptible(Dispatchers.IO) {
                            deleteStarted.complete(Unit)
                            // Mocks the Azure SDK: StorageImplUtils.sendRequest blocks on its HTTP call and, when interrupted,
                            // wraps the InterruptedException in a RuntimeException rather than letting it propagate (#6541).
                            try {
                                CountDownLatch(1).await()
                            } catch (e: InterruptedException) {
                                throw RuntimeException(e)
                            }
                        }
                }

                val watchers = Watchers(latestTxId = -1, latestSourceMsgId = -1)
                val gc = BlockGarbageCollector(
                    azureDeletes, tableCatalogAt(bufferPool.latestBlock),
                    blocksToKeep = 1, enabled = true, dbName = "xtdb",
                )

                val term = databaseScope(watchers).launch { gc.run() }
                gc.signal()
                deleteStarted.await()

                term.cancelAndJoin()

                assertNull(watchers.exception)
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Sweep::class)
    fun `a failed sweep leaves its garbage for the next cycle without stopping ingestion`(
        sweep: Sweep, @TempDir tempDir: Path, al: BufferAllocator,
    ) = runBlocking {
        MemoryCache.Factory().open(al).use { memoryCache ->
            Storage.local(tempDir).open(al, memoryCache, null, "xtdb").use { bufferPool ->
                writeFiveBlocksOfGarbage(bufferPool)

                val failing = AtomicBoolean(true)

                val flakyDeletes = object : BufferPool by bufferPool {
                    override suspend fun deleteIfExists(key: Path) {
                        if (failing.get() && key.startsWith(sweep.dir)) throw IOException("503")
                        bufferPool.deleteIfExists(key)
                    }
                }

                val watchers = Watchers(latestTxId = -1, latestSourceMsgId = -1)
                val gc = BlockGarbageCollector(
                    flakyDeletes, tableCatalogAt(bufferPool.latestBlock),
                    blocksToKeep = 1, enabled = true, dbName = "xtdb",
                )

                val term = databaseScope(watchers).launch { gc.run() }

                gc.awaitNoGarbage()
                assertNull(watchers.exception)
                assertBlockCount(bufferPool, sweep.dir, 5)
                Sweep.entries.filter { it != sweep }.forEach { assertBlockCount(bufferPool, it.dir, 1) }

                failing.set(false)
                gc.awaitNoGarbage()
                assertNull(watchers.exception)
                Sweep.entries.forEach { assertBlockCount(bufferPool, it.dir, 1) }

                term.cancelAndJoin()
            }
        }
    }

    /*
    TODO: Fix this test - race condition with ListAllObjects
    @Test
    fun `garbageCollectBlocks handles concurrent deletions gracefully`(@TempDir tempDir: Path) = runBlocking {
        val bufferPool: BufferPool = LocalBufferPool(
            Storage.localStorage(tempDir),
            Storage.VERSION,
            RootAllocator(),
            SimpleMeterRegistry()
        )

        val blocksPath = "blocks".asPath
        val tableBlockPath = "foo".tablePath.resolve(blocksPath)

        (1L..50000L).forEach { index ->
            writeBlock(bufferPool, index, listOf("foo"), listOf(blocksPath, tableBlockPath))
        }

        val allBlockKeys = bufferPool.listAllObjects(blocksPath).map { it.key }
        val allTableBlockKeys = bufferPool.listAllObjects(tableBlockPath).map { it.key }

        val catalog = BlockCatalog(bufferPool)

        coroutineScope {
            launch(Dispatchers.IO) {
                catalog.garbageCollectBlocks(blocksToKeep = 3)
            }

            launch(Dispatchers.IO) {
                delay(100) // Ensure GC starts first
                (20000 .. 40000 step 2).forEach { index ->
                    bufferPool.deleteIfExists(allBlockKeys[index])
                    bufferPool.deleteIfExists(allTableBlockKeys[index])
                }
            }
        }.join()

        assertBlockCount(bufferPool, blocksPath, 3)
    }*/
}

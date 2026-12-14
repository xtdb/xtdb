package xtdb.garbage_collector

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.SimulationTestUtils.Companion.createPartitionValue
import xtdb.api.error.Fault
import xtdb.database.PartitionState
import xtdb.storage.BufferPool
import xtdb.storage.MemoryStorage
import java.nio.file.Path
import java.time.Duration

class GarbageCollectorStoppedTest {

    private lateinit var allocator: BufferAllocator
    private lateinit var storage: MemoryStorage
    private lateinit var partitionState: PartitionState

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
        storage = MemoryStorage(allocator, epoch = 0)
        partitionState = PartitionState(createPartitionValue())
    }

    @AfterEach
    fun tearDown() {
        partitionState.close()
        storage.close()
        allocator.close()
    }

    private fun blockGc() = BlockGarbageCollector(
        storage, partitionState.tableCatalog,
        blocksToKeep = 1, enabled = true, dispatcher = Dispatchers.Default, dbName = "test"
    )

    private class StoreError : Error()

    private fun trieGc(bufferPool: BufferPool = storage) = TrieGarbageCollector(
        bufferPool, partitionState, "test", { _, _ -> },
        blocksToKeep = 1, garbageLifetime = Duration.ZERO, enabled = true, dispatcher = Dispatchers.Default,
    )

    @Test
    fun `block awaitNoGarbage after the loop has stopped fails rather than hangs`() = runBlocking {
        val gc = blockGc()

        launch(start = CoroutineStart.UNDISPATCHED) { gc.run() }.cancelAndJoin()

        withTimeout(5_000) { assertThrows<Fault> { gc.awaitNoGarbage() } }
        Unit
    }

    @Test
    fun `trie awaitNoGarbage after the loop has stopped fails rather than hangs`() = runBlocking {
        val gc = trieGc()

        launch(start = CoroutineStart.UNDISPATCHED) { gc.run() }.cancelAndJoin()

        withTimeout(5_000) { assertThrows<Fault> { gc.awaitNoGarbage() } }
        Unit
    }

    @Test
    fun `block awaitNoGarbage on a closed collector whose loop never ran fails rather than hangs`() = runBlocking {
        val gc = blockGc()
        CoroutineScope(Job().apply { cancel() }).launch { gc.run() }
        gc.close()

        withTimeout(5_000) { assertThrows<Fault> { gc.awaitNoGarbage() } }
        Unit
    }

    @Test
    fun `trie awaitNoGarbage on a closed collector whose loop never ran fails rather than hangs`() = runBlocking {
        val gc = trieGc()
        CoroutineScope(Job().apply { cancel() }).launch { gc.run() }
        gc.close()

        withTimeout(5_000) { assertThrows<Fault> { gc.awaitNoGarbage() } }
        Unit
    }

    @Test
    fun `trie awaitNoGarbage whose cycle throws an Error fails rather than hangs`() = runBlocking {
        val gc = trieGc(object : BufferPool by storage {
            override fun listAllObjects(dir: Path) = throw StoreError()
        })

        val loop = async(Job()) { gc.run() }

        withTimeout(5_000) { assertThrows<Fault> { gc.awaitNoGarbage() } }
        assertThrows<StoreError> { loop.await() }
        Unit
    }
}

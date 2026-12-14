package xtdb.compactor

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.job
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
import xtdb.api.log.SourceMessage.TriesAdded
import xtdb.api.log.Watchers
import xtdb.api.storage.Storage
import xtdb.database.DatabaseLogs
import xtdb.database.PartitionState
import xtdb.database.PartitionStorage
import xtdb.storage.MemoryStorage
import xtdb.table.fromSchemaAndTable
import xtdb.trie.Trie
import xtdb.trie.TrieCatalog

class CompactAllTest {

    private val job = object : Compactor.Job {
        override val table = fromSchemaAndTable("foo")
        override val trieKeys = listOf(Trie.l0Key(0).toString())
        override val part = ByteArray(0)
        override val outputTrieKey = Trie.Key(1, null, null, 0)
        override val partitionedByRecency = false
    }

    private val jobStarted = CompletableDeferred<Unit>()
    private val releaseJob = CompletableDeferred<Unit>()

    @Volatile
    private var jobDone = false

    private val gatedDriverFactory = object : Compactor.Driver.Factory {
        override fun create(
            allocator: BufferAllocator, partitionStorage: PartitionStorage,
            partitionState: PartitionState, watchers: Watchers
        ) = object : Compactor.Driver {
            override suspend fun executeJob(job: Compactor.Job): TriesAdded {
                jobStarted.complete(Unit)
                releaseJob.await()
                jobDone = true
                return TriesAdded(Storage.VERSION, 0, emptyList())
            }

            override suspend fun publishTries(triesAdded: TriesAdded) = Unit
            override fun close() = Unit
        }
    }

    private val jobCalculator = object : Compactor.JobCalculator {
        override fun availableJobs(trieCatState: TrieCatalog.State) = if (jobDone) emptyList() else listOf(job)
    }

    private lateinit var allocator: BufferAllocator
    private lateinit var storage: MemoryStorage
    private lateinit var scope: CoroutineScope

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
        storage = MemoryStorage(allocator, epoch = 0)
        scope = CoroutineScope(Dispatchers.Default)
    }

    @AfterEach
    fun tearDown() {
        runBlocking { scope.coroutineContext.job.cancelAndJoin() }
        storage.close()
        allocator.close()
    }

    private fun openCompactor(scope: CoroutineScope) =
        Compactor.Impl(gatedDriverFactory, null, jobCalculator, false, 1)
            .openForDatabase(
                scope, allocator,
                PartitionStorage(DatabaseLogs(null, null), storage, null),
                PartitionState(createPartitionValue()),
                Watchers(latestTxId = -1, latestSourceMsgId = -1)
            )

    @Test
    fun `compactAll after the loop has ended fails rather than hangs`() = runBlocking {
        openCompactor(scope).use { compactor ->
            withTimeout(5_000) { jobStarted.await() }
            scope.coroutineContext.job.cancelAndJoin()

            withTimeout(5_000) { assertThrows<Fault> { compactor.compactAll() } }
        }
        Unit
    }

    @Test
    fun `compactAll on a closed compactor whose loop never ran fails rather than hangs`() = runBlocking {
        val compactor = openCompactor(CoroutineScope(Job().apply { cancel() }))
        compactor.close()

        withTimeout(5_000) { assertThrows<Fault> { compactor.compactAll() } }
        Unit
    }

    @Test
    fun `concurrent compactAll callers all complete`() = runBlocking {
        openCompactor(scope).use { compactor ->
            withTimeout(5_000) { jobStarted.await() }

            val callers = List(2) { scope.launch(start = CoroutineStart.UNDISPATCHED) { compactor.compactAll() } }
            releaseJob.complete(Unit)

            withTimeout(5_000) { callers.joinAll() }
        }
    }
}

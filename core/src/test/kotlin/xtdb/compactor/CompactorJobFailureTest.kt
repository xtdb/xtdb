package xtdb.compactor

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.SimulationTestUtils.Companion.createPartitionValue
import xtdb.api.error.Busy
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
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

class CompactorJobFailureTest {

    private val jobError = IllegalStateException("job failed")

    private val job = object : Compactor.Job {
        override val table = fromSchemaAndTable("foo")
        override val trieKeys = listOf(Trie.l0Key(0).toString())
        override val part = ByteArray(0)
        override val outputTrieKey = Trie.Key(1, null, null, 0)
        override val partitionedByRecency = false
    }

    private val failingDriverFactory = object : Compactor.Driver.Factory {
        override fun create(
            allocator: BufferAllocator, partitionStorage: PartitionStorage,
            partitionState: PartitionState, watchers: Watchers
        ) = object : Compactor.Driver {
            override suspend fun executeJob(job: Compactor.Job): TriesAdded = throw jobError
            override suspend fun publishTries(triesAdded: TriesAdded) = Unit
            override fun close() = Unit
        }
    }

    private lateinit var allocator: BufferAllocator
    private lateinit var storage: MemoryStorage
    private lateinit var scope: CoroutineScope
    private lateinit var compactor: Compactor.ForDatabase

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
        storage = MemoryStorage(allocator, epoch = 0)
        scope = CoroutineScope(Dispatchers.Default)

        val jobCalculator = object : Compactor.JobCalculator {
            override fun availableJobs(trieCatState: TrieCatalog.State) = listOf(job)
        }

        compactor = Compactor.Impl(failingDriverFactory, null, jobCalculator, false, 1)
            .openForDatabase(
                scope, allocator,
                PartitionStorage(DatabaseLogs(null, null), storage, null),
                PartitionState(createPartitionValue()),
                Watchers(latestTxId = -1, latestSourceMsgId = -1)
            )
    }

    @AfterEach
    fun tearDown() {
        runBlocking { scope.coroutineContext.job.cancelAndJoin() }
        compactor.close()
        storage.close()
        allocator.close()
    }

    // coroutines' stack-trace recovery rethrows a copy, with the original as its cause
    private fun Throwable.isOrCausedBy(expected: Throwable) =
        generateSequence(this) { it.cause }.any { it === expected }

    @Test
    fun `compactAll fails with a failed job's error`() = runBlocking {
        val e = assertThrows<IllegalStateException> { withTimeout(30_000) { compactor.compactAll() } }
        assertTrue(e.isOrCausedBy(jobError))
    }

    @Test
    fun `a later compactAll fails with the same error`() = runBlocking {
        assertThrows<IllegalStateException> { withTimeout(30_000) { compactor.compactAll() } }

        val e = assertThrows<IllegalStateException> { withTimeout(30_000) { compactor.compactAll() } }
        assertTrue(e.isOrCausedBy(jobError))
    }
}

class CompactorBusyJobTest {

    private val job = object : Compactor.Job {
        override val table = fromSchemaAndTable("foo")
        override val trieKeys = listOf(Trie.l0Key(0).toString())
        override val part = ByteArray(0)
        override val outputTrieKey = Trie.Key(1, null, null, 0)
        override val partitionedByRecency = false
    }

    @Volatile
    private var busy = true

    @Volatile
    private var compacted = false

    private val busyDriverFactory = object : Compactor.Driver.Factory {
        override fun create(
            allocator: BufferAllocator, partitionStorage: PartitionStorage,
            partitionState: PartitionState, watchers: Watchers
        ) = object : Compactor.Driver {
            override suspend fun executeJob(job: Compactor.Job): TriesAdded {
                if (busy) throw Busy("every mapped data file is in use", "xtdb.data-files/mapping-cap-reached")
                return TriesAdded(Storage.VERSION, 0, emptyList())
            }

            override suspend fun publishTries(triesAdded: TriesAdded) {
                compacted = true
            }

            override fun close() = Unit
        }
    }

    private lateinit var allocator: BufferAllocator
    private lateinit var storage: MemoryStorage
    private lateinit var scope: CoroutineScope
    private lateinit var compactor: Compactor.ForDatabase

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
        storage = MemoryStorage(allocator, epoch = 0)
        scope = CoroutineScope(Dispatchers.Default)

        val jobCalculator = object : Compactor.JobCalculator {
            override fun availableJobs(trieCatState: TrieCatalog.State) = if (compacted) emptyList() else listOf(job)
        }

        compactor = Compactor.Impl(busyDriverFactory, null, jobCalculator, false, 1)
            .openForDatabase(
                scope, allocator,
                PartitionStorage(DatabaseLogs(null, null), storage, null),
                PartitionState(createPartitionValue()),
                Watchers(latestTxId = -1, latestSourceMsgId = -1)
            )
    }

    @AfterEach
    fun tearDown() {
        runBlocking { scope.coroutineContext.job.cancelAndJoin() }
        compactor.close()
        storage.close()
        allocator.close()
    }

    @Test
    fun `a busy job fails compactAll, and a later compactAll retries it`() = runBlocking {
        assertThrows<Busy> { withTimeout(30_000) { compactor.compactAll() } }

        busy = false
        withTimeout(30_000) { compactor.compactAll() }
        assertTrue(compacted)
    }

    @Test
    fun `a busy job is retried on the next block`() = runBlocking {
        assertThrows<Busy> { withTimeout(30_000) { compactor.compactAll() } }

        busy = false
        compactor.signalBlock()
        withTimeout(30_000) { while (!compacted) delay(10) }
    }
}

class CompactorBusyJobInterleavingTest {

    private fun job(n: Int) = object : Compactor.Job {
        override val table = fromSchemaAndTable("foo$n")
        override val trieKeys = listOf(Trie.l0Key(0).toString())
        override val part = ByteArray(0)
        override val outputTrieKey = Trie.Key(1, null, null, 0)
        override val partitionedByRecency = false
    }

    private val busyJob = job(1)
    private val slowJob = job(2)

    @Volatile
    private var busy = true
    private val busyJobCalls = AtomicInteger()
    private val compacted: MutableSet<String> = ConcurrentHashMap.newKeySet()

    private val slowJobStarted = CountDownLatch(1)
    private val slowJobRelease = CompletableDeferred<Unit>()
    private val loopBlocked = CountDownLatch(1)
    private val unblockLoop = CountDownLatch(1)

    private lateinit var executor: ExecutorService
    private lateinit var allocator: BufferAllocator
    private lateinit var storage: MemoryStorage
    private lateinit var scope: CoroutineScope
    private lateinit var compactor: Compactor.ForDatabase

    private fun drainExecutor() = executor.submit {}.get()

    @BeforeEach
    fun setUp() {
        executor = Executors.newSingleThreadExecutor()
        val dispatcher = executor.asCoroutineDispatcher()
        allocator = RootAllocator()
        storage = MemoryStorage(allocator, epoch = 0)
        scope = CoroutineScope(dispatcher)

        val driverFactory = object : Compactor.Driver.Factory {
            override fun create(
                allocator: BufferAllocator, partitionStorage: PartitionStorage,
                partitionState: PartitionState, watchers: Watchers
            ) = object : Compactor.Driver {
                override suspend fun executeJob(job: Compactor.Job): TriesAdded {
                    if (job === busyJob) {
                        busyJobCalls.incrementAndGet()
                        if (busy) throw Busy("every mapped data file is in use", "xtdb.data-files/mapping-cap-reached")
                    } else {
                        slowJobStarted.countDown()
                        slowJobRelease.await()
                        // queued ahead of the loop's handling of this job's result, which follows without suspending
                        executor.execute {
                            loopBlocked.countDown()
                            unblockLoop.await()
                        }
                    }
                    compacted += job.table.sym.toString()
                    return TriesAdded(Storage.VERSION, 0, emptyList())
                }

                override suspend fun publishTries(triesAdded: TriesAdded) = Unit

                override fun close() = Unit
            }
        }

        val jobCalculator = object : Compactor.JobCalculator {
            override fun availableJobs(trieCatState: TrieCatalog.State) =
                listOf(busyJob, slowJob).filter { it.table.sym.toString() !in compacted }
        }

        compactor = Compactor.Impl(driverFactory, null, jobCalculator, false, 2, dispatcher, dispatcher)
            .openForDatabase(
                scope, allocator,
                PartitionStorage(DatabaseLogs(null, null), storage, null),
                PartitionState(createPartitionValue()),
                Watchers(latestTxId = -1, latestSourceMsgId = -1)
            )
    }

    @AfterEach
    fun tearDown() {
        unblockLoop.countDown()
        runBlocking { scope.coroutineContext.job.cancelAndJoin() }
        compactor.close()
        storage.close()
        allocator.close()
        executor.shutdown()
    }

    @Test
    fun `a compactAll that arrives as another job finishes retries a postponed job`() = runBlocking {
        slowJobStarted.await()
        while (busyJobCalls.get() == 0) delay(10)
        drainExecutor()
        drainExecutor()

        busy = false
        slowJobRelease.complete(Unit)
        loopBlocked.await()

        val res = async(Dispatchers.Default, start = CoroutineStart.UNDISPATCHED) { compactor.compactAll() }
        unblockLoop.countDown()

        withTimeout(30_000) { res.await() }
        assertTrue(busyJob.table.sym.toString() in compacted)
    }
}

class CompactorFailedAndBusyJobTest {

    private fun job(n: Int) = object : Compactor.Job {
        override val table = fromSchemaAndTable("foo$n")
        override val trieKeys = listOf(Trie.l0Key(0).toString())
        override val part = ByteArray(0)
        override val outputTrieKey = Trie.Key(1, null, null, 0)
        override val partitionedByRecency = false
    }

    private val jobError = IllegalStateException("job failed")
    private val failingJob = job(1)
    private val busyJob = job(2)

    private val release = CompletableDeferred<Unit>()

    private lateinit var executor: ExecutorService
    private lateinit var allocator: BufferAllocator
    private lateinit var storage: MemoryStorage
    private lateinit var scope: CoroutineScope

    private fun drainExecutor() = executor.submit {}.get()

    @BeforeEach
    fun setUp() {
        executor = Executors.newSingleThreadExecutor()
        allocator = RootAllocator()
        storage = MemoryStorage(allocator, epoch = 0)
        scope = CoroutineScope(executor.asCoroutineDispatcher())
    }

    @AfterEach
    fun tearDown() {
        runBlocking { scope.coroutineContext.job.cancelAndJoin() }
        storage.close()
        allocator.close()
        executor.shutdown()
    }

    private fun openCompactor(jobs: List<Compactor.Job>): Compactor.ForDatabase {
        val dispatcher = executor.asCoroutineDispatcher()

        val driverFactory = object : Compactor.Driver.Factory {
            override fun create(
                allocator: BufferAllocator, partitionStorage: PartitionStorage,
                partitionState: PartitionState, watchers: Watchers
            ) = object : Compactor.Driver {
                override suspend fun executeJob(job: Compactor.Job): TriesAdded {
                    release.await()
                    if (job === busyJob) throw Busy("every mapped data file is in use", "xtdb.data-files/mapping-cap-reached")
                    throw jobError
                }

                override suspend fun publishTries(triesAdded: TriesAdded) = Unit
                override fun close() = Unit
            }
        }

        val jobCalculator = object : Compactor.JobCalculator {
            override fun availableJobs(trieCatState: TrieCatalog.State) = jobs
        }

        return Compactor.Impl(driverFactory, null, jobCalculator, false, 2, dispatcher, dispatcher)
            .openForDatabase(
                scope, allocator,
                PartitionStorage(DatabaseLogs(null, null), storage, null),
                PartitionState(createPartitionValue()),
                Watchers(latestTxId = -1, latestSourceMsgId = -1)
            )
    }

    private fun Throwable.isOrCausedBy(expected: Throwable) =
        generateSequence(this) { it.cause }.any { it === expected }

    private fun assertCompactAllFailsWithJobError(jobs: List<Compactor.Job>) = runBlocking {
        openCompactor(jobs).use { compactor ->
            val res = CoroutineScope(Dispatchers.Default).async(start = CoroutineStart.UNDISPATCHED) { compactor.compactAll() }
            drainExecutor()
            drainExecutor()
            release.complete(Unit)

            val e = assertThrows<IllegalStateException> { withTimeout(30_000) { res.await() } }
            assertTrue(e.isOrCausedBy(jobError))
        }
    }

    @Test
    fun `compactAll fails with a failed job's error, not a busy job's, when the busy job is queued first`() =
        assertCompactAllFailsWithJobError(listOf(busyJob, failingJob))

    @Test
    fun `compactAll fails with a failed job's error, not a busy job's, when the failed job is queued first`() =
        assertCompactAllFailsWithJobError(listOf(failingJob, busyJob))
}

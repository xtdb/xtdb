package xtdb.garbage_collector

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.Channel.Factory.CONFLATED
import kotlinx.coroutines.channels.Channel.Factory.UNLIMITED
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Semaphore
import xtdb.catalog.TableCatalog
import xtdb.catalog.TableCatalog.Companion.allBlockFiles
import xtdb.catalog.TableCatalog.Companion.tableBlocks
import xtdb.api.log.ReplicaMessage.OversizedMessage
import xtdb.storage.BufferPool
import xtdb.api.DatabaseName
import xtdb.api.error.Fault
import xtdb.util.StringUtil.fromLexHex
import xtdb.util.debug
import xtdb.util.logger
import xtdb.util.warn
import java.nio.file.Path

private val LOGGER = BlockGarbageCollector::class.logger

private const val DEFAULT_TABLE_PARALLELISM = 8
private const val DEFAULT_DELETE_PARALLELISM = 64

/**
 * Leader-owned cleanup of stale block / table-block files.
 *
 * The leader [signal]s at every block boundary; followers never construct one. Block garbage
 * only appears as a side-effect of block uploads, so this is the natural trigger — no timer
 * needed. Fire-and-forget: tx processing never waits for a GC cycle to complete — on a deployment
 * that hasn't collected in a while, the first cycle's backlog can be huge.
 *
 * Parallelism is bounded in two dimensions: [tableParallelism] tables concurrently,
 * [deleteParallelism] DELETEs in flight across the whole cycle (shared pool).
 */
@OptIn(ExperimentalCoroutinesApi::class)
class BlockGarbageCollector(
    private val bufferPool: BufferPool,
    private val tableCatalog: TableCatalog,
    private val blocksToKeep: Int,
    /** Gates the auto-signal from the leader's block-boundary path; direct `awaitNoGarbage()` is unaffected. */
    val enabled: Boolean,
    private val meterRegistry: MeterRegistry? = null,
    tableParallelism: Int = DEFAULT_TABLE_PARALLELISM,
    deleteParallelism: Int = DEFAULT_DELETE_PARALLELISM,
    /** Base for the parallel delete fan-out pools; the loop itself runs on its caller's thread. Sims inject the seeded dispatcher so deletes stay on the simulation's thread. */
    dispatcher: CoroutineDispatcher = Dispatchers.IO,
    dbName: DatabaseName,
) : AutoCloseable {

    // [signal] is fire-and-forget; bursts coalesce into one upcoming cycle.
    private val signalCh = Channel<Unit>(CONFLATED)

    // [awaitNoGarbage] callers each get a `CompletableDeferred` resumed after the next cycle —
    // every waiter must be preserved.
    private val awaitCh = Channel<CompletableDeferred<Unit>>(UNLIMITED, onUndeliveredElement = { it.cancel() })

    private val tableDispatcher = dispatcher.limitedParallelism(tableParallelism)
    private val deleteDispatcher = dispatcher.limitedParallelism(deleteParallelism)
    // The permit, not the dispatcher, bounds DELETEs in flight: a delete suspended on the store frees its dispatcher slot.
    private val deletePermits = Semaphore(deleteParallelism)

    private val blockDeleteTimer: Timer? = meterRegistry?.let {
        Timer.builder("xtdb.gc.block_files.delete.timer")
            .publishPercentiles(0.75, 0.95, 0.99)
            .tag("db", dbName)
            .register(it)
    }

    private val tableBlockDeleteTimer: Timer? = meterRegistry?.let {
        Timer.builder("xtdb.gc.table_block_files.delete.timer")
            .publishPercentiles(0.75, 0.95, 0.99)
            .tag("db", dbName)
            .register(it)
    }

    private val offloadedPayloadDeleteTimer: Timer? = meterRegistry?.let {
        Timer.builder("xtdb.gc.offloaded_payloads.delete.timer")
            .publishPercentiles(0.75, 0.95, 0.99)
            .tag("db", dbName)
            .register(it)
    }

    init {
        require(blocksToKeep >= 1) { "blocksToKeep must be >= 1, got $blocksToKeep" }
    }

    /** Collect on every trigger until cancelled. Nothing is serviced until this is running: [signal] queues, and [awaitNoGarbage] suspends. */
    suspend fun run(): Unit = coroutineScope {
        LOGGER.debug("Starting BlockGarbageCollector (enabled=$enabled, blocksToKeep=$blocksToKeep)")

        val pending = mutableListOf<CompletableDeferred<Unit>>()

        try {
            while (isActive) {
                pending.clear()

                // Wait for any trigger. Drain both channels each cycle so waiters arriving while
                // a cycle is running see a cycle that *started* after their suspension — not just
                // one that finished after it.
                select {
                    if (enabled) signalCh.onReceive { }
                    awaitCh.onReceive { pending += it }
                }

                try {
                    do {
                        signalCh.tryReceive()
                        while (true) pending.add(awaitCh.tryReceive().getOrNull() ?: break)
                        garbageCollectBlocks()
                    } while (drainTriggers(pending))

                    pending.forEach { it.complete(Unit) }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LOGGER.warn(e, "Block garbage collection cycle failed")
                    pending.forEach { it.completeExceptionally(e) }
                }
            }
        } finally {
            awaitCh.cancel()
            pending.forEach { it.cancel() }
        }
    }

    private fun drainTriggers(pending: MutableList<CompletableDeferred<Unit>>): Boolean {
        var any = signalCh.tryReceive().isSuccess
        while (true) {
            val w = awaitCh.tryReceive().getOrNull() ?: break
            pending.add(w)
            any = true
        }
        return any
    }

    private fun Path.parseBlockIndex(): Long? =
        Regex("b(\\p{XDigit}+)\\.binpb")
            .matchEntire(fileName.toString())
            ?.groups?.get(1)
            ?.value?.fromLexHex

    suspend fun garbageCollectBlocks() {
        LOGGER.debug("Garbage collecting blocks, keeping $blocksToKeep blocks")

        val latestBlockIndex = tableCatalog.snap().blockIdx ?: return

        fun Long.isGarbage(): Boolean = this != latestBlockIndex && this <= latestBlockIndex - blocksToKeep

        suspend fun deleteGarbage(
            paths: Sequence<Path>, blockIndexOf: (Path) -> Long?, gcTimer: Timer? = null,
        ) {
            coroutineScope {
                paths.filter { blockIndexOf(it)?.isGarbage() ?: false }.forEach { path ->
                    deletePermits.acquire()
                    launch(deleteDispatcher, start = CoroutineStart.ATOMIC) {
                        try {
                            ensureActive()
                            val timer = meterRegistry?.let { Timer.start(it) }
                            bufferPool.deleteIfExists(path)
                            gcTimer?.let { timer?.stop(it) }
                        } finally {
                            deletePermits.release()
                        }
                    }
                }
            }
        }

        // A supervisorScope child's failure would reach the Database scope's handler and stop ingestion (#6540).
        fun CoroutineScope.launchSweep(what: String, sweep: suspend () -> Unit) =
            launch(tableDispatcher) {
                try {
                    sweep()
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    LOGGER.warn(e, "Block GC failed for $what")
                }
            }

        supervisorScope {
            launchSweep("blocks") {
                deleteGarbage(
                    bufferPool.allBlockFiles.asSequence().map { it.key },
                    { it.parseBlockIndex() }, blockDeleteTimer,
                )
            }
        }

        supervisorScope {
            for (entry in tableCatalog.snap().entries) {
                launchSweep("blocks of table ${entry.slug}") {
                    deleteGarbage(
                        bufferPool.tableBlocks(entry.slug).asSequence().map { it.key },
                        { it.parseBlockIndex() }, tableBlockDeleteTimer,
                    )
                }
            }
        }

        // Needs no replica-log companion, for the same reason the block files above don't: a payload
        // outlives every record that can still reach a reader replaying from a block this GC has kept.
        supervisorScope {
            launchSweep("offloaded payloads") {
                deleteGarbage(
                    bufferPool.listAllObjects(OversizedMessage.oversizedDir).asSequence().map { it.key },
                    OversizedMessage::blockIndexOf, offloadedPayloadDeleteTimer,
                )
            }
        }
    }

    /**
     * Schedule a cycle, fire-and-forget. Bursts coalesce into a single upcoming cycle (the
     * underlying signal channel is conflated). Used by the leader's block-boundary path so tx
     * processing never blocks on GC progress.
     */
    fun signal() {
        signalCh.trySend(Unit)
    }

    /**
     * Suspend until a cycle that started at or after this call has run to completion — every
     * waiter sees a cycle whose start post-dated their arrival, even if another waiter joined
     * mid-cycle. Intended for tests and admin pokes; production triggers via [signal].
     *
     * Throws a [Fault] (`xtdb.gc/stopped`) if the collector stops, or has been closed, before that cycle completes.
     */
    suspend fun awaitNoGarbage() {
        val deferred = CompletableDeferred<Unit>()
        try {
            awaitCh.send(deferred)
            deferred.await()
        } catch (e: CancellationException) {
            currentCoroutineContext().ensureActive()
            throw Fault("block garbage collector stopped before collecting", "xtdb.gc/stopped", cause = e)
        }
    }

    fun awaitNoGarbageBlocking() = runBlocking { awaitNoGarbage() }

    override fun close() {
        awaitCh.cancel()
    }
}

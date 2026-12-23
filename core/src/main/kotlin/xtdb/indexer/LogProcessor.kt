package xtdb.indexer

import io.micrometer.core.instrument.Gauge
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.SendChannel
import org.apache.arrow.memory.BufferAllocator
import xtdb.NodeBase
import xtdb.api.DatabaseName
import xtdb.api.error.Interrupted
import xtdb.api.log.*
import xtdb.api.log.ReplicaMessage.NoOp
import xtdb.api.tx.ExternalSource
import xtdb.compactor.Compactor
import xtdb.database.Database
import xtdb.database.PartitionState
import xtdb.database.PartitionStorage
import xtdb.types.MessageId
import xtdb.util.closeOnCatch
import xtdb.util.debug
import xtdb.util.error
import xtdb.util.info
import xtdb.util.logger
import xtdb.util.warn
import java.time.Duration
import java.util.concurrent.atomic.AtomicLong

private val LOG = LogProcessor::class.logger

// Sentinels for `nextTermSeq`: the leader numbers its records from 1, so none of them is a real position.
/** The term was won by a claim carrying no position, so nothing in it is checked. */
private const val UNSEQUENCED = -1L

/** Resumed from a block whose boundary carried no position: the next record's is taken as given. */
private const val UNKNOWN_TERM_SEQ = 0L

/** A record of this term never reached the log: every later record of the term falls behind it. */
private const val VOIDED = Long.MAX_VALUE

// Shutdown, not a fault. MUST NOT reach `Watchers.notifyError`: `Failed` is absorbing, so a clean
// resignation or a node teardown would leave the database unqueryable until the process restarts.
internal val Throwable.isShutdownSignal
    get() = this is CancellationException || this is InterruptedException || this is Interrupted

/**
 * Re-cast a term-teardown cause as a cancellation, preserving the original for the logs.
 *
 * The failure *kind* is load-bearing for anything the term's source-log tail observes: a
 * CancellationException unwinds `processRecords` as cancellation, while anything else reaches the Database
 * scope's `CoroutineExceptionHandler`, which calls `watchers.notifyError`.
 */
internal fun Throwable?.asCancellation(): CancellationException =
    this as? CancellationException
        ?: CancellationException("leader term closed").also { c -> this?.let { c.initCause(it) } }

/** Appends [msg] and waits for it to be durable, for a caller that needs its id or cannot go on without it. */
internal suspend fun LogProcessor.LogsDriver.appendToReplica(msg: ReplicaMessage) =
    enqueueToReplica(msg).await()

/**
 * A replica record handed to a leader term, carrying the handle its sender waits on.
 *
 * Application runs on the term's coroutine rather than the tail's because it shares the term's block
 * state, live index and tx resolver with the clauses [LeaderLogProcessor.RunningTerm.run] arms — concurrently, a
 * tx could resolve during a block cut, which the term treats as unreachable.
 */
internal class ReplicaApply(val record: Log.Record<ReplicaMessage>) {
    val applied = CompletableDeferred<Unit>()
}

/**
 * Failure arrives as a cancellation whatever its cause, because the term reports its own: a caller that
 * sees this throw learns only that the term is over and its record still needs a home.
 */
internal suspend fun SendChannel<ReplicaApply>.applyAndAwait(record: Log.Record<ReplicaMessage>) =
    ReplicaApply(record).also { send(it) }.applied.await()

class LogProcessor(
    private val allocator: BufferAllocator,
    private val base: NodeBase,
    private val crashLogger: CrashLogger,
    private val partitionStorage: PartitionStorage,
    private val partitionState: PartitionState,
    private val dbName: DatabaseName,
    private val watchers: Watchers,
    private val compactor: Compactor.ForDatabase,
    private val dbCatalog: Database.Catalog?,
    private val externalSource: ExternalSource?,
    private val scope: CoroutineScope,
    private val skipTxs: Set<MessageId> = emptySet(),
    private val flushTimeout: Duration,
    // Injected so a simulation can seed it; each consumer caps its own fan-out off it.
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val logsDriver: LogsDriver =
        OffloadingLogsDriver(RealLogsDriver(partitionStorage), partitionStorage, partitionState),
    private val electionDriver: ElectionDriver = RealElectionDriver(partitionStorage.logs.replicaLog),
    private val readOnly: Boolean = false,
) {

    /** The partition's log appends, behind one seam, so that a test can fail or stall one. */
    interface LogsDriver {

        /**
         * Appends [msg], returning once its place in the replica log's order is fixed rather than once it
         * is durable — see [Log.enqueueMessage].
         *
         * Needs no atomicity across messages: a superseded leader is fenced by the term its records
         * carry (#5817).
         */
        suspend fun enqueueToReplica(msg: ReplicaMessage): Deferred<Log.MessageMetadata>

        /** [expectedBlockIdx] is -1 where no block has been cut yet. */
        suspend fun requestFlushBlock(expectedBlockIdx: Long): MessageId
    }

    class RealLogsDriver(partitionStorage: PartitionStorage) : LogsDriver {
        private val sourceLog = partitionStorage.sourceLog
        private val replicaLog = partitionStorage.replicaLog

        override suspend fun enqueueToReplica(msg: ReplicaMessage) = replicaLog.enqueueMessage(msg)

        override suspend fun requestFlushBlock(expectedBlockIdx: Long) =
            sourceLog.appendMessage(SourceMessage.FlushBlock(expectedBlockIdx)).msgId
    }

    private val replicaLog = partitionStorage.replicaLog
    private val bufferPool = partitionStorage.bufferPool
    private val hasExternalSource = externalSource != null

    /**
     * Where this partition's replica-log reader stands: the highest leader term seen, and its position in it.
     *
     * The partition's, not a role's. A role change opens a fresh follower, and a position seeded afresh from
     * the persisted block boundary would forget every term written since the last block flush — so the
     * same term could be admitted twice, once either side of a demote.
     *
     * Written by the reader coroutine alone. Volatile because tests read it from another thread.
     */
    @Volatile
    internal var highestTermSeen: Long = partitionState.tableCatalog.snap().boundaryTermId
        private set

    /** The position the next record of [highestTermSeen] has to carry, or one of the sentinels above. */
    private var nextTermSeq: Long =
        partitionState.tableCatalog.snap().boundaryTermSeq?.let { it + 1 }
            ?: if (highestTermSeen == 0L) UNSEQUENCED else UNKNOWN_TERM_SEQ

    private enum class Verdict {
        APPLY,

        /** Below the highest term seen: written by a leader the log has moved past. */
        FENCED,

        /** Behind this term's position: a losing claim, or a duplicate. */
        DISCARDED,

        /** This record's predecessor in its term is missing, so it and the rest of the term are voided. */
        VOIDED,
    }

    /**
     * Folds one record into this reader's place in the log's terms, logging it if it isn't to be applied.
     *
     * Every reader folds the same records and so reaches the same verdict on each, whatever its version,
     * role or starting point — see `allium/log-processor-lifecycle.allium`.
     */
    private fun admit(record: Log.Record<ReplicaMessage>): Verdict {
        val msgTerm = record.message.termId
        val termSeq = record.message.termSeq

        fun fenced() = Verdict.FENCED.also {
            LOG.debug { "[$dbName] discarding fenced record ${record.msgId} (term $msgTerm < $highestTermSeen)" }
        }

        fun discarded() = Verdict.DISCARDED.also {
            LOG.debug { "[$dbName] discarding record ${record.msgId} behind term $msgTerm's position (at $termSeq)" }
        }

        fun voided() = Verdict.VOIDED.also {
            LOG.warn("[$dbName] replica record ${record.msgId} (term $msgTerm, position $termSeq) follows a record that never reached the log — voiding the rest of term $msgTerm")
        }

        if (msgTerm < highestTermSeen) return fenced()

        // Claims open a term at position 0, so a new term starting anywhere else has lost its start.
        if (msgTerm > highestTermSeen) {
            highestTermSeen = msgTerm
            return when (termSeq) {
                null -> Verdict.APPLY.also { nextTermSeq = UNSEQUENCED }
                0L -> Verdict.APPLY.also { nextTermSeq = 1 }
                else -> voided().also { nextTermSeq = VOIDED }
            }
        }

        return when (val next = nextTermSeq) {
            UNSEQUENCED -> Verdict.APPLY

            // The winning claim precedes the boundary, so a claim read after it has lost, and says nothing about the term.
            UNKNOWN_TERM_SEQ -> when (termSeq) {
                null -> Verdict.APPLY.also { nextTermSeq = UNSEQUENCED }
                0L -> discarded()
                else -> Verdict.APPLY.also { nextTermSeq = termSeq + 1 }
            }

            // A record with no position in a sequenced term can only be a losing claim from a node predating positions.
            else -> when {
                termSeq == null || termSeq < next -> discarded()
                termSeq == next -> Verdict.APPLY.also { nextTermSeq = next + 1 }
                else -> voided().also { nextTermSeq = VOIDED }
            }
        }
    }

    /** Volatile: the tail is the only writer, but tests read it from another thread. */
    @Volatile
    internal var latestReplicaMsgId: MessageId =
        partitionState.tableCatalog.snap().boundaryReplicaMsgId ?: -1
        private set

    // The role state machine — see allium/log-processor-lifecycle.allium.
    private sealed interface State : AutoCloseable {
        suspend fun handleReplicaMessage(record: Log.Record<ReplicaMessage>)
    }

    private class Following(val proc: FollowerLogProcessor) : State {
        /** Set while a claim of ours is in flight, cleared when we read it back — see [adjudicateClaim]. */
        var claimMsgId: MessageId? = null

        override fun close() = proc.close()

        override suspend fun handleReplicaMessage(record: Log.Record<ReplicaMessage>) {
            proc.handleRecord(record)
        }
    }

    private class Leading(
        val proc: LeaderLogProcessor,
        private val scope: CoroutineScope,
        private val replicaMsgs: SendChannel<ReplicaApply>,
        val leaderTerm: Long,
    ) : State {
        val job get() = scope.coroutineContext.job

        override fun close() = proc.close()

        override suspend fun handleReplicaMessage(record: Log.Record<ReplicaMessage>) {
            scope.async { replicaMsgs.applyAndAwait(record) }.await()
        }
    }

    // A term's scope is the database's, with a job of its own so that stopping the term leaves the
    // partition's tail running. Derived from `scope` rather than built from the job alone: a bare
    // `CoroutineScope(job)` carries no dispatcher, so every apply would land on Dispatchers.Default —
    // which under a simulation's virtual clock is a deadlock, the scheduler having nothing left to advance.
    private fun termScope(job: Job) = scope + job

    private suspend fun tailReplica() {
        try {
            state = openFollower()

            try {
                replicaLog.withTail(latestReplicaMsgId) { tail ->
                    // Claimed before reading anything, so a database nobody has led is writable without waiting out an election.
                    if (highestTermSeen == 0L) claimLeadership()

                    val records = ReplicaLogCursor(tail, electionDriver::electionTimeout)

                    while (true) {
                        val peeked = records.peek()

                        currentCoroutineContext().ensureActive()
                        state.let { if (it is Leading && it.job.isCompleted) reopenFollower(it) }

                        val role = state
                        if (role is Leading && peeked != null && peeked.message.termId > role.leaderTerm) {
                            LOG.info("[$dbName] superseded by term ${peeked.message.termId} — resigning")
                            role.job.cancelAndJoin()
                            reopenFollower(role)
                            continue
                        }

                        if (peeked == null) claimLeadership() else handleRecord(records.take())
                    }
                }
            } finally {
                withContext(NonCancellable) { (state as? Leading)?.job?.cancelAndJoin() }
                state.close()
            }
        } catch (e: Throwable) {
            if (!e.isShutdownSignal) watchers.notifyError(e)
            throw e
        }
    }

    private fun reopenFollower(ended: Leading) {
        LOG.info("[$dbName] role ended — re-opening follower")

        // Read after the term's job has completed, which is the edge that publishes it: a term applies until then, and one of those applies may be the adopt that closes this block.
        // See [BlockCutter.pendingBlock] for what dropping the handover costs.
        val pendingBlock = ended.proc.pendingBlock

        ended.close()
        state = openFollower(pendingBlock)
    }

    private suspend fun claimLeadership() {
        if (readOnly) return
        val following = state as? Following ?: return
        if (following.claimMsgId != null) return

        val termId = highestTermSeen + 1

        try {
            following.claimMsgId = logsDriver.appendToReplica(NoOp(termId = termId, termSeq = 0)).msgId
        } catch (e: Throwable) {
            if (e.isShutdownSignal) throw e

            // Not reported: a replica log refusing writes would otherwise fail every follower at once, none of which was leading.
            LOG.warn(e, "[$dbName] could not append a leadership claim — still following")
            return
        }

        LOG.debug("[$dbName] claiming leadership at term $termId")
    }

    private suspend fun handleRecord(polled: Log.Record<ReplicaMessage>) {
        val record = bufferPool.resolveOversized(polled)
        val msgTerm = record.message.termId

        // Read before the fold, because a claim confers only where it is above every term that precedes it.
        val seenBefore = highestTermSeen

        when (admit(record)) {
            Verdict.FENCED, Verdict.DISCARDED -> Unit

            Verdict.VOIDED -> {
                // Fencing leaves a leader nothing further to read back at or below this term.
                val role = state
                if (role is Leading) {
                    LOG.info("[$dbName] term $msgTerm voided — resigning")
                    role.job.cancelAndJoin()
                    reopenFollower(role)
                }

                // Rather than waiting for an empty read: a voided term confirms nothing further, so there is no incumbent to wait out.
                claimLeadership()
            }

            // A term ending cancels the handle mid-record, so the record is re-offered to the follower that replaces it.
            Verdict.APPLY ->
                while (true) {
                    currentCoroutineContext().ensureActive()

                    val role = state

                    try {
                        role.handleReplicaMessage(record)
                        break
                    } catch (e: CancellationException) {
                        if (role !is Leading) throw e

                        // The cancel came from that term ending, so join before replacing it, or `openFollower` would race the teardown it is seeded from.
                        role.job.join()
                        reopenFollower(role)
                    } catch (e: Throwable) {
                        LOG.error(
                            e,
                            "[$dbName] failed to process replica record ${record.msgId} (${record.message::class.simpleName})"
                        )
                        throw e
                    }
                }
        }

        // Below the apply: a term ending mid-record leaves the position short, which is what re-offers the record.
        // A record the tail fenced or the role held advances it all the same.
        latestReplicaMsgId = record.msgId

        adjudicateClaim(record, conferring = msgTerm > seenBefore)
    }

    private suspend fun adjudicateClaim(record: Log.Record<ReplicaMessage>, conferring: Boolean) {
        val following = state as? Following ?: return
        if (record.msgId != following.claimMsgId) return

        // Cleared whichever way it went, or a node that lost would never claim again.
        following.claimMsgId = null

        if (conferring) cutOverToLeader(following, record.message.termId)
        else LOG.debug("[$dbName] claim at ${record.msgId} conferred nothing — still following")
    }

    private fun openFollower(pendingBlock: PendingBlock? = null): Following {
        LOG.info {
            buildString {
                append("[$dbName] starting follower: ")
                append("pending block: ${pendingBlock != null}, ")
                append("src: ${watchers.latestSourceMsgId}, ")
                append("replica: $latestReplicaMsgId")
            }
        }

        val proc = FollowerLogProcessor(
            allocator, partitionStorage.bufferPool, partitionState, dbName, compactor, watchers,
            dbCatalog, pendingBlock,
            hasExternalSource = hasExternalSource,
            meterRegistry = base.meterRegistry,
        )

        return Following(proc)
    }

    private lateinit var state: State

    /** Volatile: written by the live term's coroutine, but the `xtdb.log.leader` gauge reads it from the metrics thread. */
    @Volatile
    private var liveLeader: LeaderLogProcessor? = null

    val isLeader get() = liveLeader != null

    // Held here rather than on the term's cutter, because a Micrometer gauge keeps the state object it was
    // registered with: a per-term one would be dropped and the gauge would go on reporting the first
    // term's last upload, which is the one thing it exists to contradict (#5867).
    private val lastBlockUploadEpochSeconds = AtomicLong(0)

    init {
        base.meterRegistry?.let { reg ->
            Gauge.builder("xtdb.log.leader", this) { if (it.isLeader) 1.0 else 0.0 }
                .description("1 if this node is the log leader, 0 if follower")
                .tag("db", dbName)
                .register(reg)

            // A timer records uploads that happened; this records the absence of one. An external source
            // confirms its upstream position only as far as the last durable block, so a database whose
            // blocks have quietly stopped landing pins the upstream's log while ingestion, queries and
            // healthz all stay green — time-since-last-block is what makes that visible (#5867).
            Gauge.builder("xtdb.block.last_upload_time", lastBlockUploadEpochSeconds) { it.get().toDouble() }
                .description("epoch seconds at which this database's most recent block landed in object storage")
                .baseUnit("seconds")
                .tag("db", dbName)
                .register(reg)
        }

        scope.launch(CoroutineName("$dbName-replica-tail")) { tailReplica() }
    }

    /** Runs inline on the reader, so a rival's claim cannot land between reading our own back and leading. */
    private suspend fun cutOverToLeader(following: Following, termId: Long) {
        LOG.info("[$dbName] claim at term $termId conferred leadership")

        var pendingBlock: PendingBlock? = null

        // Reaching the catch below *is* "the follower was stopped", so every exit re-opens one — no flag guards it.
        try {
            following.close()
            pendingBlock = following.proc.pendingBlock

            val proc = openLeader(termId, pendingBlock)
            val resumeAfterMsgId = watchers.latestSourceMsgId

            // Unbuffered: the reader waits on each record's own handle, so a buffer would only let it read ahead of a term about to end.
            val replicaMsgs = Channel<ReplicaApply>()

            val termJob = scope.launch(CoroutineName("$dbName-term")) {
                liveLeader = proc
                try {
                    proc.runTerm(replicaMsgs, resumeAfterMsgId)
                } catch (t: Throwable) {
                    if (!t.isShutdownSignal) {
                        LOG.error(t) { "[$dbName] leader term failed" }
                        watchers.notifyError(t)
                    }
                } finally {
                    liveLeader = null
                }
            }

            state = Leading(proc, termScope(termJob), replicaMsgs, termId)

            LOG.info("[$dbName] leader startup complete, resuming after $resumeAfterMsgId")
        } catch (e: Throwable) {
            state = openFollower(pendingBlock)
            if (e.isShutdownSignal) throw e

            // Reported, not rethrown: unwinding the reader would leave the follower just re-opened reading nothing.
            LOG.error(e) { "[$dbName] promotion failed — still following" }
        }
    }

    private suspend fun openLeader(termId: Long, pendingBlock: PendingBlock?): LeaderLogProcessor {
        val replicaAppender = ReplicaLogAppender(logsDriver, termId, electionDriver)

        val blockCutter =
            BlockCutter(
                partitionStorage, partitionState, dbName, termId, replicaAppender,
                compactor, dbCatalog, base.meterRegistry, lastBlockUploadEpochSeconds, scope,
                ioDispatcher
            )

        // Closed on the way out because it has not been returned yet, so nothing else can reach it to close it.
        // Its resolver holds a child allocator that would otherwise refuse the database's own close for the rest of the node's life.
        return LeaderLogProcessor(
            allocator, base, partitionStorage, crashLogger, partitionState, dbName, logsDriver,
            blockCutter, watchers,
            replicaAppender,
            externalSource,
            skipTxs, dbCatalog,
            leaderTerm = termId,
            flushTimeout = flushTimeout,
            ioDispatcher = ioDispatcher,
        ).closeOnCatch { proc ->
            pendingBlock?.let { pending ->
                LOG.debug("[${dbName}] transition: producing pending block b${pending.blockIdx} with ${pending.bufferedRecords.size} held records")

                // Closed only once the term reads this upload back, so a failure in between hands the block to a re-opened follower that closes it on the same message.
                blockCutter.upload(pending)
            }
            proc
        }
    }

    /**
     * Run one cycle of every garbage collector owned by the leader (block + trie) and wait for
     * both. No-op unless leading — GC only runs on the leader. Bypasses the collectors'
     * `enabled` flag (which gates the auto-signal from the block-boundary path, not direct calls).
     */
    suspend fun awaitNoGarbage() {
        liveLeader?.gc?.awaitNoGarbage()
    }
}

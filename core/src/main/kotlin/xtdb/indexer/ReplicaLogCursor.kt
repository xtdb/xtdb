package xtdb.indexer

import xtdb.api.log.Log
import xtdb.api.log.ReplicaMessage
import kotlin.time.Duration

internal class ReplicaLogCursor(
    private val tail: Log.Tail<ReplicaMessage>,
    private val pollTimeout: () -> Duration,
) {
    private val polled = ArrayDeque<Log.Record<ReplicaMessage>>()

    /** The next record, or null where [tail] has reached the log's tip and nothing arrived within the timeout — see [Log.Tail.poll]. */
    suspend fun next(): Log.Record<ReplicaMessage>? = peek()?.also { take() }

    suspend fun peek(): Log.Record<ReplicaMessage>? {
        if (polled.isEmpty()) polled += tail.poll(pollTimeout())
        return polled.firstOrNull()
    }

    fun take(): Log.Record<ReplicaMessage> = polled.removeFirst()
}

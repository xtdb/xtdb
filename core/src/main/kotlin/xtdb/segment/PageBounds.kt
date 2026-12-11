package xtdb.segment

import xtdb.trie.RecencyMicros
import xtdb.util.TemporalBounds

/**
 * What page classification and selection read of a page besides its content: the temporal extent of its rows, and its recency.
 * The temporal bounds are in microseconds.
 */
interface PageBounds {
    val minValidFrom: Long
    val maxValidTo: Long
    val minSystemFrom: Long
    val maxSystemFrom: Long
    val recency: RecencyMicros
}

internal fun PageBounds.intersects(bounds: TemporalBounds) =
    bounds.intersects(minValidFrom, maxValidTo, minSystemFrom, Long.MAX_VALUE)

internal fun PageBounds.intersectsSystemTime(bounds: TemporalBounds) =
    bounds.systemTime.intersects(minSystemFrom, Long.MAX_VALUE)

/** Erases span all valid time, so only a page spanning all valid time can hold one. */
internal val PageBounds.mayHoldErase
    get() = minValidFrom <= Long.MIN_VALUE && maxValidTo >= Long.MAX_VALUE

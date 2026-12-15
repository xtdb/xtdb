package xtdb.operator.scan

import xtdb.segment.Segment

/**
 * One step of a merge plan; a plan's tasks MUST be consumed in order.
 */
sealed interface MergeTask {
    /**
     * Merges the rows of [pages] that sit under the IID [path].
     */
    class Merge(val path: ByteArray, val pages: List<Segment.Page>) : MergeTask

    /**
     * Comes once the plan has left the IID range of each page's trie leaf, before any [Merge] beyond it -
     * so after every [Merge] that includes them, though not necessarily straight after the last.
     * The consumer finishes with [pages], then closes them.
     * A page no [Merge] includes is never yielded.
     */
    class Yield(val pages: List<Segment.Page>) : MergeTask
}

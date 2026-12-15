package xtdb.operator.scan

import kotlinx.coroutines.runBlocking
import xtdb.api.error.Fault
import xtdb.operator.scan.MergePlanner.RangeRelation.AFTER
import xtdb.operator.scan.MergePlanner.RangeRelation.BEFORE
import xtdb.operator.scan.MergePlanner.RangeRelation.CONTAINS
import xtdb.operator.scan.MergeTask.Merge
import xtdb.operator.scan.MergeTask.Yield
import xtdb.segment.Segment
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.util.safeMap
import xtdb.util.useAll
import java.util.Arrays
import java.util.Collections
import java.util.IdentityHashMap
import java.util.function.Predicate
import kotlin.math.max

object MergePlanner {
    private const val LAST_BUCKET = (DEFAULT_LEVEL_WIDTH - 1).toByte()

    private class Leaf(val page: Segment.Page, val segIdx: Int, val segOrder: Int) {
        val path get() = page.path
    }

    private enum class RangeRelation {
        /** The range ends at or before the point. */
        BEFORE,
        CONTAINS,
        /** The range starts after the point. */
        AFTER,
    }

    /**
     * [point] reads as zeros past its end.
     */
    private fun ByteArray.rangeRelationTo(point: ByteArray): RangeRelation {
        for (i in indices) {
            val cmp = this[i].compareTo(point.getOrElse(i) { 0 })
            if (cmp < 0) return BEFORE
            if (cmp > 0) return AFTER
        }
        return CONTAINS
    }

    /**
     * Where this range ends - null at the end of the IID space.
     */
    private fun ByteArray.end(): ByteArray? {
        var len = size
        while (len > 0 && this[len - 1] == LAST_BUCKET) len--
        if (len == 0) return null
        return copyOf(len).also { it[len - 1]++ }
    }

    private fun ByteArray.isStrictPrefixOf(other: ByteArray) =
        size < other.size && Arrays.equals(this, 0, size, other, 0, size)

    @JvmStatic
    fun planSync(
        segments: List<Segment>,
        pathPred: Predicate<ByteArray>?,
        classifier: ScanPageClassifier,
    ) = runBlocking { plan(segments, pathPred, classifier) }

    /**
     * The merges of the segments' pages in IID order, with a [Yield] of each merged page once the sweep passes its leaf's range.
     * A merge holds every leaf covering its path, which is the shallowest path at or below all of them with no other leaf strictly beneath it.
     *
     * @param pathPred MUST reject every path beneath one it rejects, and accept a child of every path it accepts.
     *   It drops the leaves and merges at the paths it rejects, so a merge's path may be shallower than if those leaves were there - its pages are the same.
     * @param classifier passed to each segment's [Segment.Metadata.pages]; a page it classes null is dropped as a rejected leaf is.
     *   Each merge then holds only the pages [ScanPageClassifier.selectMerge] keeps, and is dropped if it keeps none.
     *   Each page is [ScanPageClassifier.countPassed] once, as the sweep passes its leaf's range.
     */
    suspend fun plan(
        segments: List<Segment>,
        pathPred: Predicate<ByteArray>?,
        classifier: ScanPageClassifier,
    ): List<MergeTask> =
        segments
            .filter {
                val part = it.part
                if (part == null || pathPred == null) true
                else pathPred.test(part)
            }
            .safeMap { it.openMetadata() }.useAll { segMetas ->
                val leaves = segMetas
                    .flatMapIndexed { segIdx, segMeta ->
                        segMeta.pages(pathPred, classifier).flatten().mapIndexed { segOrder, page -> Leaf(page, segIdx, segOrder) }
                    }
                    .sortedWith { a, b -> Arrays.compare(a.path, b.path) }

                val tasks = mutableListOf<MergeTask>()
                val mergedPages = Collections.newSetFromMap(IdentityHashMap<Segment.Page, Boolean>())
                val covering = mutableListOf<Leaf>()
                var nextIdx = 0
                var point: ByteArray? = ByteArray(0)

                fun retire(passed: List<Leaf>) {
                    passed.forEach { classifier.countPassed(kept = it.page in mergedPages) }

                    passed.groupBy { it.path.toList() }.entries
                        .sortedByDescending { it.key.size }
                        .forEach { (_, atPath) ->
                            atPath.map { it.page }
                                .filter { it in mergedPages }
                                .takeIf { it.isNotEmpty() }
                                ?.let { tasks += Yield(it) }
                        }
                }

                while (true) {
                    val pos = point ?: break
                    val passed = covering.filter { it.path.rangeRelationTo(pos) == BEFORE }
                    covering -= passed.toSet()
                    retire(passed)

                    while (nextIdx < leaves.size) {
                        val leaf = leaves[nextIdx]
                        when (leaf.path.rangeRelationTo(pos)) {
                            BEFORE -> throw Fault(
                                "leaf ${leaf.path.toList()} ends before the sweep's position ${pos.toList()}",
                                "xtdb.segment/leaf-behind-sweep"
                            )
                            CONTAINS -> covering += leaves[nextIdx++]
                            AFTER -> break
                        }
                    }

                    val upcoming = leaves.getOrNull(nextIdx)

                    if (covering.isEmpty()) {
                        point = upcoming?.path ?: break
                        continue
                    }

                    var path = pos.copyOf(max(covering.maxOf { it.path.size }, pos.indexOfLast { it != 0.toByte() } + 1))
                    while (upcoming != null && path.isStrictPrefixOf(upcoming.path)) path += 0

                    if (pathPred == null || pathPred.test(path)) {
                        val candidates = covering.sortedWith(compareBy({ it.segIdx }, { it.segOrder })).map { it.page }
                        val kept = classifier.selectMerge(candidates)
                        if (kept.isNotEmpty()) {
                            val pages = kept.map { candidates[it] }
                            tasks += Merge(path, pages)
                            mergedPages += pages
                        }
                    }

                    point = path.end()
                }

                retire(covering)
                tasks
            }
}

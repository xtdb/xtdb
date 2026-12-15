package xtdb.operator.scan

import xtdb.api.error.Fault
import xtdb.operator.scan.MergeTask.Merge
import xtdb.operator.scan.MergeTask.Yield
import xtdb.segment.Segment
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import java.util.Arrays
import java.util.PriorityQueue
import java.util.function.Predicate

object MergePlanner {

    private class Leaf(val path: ByteArray, val page: Segment.Page, val segIdx: Int, val segOrder: Int) {
        var kept = false
    }

    private fun ByteArray.isPrefixOf(other: ByteArray) =
        size <= other.size && Arrays.equals(this, 0, size, other, 0, size)

    private fun ByteArray.isStrictPrefixOf(other: ByteArray) = size < other.size && isPrefixOf(other)

    /**
     * The merges of the segments' pages in IID order, with a [Yield] of each merged page once the plan leaves its leaf, planned as the caller pulls them.
     * The plan walks the IID trie depth first.
     * It opens a segment's metadata only when the walk reaches the segment's part - the root, if it has none - and closes it once it has the pages.
     * A merge is at each path with leaves covering it and no unopened part or deeper leaf beneath it, and holds every leaf covering that path.
     *
     * A leaf above its segment's part is taken to sit at the part, as every one of its rows does.
     *
     * @param pathPred MUST reject every path beneath one it rejects.
     *   The walk enters no path it rejects, and opens no segment whose part it rejects,
     *   so a merge's path may be shallower than if the rejected leaves were there - its pages are the same.
     * @param classifier passed to each segment's [Segment.Metadata.pages]; a page it classes null is dropped as a rejected leaf is.
     *   Each merge then holds only the pages [ScanPageClassifier.selectMerge] keeps, and is dropped if it keeps none.
     *   Each page is [ScanPageClassifier.countPassed] once, as the walk leaves its leaf.
     * @return an iterator that opens segment metadata on the thread that pulls it, blocking it while it does;
     *   it throws a [Fault] where a segment hands out a leaf outside its part (`xtdb.segment/leaf-outside-part`), or one the walk can't reach (`xtdb.segment/leaf-not-reached`).
     */
    @JvmStatic
    fun plan(
        segments: List<Segment>,
        pathPred: Predicate<ByteArray>?,
        classifier: ScanPageClassifier,
    ): Iterator<MergeTask> = iterator {
        fun accepts(path: ByteArray) = pathPred == null || pathPred.test(path)

        val partOf = segments.map { it.part ?: ByteArray(0) }

        val unopened = PriorityQueue(compareBy<Int, ByteArray>(Arrays::compare) { partOf[it] }.thenBy { it })
            .apply { segments.indices.filterTo(this) { accepts(partOf[it]) } }

        val ungrafted = PriorityQueue(
            compareBy<Leaf, ByteArray>(Arrays::compare) { it.path }.thenBy { it.segIdx }.thenBy { it.segOrder }
        )

        val covering = ArrayList<Leaf>()

        fun open(segIdx: Int) {
            val part = partOf[segIdx]
            val pages = segments[segIdx].openMetadataSync().use { it.pages(pathPred, classifier) }.flatten()

            pages.forEachIndexed { segOrder, page ->
                val path = when {
                    part.isPrefixOf(page.path) -> page.path
                    page.path.isStrictPrefixOf(part) -> part
                    else -> throw Fault(
                        "leaf ${page.path.toList()} is outside its segment's part ${part.toList()}",
                        "xtdb.segment/leaf-outside-part"
                    )
                }
                ungrafted += Leaf(path, page, segIdx, segOrder)
            }
        }

        suspend fun SequenceScope<MergeTask>.visit(path: ByteArray) {
            while (unopened.isNotEmpty() && partOf[unopened.peek()].contentEquals(path)) open(unopened.poll())

            val here = mutableListOf<Leaf>()
            while (ungrafted.isNotEmpty() && ungrafted.peek().path.contentEquals(path)) here += ungrafted.poll()
            covering += here

            val beneath = ungrafted.peek()?.let { path.isStrictPrefixOf(it.path) } == true ||
                    unopened.peek()?.let { path.isStrictPrefixOf(partOf[it]) } == true

            if (beneath) {
                for (bucket in 0 until DEFAULT_LEVEL_WIDTH) {
                    val child = path + bucket.toByte()
                    if (accepts(child)) visit(child)
                }
            } else if (covering.isNotEmpty()) {
                val candidates = covering.sortedWith(compareBy({ it.segIdx }, { it.segOrder }))
                val kept = classifier.selectMerge(candidates.map { it.page })
                if (kept.isNotEmpty()) {
                    kept.forEach { candidates[it].kept = true }
                    yield(Merge(path, kept.map { candidates[it].page }))
                }
            }

            covering.subList(covering.size - here.size, covering.size).clear()
            here.forEach { classifier.countPassed(it.kept) }
            here.filter { it.kept }.takeIf { it.isNotEmpty() }?.let { leaves -> yield(Yield(leaves.map { it.page })) }
        }

        val root = ByteArray(0)
        if (accepts(root)) visit(root)

        ungrafted.peek()?.let { leaf ->
            throw Fault("leaf ${leaf.path.toList()} lies on no path the walk reached", "xtdb.segment/leaf-not-reached")
        }
    }
}

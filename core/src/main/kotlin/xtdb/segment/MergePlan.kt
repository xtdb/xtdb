package xtdb.segment

import kotlinx.coroutines.runBlocking
import xtdb.util.closeAll
import xtdb.util.safeMap
import java.util.function.Predicate

/**
 * The segments' opened metadata, for a [MergeWalk] to walk.
 * Owns the metadata, so has to be closed once its walks are done, whether or not they reached the end.
 *
 * @param M what the walk reads of each page's metadata.
 */
class MergePlan<M : Segment.PageMeta<*>> private constructor(
    private val segMetas: List<Segment.Metadata<*, M>>,
    private val pathPred: Predicate<ByteArray>?,
    private val selection: TaskSelection<M>,
) : AutoCloseable {

    /**
     * @param openState what a page becomes at the first task that reads it - closed, with the page, when the walk leaves the page's leaf.
     */
    fun <S : AutoCloseable> walk(openState: suspend (Segment.Page<*>) -> S) =
        MergeWalk(segMetas, pathPred, selection, openState)

    override fun close() = segMetas.closeAll()

    companion object {
        private fun <G : Segment<*>> List<G>.onPath(pathPred: Predicate<ByteArray>?) =
            filter {
                val part = it.part
                if (part == null || pathPred == null) true
                else pathPred.test(part)
            }

        /**
         * A plan whose tasks read every one of their pages, as a compaction does.
         *
         * @param pathPred the IID paths a walk visits; null visits every path.
         */
        suspend fun open(segments: List<Segment<*>>, pathPred: Predicate<ByteArray>?): MergePlan<Segment.PageMeta<*>> =
            MergePlan(segments.onPath(pathPred).safeMap { it.openMetadata() }, pathPred, TaskSelection.ALL)

        @JvmStatic
        fun openScanSync(segments: List<Segment.Scannable<*>>, pathPred: Predicate<ByteArray>?, pageSelection: PageSelection) =
            runBlocking { openScan(segments, pathPred, pageSelection) }

        /**
         * A plan whose tasks read the pages [pageSelection] selects of theirs.
         *
         * @param pathPred the IID paths a walk visits; null visits every path.
         */
        suspend fun openScan(
            segments: List<Segment.Scannable<*>>, pathPred: Predicate<ByteArray>?, pageSelection: PageSelection,
        ): MergePlan<Segment.ScanPage<*>> =
            MergePlan(
                segments.onPath(pathPred).safeMap { it.openScanMetadata(pathPred, pageSelection) },
                pathPred, TaskSelection.scan(pageSelection),
            )
    }
}

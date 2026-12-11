package xtdb.segment

import kotlinx.coroutines.runBlocking
import xtdb.util.closeAll
import xtdb.util.safeMap
import java.util.function.Predicate

/**
 * The segments' opened metadata, for a [MergeWalk] to walk.
 * Owns the metadata, so has to be closed once its walks are done, whether or not they reached the end.
 */
class MergePlan private constructor(
    private val segMetas: List<Segment.Metadata<*>>,
    private val pathPred: Predicate<ByteArray>?,
    private val pageSelection: PageSelection?,
) : AutoCloseable {

    /**
     * @param openState what a page becomes at the first task that reads it - closed, with the page, when the walk leaves the page's leaf.
     */
    fun <S : AutoCloseable> walk(openState: suspend (Segment.Page<*>) -> S) =
        MergeWalk(segMetas, pathPred, pageSelection, openState)

    override fun close() = segMetas.closeAll()

    companion object {
        @JvmStatic
        fun openSync(segments: List<Segment<*>>, pathPred: Predicate<ByteArray>?, pageSelection: PageSelection?) =
            runBlocking { open(segments, pathPred, pageSelection) }

        /**
         * @param pathPred the IID paths a walk visits; null visits every path.
         * @param pageSelection which of each task's pages it reads; null reads them all.
         */
        suspend fun open(
            segments: List<Segment<*>>, pathPred: Predicate<ByteArray>?, pageSelection: PageSelection? = null,
        ): MergePlan =
            MergePlan(
                segments
                    .filter {
                        val part = it.part
                        if (part == null || pathPred == null) true
                        else pathPred.test(part)
                    }
                    .safeMap { it.openMetadata() },
                pathPred, pageSelection,
            )
    }
}

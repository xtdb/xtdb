package xtdb.segment

import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.RelationReader
import xtdb.log.proto.TemporalMetadata
import xtdb.segment.PageSelection.PageClass
import xtdb.trie.RecencyMicros
import java.util.function.Predicate

interface Segment<L> : AutoCloseable {
    val part: ByteArray?

    val schema: Schema

    /**
     * Whether events sharing a `_system_from` have been resolved against each other in this segment's pages.
     * L0 files and the live index hold them raw, in live-index order; see #4303 for what resolution does to them.
     */
    val sameSystemTimeResolved: Boolean

    fun openMetadataSync(): Metadata<L> = runBlocking { openMetadata() }

    suspend fun openMetadata(): Metadata<L>

    interface Metadata<L> : AutoCloseable {
        /**
         * This segment's pages, one run per recency cell - a single run where the segment has none - each run in IID path order.
         * A run holds the pages whose path, and each of their ancestors' paths, [pathPred] accepts, and that [classifier] classes non-null; no run is empty.
         *
         * Each call makes new pages.
         *
         * @param classifier called at most once, with the pages under [pathPred]; null to take every page as [PageClass.EMIT], as compaction does.
         *   A segment MAY take every page as [PageClass.EMIT] without calling it, as one with no content metadata to give it does.
         */
        fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?): List<List<Page<L>>>
    }

    interface Page<L> : PageBounds, AutoCloseable {
        /**
         * The IID path of the trie leaf this page holds - every row's IID starts with it.
         */
        val path: ByteArray

        val sameSystemTimeResolved: Boolean

        val classification: PageClass

        /**
         * A segment may load several of its pages into one relation,
         * so a page mustn't load while another sharing it is still open - closing each page as [close] says ensures that.
         */
        suspend fun loadDataPage(al: BufferAllocator): RelationReader

        /**
         * Called at this page's [MergeTask.Yield], after every [MergeTask.Merge] that includes it;
         * the relation [loadDataPage] returned mustn't be used afterwards.
         */
        override fun close()

        companion object {
            /**
             * A page that doesn't own what it loads, so [close] does nothing.
             */
            fun <L> page(
                path: ByteArray, sameSystemTimeResolved: Boolean,
                temporalMetadata: TemporalMetadata, recency: RecencyMicros, classification: PageClass,
                load: suspend (BufferAllocator) -> RelationReader
            ) =
                object : Page<L> {
                    override val path = path
                    override val sameSystemTimeResolved = sameSystemTimeResolved
                    override val temporalMetadata = temporalMetadata
                    override val recency = recency
                    override val classification = classification
                    override suspend fun loadDataPage(al: BufferAllocator) = load(al)
                    override fun close() = Unit
                }
        }
    }
}

package xtdb.segment

import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.RelationReader
import xtdb.log.proto.TemporalMetadata
import xtdb.segment.PageSelection.PageClass
import xtdb.trie.RecencyMicros
import java.util.function.Predicate

interface Segment : AutoCloseable {
    val part: ByteArray?

    val schema: Schema

    /**
     * Whether events sharing a `_system_from` have been resolved against each other in this segment's pages.
     * L0 files and the live index hold them raw, in live-index order; see #4303 for what resolution does to them.
     */
    val sameSystemTimeResolved: Boolean

    fun openMetadataSync(): Metadata = runBlocking { openMetadata() }

    suspend fun openMetadata(): Metadata

    /**
     * Opens this segment's data to read its pages straight from storage, outside the memory cache, until the caller closes it.
     */
    suspend fun openDataFile(al: BufferAllocator): OpenDataFile

    interface OpenDataFile : AutoCloseable {
        /**
         * @param page one of this segment's pages.
         *   The pages of one run load into one relation, so a page's relation mustn't be used once another page of its run has loaded.
         */
        fun loadPage(page: Page): RelationReader
    }

    interface Metadata : AutoCloseable {
        /**
         * This segment's pages, one run per recency cell - a single run where the segment has none - each run in IID path order.
         * A run holds the pages whose path, and each of their ancestors' paths, [pathPred] accepts, and that [classifier] classes non-null; no run is empty.
         *
         * Each call makes new pages.
         *
         * @param classifier called at most once, with the pages under [pathPred]; null to take every page as [PageClass.EMIT], as compaction does.
         *   A segment MAY take every page as [PageClass.EMIT] without calling it, as one with no content metadata to give it does.
         */
        fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?): List<List<Page>>
    }

    interface Page : PageBounds, AutoCloseable {
        /**
         * The IID path of the trie leaf this page holds - every row's IID starts with it.
         */
        val path: ByteArray

        val sameSystemTimeResolved: Boolean

        val classification: PageClass

        /**
         * A segment may load the pages of one run into one relation, so a page's relation mustn't be used once another page of its run has loaded.
         * Closing each page as [close] says ensures that, as does finishing with each page before the next of its run loads.
         */
        suspend fun loadDataPage(al: BufferAllocator): RelationReader

        /**
         * Scan calls it at this page's [xtdb.operator.scan.MergeTask.Yield], after every [xtdb.operator.scan.MergeTask.Merge] that includes it.
         * The relation [loadDataPage] returned mustn't be used afterwards.
         */
        override fun close()

        companion object {
            /**
             * A page that doesn't own what it loads, so [close] does nothing.
             */
            fun page(
                path: ByteArray, sameSystemTimeResolved: Boolean,
                temporalMetadata: TemporalMetadata, recency: RecencyMicros, classification: PageClass,
                load: suspend (BufferAllocator) -> RelationReader
            ) =
                object : Page {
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

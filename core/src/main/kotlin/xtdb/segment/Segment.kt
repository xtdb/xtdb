package xtdb.segment

import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.RelationReader
import xtdb.log.proto.TemporalMetadata
import xtdb.segment.Segment.Page.Companion.page
import xtdb.trie.HashTrie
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

    fun openMetadataSync(pathPred: Predicate<ByteArray>?): Metadata<L> = runBlocking { openMetadata(pathPred) }

    /**
     * @param pathPred where given, the metadata is asked only about leaves whose path, and each of their ancestors' paths, it admits;
     *   where null, it may be asked about any leaf.
     */
    suspend fun openMetadata(pathPred: Predicate<ByteArray>?): Metadata<L>

    interface Metadata<L> : AutoCloseable {
        val trie: HashTrie<L>

        fun page(leaf: L): PageMeta<L>
        fun testPage(leaf: L): Boolean
    }

    interface Page<L> : AutoCloseable {
        /**
         * The IID path of the trie leaf this page holds - every row's IID starts with it.
         */
        val path: ByteArray

        val sameSystemTimeResolved: Boolean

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
            fun <L> page(path: ByteArray, sameSystemTimeResolved: Boolean, load: suspend (BufferAllocator) -> RelationReader) =
                object : Page<L> {
                    override val path = path
                    override val sameSystemTimeResolved = sameSystemTimeResolved
                    override suspend fun loadDataPage(al: BufferAllocator) = load(al)
                    override fun close() = Unit
                }
        }
    }

    interface PageMeta<L> {
        /**
         * The same page for the same leaf, for the lifetime of the segment —
         * the merge planner closes a page after the last task that includes it.
         */
        val page: Page<L>
        val temporalMetadata: TemporalMetadata
        val recency: RecencyMicros

        fun testMetadata(): Boolean

        companion object {
            fun <L> pageMeta(page: Page<L>, meta: Metadata<L>, leaf: L, temporalMetadata: TemporalMetadata, recency: RecencyMicros) =
                object : PageMeta<L> {
                    override val page get() = page
                    override val temporalMetadata get() = temporalMetadata
                    override val recency get() = recency

                    private var testMetadata: Boolean? = null

                    override fun testMetadata() =
                        testMetadata ?: meta.testPage(leaf).also { testMetadata = it }
                }
        }
    }
}
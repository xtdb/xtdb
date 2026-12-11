package xtdb.segment

import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.RelationReader
import xtdb.trie.HashTrie
import java.util.function.Predicate

interface Segment<L> : AutoCloseable {
    val part: ByteArray?

    val schema: Schema

    /**
     * Whether events sharing a `_system_from` have been resolved against each other in this segment's pages.
     * L0 files and the live index hold them raw, in live-index order; see #4303 for what resolution does to them.
     */
    val sameSystemTimeResolved: Boolean

    fun openMetadataSync(): Metadata<L, PageMeta<L>> = runBlocking { openMetadata() }

    suspend fun openMetadata(): Metadata<L, PageMeta<L>>

    /**
     * A segment a query can scan: its metadata can classify each page against the query.
     */
    interface Scannable<L> : Segment<L> {
        fun openScanMetadataSync(pathPred: Predicate<ByteArray>?, pageSelection: PageSelection): Metadata<L, ScanPage<L>> =
            runBlocking { openScanMetadata(pathPred, pageSelection) }

        /**
         * As [openMetadata], with each page classified against [pageSelection]'s query.
         *
         * @param pathPred the IID paths the caller walks; null for all of them. [Metadata.page] need answer only for leaves on those paths.
         */
        suspend fun openScanMetadata(pathPred: Predicate<ByteArray>?, pageSelection: PageSelection): Metadata<L, ScanPage<L>>
    }

    /**
     * @param P what the caller reads of each leaf's page.
     */
    interface Metadata<L, out P> : AutoCloseable {
        val trie: HashTrie<L>

        fun page(leaf: L): P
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
         * Called once a [MergeWalk] leaves the path of this page's leaf, and only if a task loaded the page;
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
         * a [MergeWalk] closes a page when it leaves the path of the page's leaf.
         */
        val page: Page<L>

        companion object {
            fun <L> pageMeta(page: Page<L>) = object : PageMeta<L> {
                override val page = page
            }
        }
    }

    /**
     * A page of metadata opened by [Scannable.openScanMetadata], classified against its query.
     */
    interface ScanPage<L> : PageMeta<L>, PageBounds {
        val pageClass: PageClass

        companion object {
            /**
             * A page with no metadata of its own: unbounded in time and recency, with no content predicate.
             */
            fun <L> unboundedScanPage(page: Page<L>, pageSelection: PageSelection) = object : ScanPage<L> {
                override val page = page
                override val minValidFrom = Long.MIN_VALUE
                override val maxValidTo = Long.MAX_VALUE
                override val minSystemFrom = Long.MIN_VALUE
                override val maxSystemFrom = Long.MAX_VALUE
                override val recency = Long.MAX_VALUE
                override val pageClass = pageSelection.classify(this) { true }
            }
        }
    }
}

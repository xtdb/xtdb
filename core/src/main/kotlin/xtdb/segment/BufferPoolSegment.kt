package xtdb.segment

import com.carrotsearch.hppc.IntObjectHashMap
import com.carrotsearch.hppc.IntObjectMap
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.arrow.VectorIndirection.Mask
import xtdb.metadata.MetadataPredicate
import xtdb.metadata.PageMetadata
import xtdb.segment.Segment.PageMeta
import xtdb.segment.Segment.PageMeta.Companion.pageMeta
import xtdb.storage.BufferPool
import xtdb.table.TableSlug
import xtdb.trie.ArrowHashTrie
import xtdb.trie.HashTrie
import xtdb.trie.Trie
import xtdb.trie.RecencyMicros
import xtdb.trie.TrieKey
import xtdb.time.LocalDateTimeUtil.asMicros
import xtdb.util.closeAll
import xtdb.util.closeOnCatch
import java.util.function.Predicate

class BufferPoolSegment private constructor(
    private val al: BufferAllocator, private val bp: BufferPool, private val mm: PageMetadata.Factory,
    val slug: TableSlug, val trieKey: TrieKey, val metadataPredicate: MetadataPredicate?,
    private val footer: ArrowFooter,
) : Segment<ArrowHashTrie.Leaf> {
    val dataFilePath = slug.dataFilePath(trieKey)
    private val parsedTrieKey = Trie.parseKey(trieKey)
    private val recency: RecencyMicros = parsedTrieKey.recency?.atStartOfDay()?.asMicros ?: Long.MAX_VALUE

    override val part: ByteArray?
        get() = parsedTrieKey.part?.toArray()

    override val sameSystemTimeResolved = parsedTrieKey.level != 0L

    override val schema: Schema = footer.schema

    private inner class PooledRelation : AutoCloseable {
        private val rel = Relation(al, schema)

        private var loadedPage: DataPage? = null

        suspend fun load(page: DataPage): RelationReader {
            if (loadedPage === page) return rel

            rel.closeOnCatch { rel ->
                bp.getRecordBatch(dataFilePath, page.dataPageIndex).use { rb -> rel.load(rb) }
            }
            loadedPage = page
            return rel
        }

        fun release(page: DataPage) {
            if (loadedPage !== page) return
            rel.close()
            loadedPage = null
        }

        override fun close() = rel.close()
    }

    // keyed by recency cell: a cell puts at most one page into a merge task, so its pages can share one relation
    private val relPool: IntObjectMap<PooledRelation> = IntObjectHashMap()

    private inner class DataPage(
        override val path: ByteArray, val dataPageIndex: Int, private val recencyCell: Int
    ) : Segment.Page<ArrowHashTrie.Leaf> {
        override val sameSystemTimeResolved get() = this@BufferPoolSegment.sameSystemTimeResolved

        override suspend fun loadDataPage(al: BufferAllocator): RelationReader =
            (relPool.get(recencyCell) ?: PooledRelation().also { relPool.put(recencyCell, it) }).load(this)

        override fun close() {
            relPool.get(recencyCell)?.release(this)
        }
    }

    private val dataPages = arrayOfNulls<DataPage>(footer.recordBatches.size)

    private fun dataPage(leaf: ArrowHashTrie.Leaf): DataPage =
        dataPages[leaf.dataPageIndex]
            ?: DataPage(leaf.path, leaf.dataPageIndex, leaf.recencyCell).also { dataPages[leaf.dataPageIndex] = it }

    inner class Metadata(
        private val pageMetadata: PageMetadata, pathPred: Predicate<ByteArray>?
    ) : Segment.Metadata<ArrowHashTrie.Leaf> {

        override val trie get() = pageMetadata.trie

        private val selectedPages = metadataPredicate?.let { pred ->
            if (pathPred == null) pred.select(pageMetadata.content)
            else pred.select(pageMetadata.content, pagesUnder(pathPred))
        }

        private fun pagesUnder(pathPred: Predicate<ByteArray>): Mask {
            val words = LongArray((pageMetadata.pageCount + 63) ushr 6)

            fun walk(node: HashTrie.Node<ArrowHashTrie.Leaf>) {
                if (!pathPred.test(node.path)) return

                when (node) {
                    is HashTrie.IidBranch -> node.hashChildren.forEach { it?.let(::walk) }
                    is HashTrie.RecencyBranch -> node.buckets.forEach { walk(it.node) }
                    is HashTrie.Leaf -> {
                        val page = (node as ArrowHashTrie.Leaf).dataPageIndex
                        words[page ushr 6] = words[page ushr 6] or (1L shl (page and 63))
                    }
                }
            }

            trie.rootNode?.let(::walk)
            return Mask.ofWords(words, pageMetadata.pageCount)
        }

        private val pages = arrayOfNulls<PageMeta<ArrowHashTrie.Leaf>>(pageMetadata.pageCount)

        override fun page(leaf: ArrowHashTrie.Leaf): PageMeta<ArrowHashTrie.Leaf> {
            val dataPageIndex = leaf.dataPageIndex

            return pages[dataPageIndex]
                ?: pageMeta(
                    dataPage(leaf), this, leaf,
                    pageMetadata.temporalMetadata(dataPageIndex),
                    minOf(recency, pageMetadata.maxRecency(dataPageIndex) ?: Long.MAX_VALUE)
                ).also { pages[dataPageIndex] = it }
        }

        override fun testPage(leaf: ArrowHashTrie.Leaf) = selectedPages?.isSet(leaf.dataPageIndex) ?: true

        override fun close() = pageMetadata.close()
    }

    override suspend fun openMetadata(pathPred: Predicate<ByteArray>?): Metadata =
        Metadata(mm.openPageMetadata(slug.metaFilePath(trieKey)), pathPred)

    override fun close() {
        relPool.closeAll()
    }

    companion object {
        suspend fun open(
            al: BufferAllocator, bp: BufferPool, mm: PageMetadata.Factory,
            slug: TableSlug, trieKey: TrieKey, metadataPredicate: MetadataPredicate? = null,
        ) = BufferPoolSegment(al, bp, mm, slug, trieKey, metadataPredicate, bp.getFooter(slug.dataFilePath(trieKey)))

        @JvmStatic
        fun openSync(
            al: BufferAllocator, bp: BufferPool, mm: PageMetadata.Factory,
            slug: TableSlug, trieKey: TrieKey, metadataPredicate: MetadataPredicate?,
        ) = runBlocking { open(al, bp, mm, slug, trieKey, metadataPredicate) }
    }
}
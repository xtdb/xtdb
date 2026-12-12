package xtdb.segment

import com.carrotsearch.hppc.IntObjectHashMap
import com.carrotsearch.hppc.IntObjectMap
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.metadata.MetadataPredicate
import xtdb.metadata.PageMetadata
import xtdb.segment.Segment.PageMeta
import xtdb.segment.Segment.PageMeta.Companion.pageMeta
import xtdb.storage.BufferPool
import xtdb.storage.DataFile
import xtdb.table.TableSlug
import xtdb.trie.ArrowHashTrie
import xtdb.trie.Trie
import xtdb.trie.RecencyMicros
import xtdb.trie.TrieKey
import xtdb.time.LocalDateTimeUtil.asMicros
import xtdb.util.closeAll
import xtdb.util.closeOnCatch

class BufferPoolSegment private constructor(
    private val al: BufferAllocator, private val mm: PageMetadata.Factory,
    val slug: TableSlug, val trieKey: TrieKey, val metadataPredicate: MetadataPredicate?,
    private val dataFile: DataFile,
) : Segment<ArrowHashTrie.Leaf> {
    val dataFilePath = slug.dataFilePath(trieKey)
    private val parsedTrieKey = Trie.parseKey(trieKey)
    private val recency: RecencyMicros = parsedTrieKey.recency?.atStartOfDay()?.asMicros ?: Long.MAX_VALUE

    override val part: ByteArray?
        get() = parsedTrieKey.part?.toArray()

    override val sameSystemTimeResolved = parsedTrieKey.level != 0L

    override val schema: Schema = dataFile.footer.schema

    private inner class PooledRelation : AutoCloseable {
        private val rel = Relation(al, schema)

        private var loadedPage: DataPage? = null

        suspend fun load(page: DataPage): RelationReader {
            if (loadedPage === page) return rel

            rel.closeOnCatch { rel ->
                dataFile.getRecordBatch(page.dataPageIndex).use { rb -> rel.load(rb) }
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

    private val dataPages = arrayOfNulls<DataPage>(dataFile.footer.recordBatches.size)

    private fun dataPage(leaf: ArrowHashTrie.Leaf): DataPage =
        dataPages[leaf.dataPageIndex]
            ?: DataPage(leaf.path, leaf.dataPageIndex, leaf.recencyCell).also { dataPages[leaf.dataPageIndex] = it }

    inner class Metadata(private val pageMetadata: PageMetadata) : Segment.Metadata<ArrowHashTrie.Leaf> {

        override val trie get() = pageMetadata.trie

        private val pageIdxPredicate = metadataPredicate?.build(pageMetadata)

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

        override fun testPage(leaf: ArrowHashTrie.Leaf) = pageIdxPredicate?.test(leaf.dataPageIndex) ?: true

        override fun close() = pageMetadata.close()
    }

    override suspend fun openMetadata(): Metadata = Metadata(mm.openPageMetadata(slug.metaFilePath(trieKey)))

    override fun close() {
        relPool.closeAll()
        dataFile.close()
    }

    companion object {
        suspend fun open(
            al: BufferAllocator, bp: BufferPool, mm: PageMetadata.Factory,
            slug: TableSlug, trieKey: TrieKey, metadataPredicate: MetadataPredicate? = null,
        ) = bp.openDataFile(slug.dataFilePath(trieKey)).closeOnCatch { dataFile ->
            BufferPoolSegment(al, mm, slug, trieKey, metadataPredicate, dataFile)
        }

        @JvmStatic
        fun openSync(
            al: BufferAllocator, bp: BufferPool, mm: PageMetadata.Factory,
            slug: TableSlug, trieKey: TrieKey, metadataPredicate: MetadataPredicate?,
        ) = runBlocking { open(al, bp, mm, slug, trieKey, metadataPredicate) }
    }
}
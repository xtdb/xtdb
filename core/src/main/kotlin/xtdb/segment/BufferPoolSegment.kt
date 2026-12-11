package xtdb.segment

import com.carrotsearch.hppc.IntObjectHashMap
import com.carrotsearch.hppc.IntObjectMap
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.metadata.MetadataPredicate
import xtdb.metadata.PageMetadata
import xtdb.log.proto.TemporalMetadata
import xtdb.segment.Segment.PageMeta.Companion.pageMeta
import xtdb.storage.BufferPool
import xtdb.table.TableSlug
import xtdb.trie.ArrowHashTrie
import xtdb.trie.Trie
import xtdb.trie.RecencyMicros
import xtdb.trie.TrieKey
import xtdb.time.LocalDateTimeUtil.asMicros
import xtdb.util.closeAll
import xtdb.util.closeOnCatch
import java.util.function.BooleanSupplier
import java.util.function.Predicate

class BufferPoolSegment private constructor(
    private val al: BufferAllocator, private val bp: BufferPool, private val mm: PageMetadata.Factory,
    val slug: TableSlug, val trieKey: TrieKey, val metadataPredicate: MetadataPredicate?,
    private val footer: ArrowFooter,
) : Segment.Scannable<ArrowHashTrie.Leaf> {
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

    private inner class TrieMetadata(override val trie: ArrowHashTrie) : Segment.Metadata<ArrowHashTrie.Leaf, Segment.PageMeta<ArrowHashTrie.Leaf>> {
        override fun page(leaf: ArrowHashTrie.Leaf) = pageMeta(dataPage(leaf))
        override fun close() = trie.close()
    }

    private inner class ScanMetadata(override val trie: ArrowHashTrie, pageCount: Int) : Segment.Metadata<ArrowHashTrie.Leaf, Segment.ScanPage<ArrowHashTrie.Leaf>> {
        private val minValidFroms = LongArray(pageCount)
        private val maxValidTos = LongArray(pageCount)
        private val minSystemFroms = LongArray(pageCount)
        private val maxSystemFroms = LongArray(pageCount)
        private val recencies = LongArray(pageCount)
        private val pageClasses = arrayOfNulls<PageClass>(pageCount)

        private inner class ScanPage(private val leaf: ArrowHashTrie.Leaf) : Segment.ScanPage<ArrowHashTrie.Leaf> {
            private val idx get() = leaf.dataPageIndex

            override val page get() = dataPage(leaf)
            override val minValidFrom get() = minValidFroms[idx]
            override val maxValidTo get() = maxValidTos[idx]
            override val minSystemFrom get() = minSystemFroms[idx]
            override val maxSystemFrom get() = maxSystemFroms[idx]
            override val recency get() = recencies[idx]
            override val pageClass get() = pageClasses[idx]!!
        }

        fun classify(leaf: ArrowHashTrie.Leaf, tm: TemporalMetadata, recency: RecencyMicros, pageSelection: PageSelection, matchesContent: BooleanSupplier) {
            val idx = leaf.dataPageIndex
            minValidFroms[idx] = tm.minValidFrom
            maxValidTos[idx] = tm.maxValidTo
            minSystemFroms[idx] = tm.minSystemFrom
            maxSystemFroms[idx] = tm.maxSystemFrom
            recencies[idx] = recency
            pageClasses[idx] = pageSelection.classify(ScanPage(leaf), matchesContent)
        }

        override fun page(leaf: ArrowHashTrie.Leaf): Segment.ScanPage<ArrowHashTrie.Leaf> = ScanPage(leaf)

        override fun close() = trie.close()
    }

    override suspend fun openMetadata(): Segment.Metadata<ArrowHashTrie.Leaf, Segment.PageMeta<ArrowHashTrie.Leaf>> =
        mm.openPageMetadata(slug.metaFilePath(trieKey)).use { pageMetadata ->
            TrieMetadata(pageMetadata.trie.openCopy(al))
        }

    override suspend fun openScanMetadata(pathPred: Predicate<ByteArray>?, pageSelection: PageSelection): Segment.Metadata<ArrowHashTrie.Leaf, Segment.ScanPage<ArrowHashTrie.Leaf>> =
        mm.openPageMetadata(slug.metaFilePath(trieKey)).use { pageMetadata ->
            pageMetadata.trie.openCopy(al).closeOnCatch { trie ->
                val matchesContent = metadataPredicate?.build(pageMetadata)

                ScanMetadata(trie, pageMetadata.pageCount).also { scanMeta ->
                    for (leaf in trie.leaves(pathPred)) {
                        val pageIdx = leaf.dataPageIndex
                        scanMeta.classify(
                            leaf, pageMetadata.temporalMetadata(pageIdx), minOf(recency, pageMetadata.maxRecency(pageIdx) ?: Long.MAX_VALUE),
                            pageSelection,
                        ) { matchesContent?.test(pageIdx) ?: true }
                    }
                }
            }
        }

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
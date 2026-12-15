package xtdb.segment

import com.carrotsearch.hppc.IntObjectHashMap
import com.carrotsearch.hppc.IntObjectMap
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.arrow.VectorIndirection.Mask
import xtdb.log.proto.TemporalMetadata
import xtdb.metadata.PageMetadata
import xtdb.segment.PageSelection.PageClass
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
import java.util.function.Predicate

class BufferPoolSegment private constructor(
    private val al: BufferAllocator, private val bp: BufferPool, private val mm: PageMetadata.Factory,
    val slug: TableSlug, val trieKey: TrieKey, private val dataFile: DataFile,
) : Segment {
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
        val leaf: ArrowHashTrie.Leaf,
        override val temporalMetadata: TemporalMetadata, override val recency: RecencyMicros,
        override val classification: PageClass,
    ) : Segment.Page {
        override val path get() = leaf.path
        val dataPageIndex get() = leaf.dataPageIndex

        override val sameSystemTimeResolved get() = this@BufferPoolSegment.sameSystemTimeResolved

        override suspend fun loadDataPage(al: BufferAllocator): RelationReader =
            (relPool.get(leaf.recencyCell) ?: PooledRelation().also { relPool.put(leaf.recencyCell, it) }).load(this)

        override fun close() {
            relPool.get(leaf.recencyCell)?.release(this)
        }
    }

    private inner class LoaderDataFile(al: BufferAllocator, loader: Relation.Loader) : Segment.OpenDataFile {
        private val rels = RecencyCellRelations(al, loader)

        override fun loadPage(page: Segment.Page) = rels.load((page as DataPage).leaf)

        override fun close() = rels.close()
    }

    inner class Metadata(private val pageMetadata: PageMetadata) : Segment.Metadata {

        override fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?): List<List<Segment.Page>> {
            val runs = pageMetadata.trie.leafRuns(pathPred)
            if (runs.isEmpty()) return emptyList()

            val content = pageMetadata.content

            val classes = classifier?.let { c ->
                val words = LongArray((content.pageCount + 63) ushr 6)
                for (leaf in runs.flatten()) {
                    val page = leaf.dataPageIndex
                    words[page ushr 6] = words[page ushr 6] or (1L shl (page and 63))
                }
                c.classify(content, Mask.ofWords(words, content.pageCount), recency)
            }

            return runs.mapNotNull { run ->
                run.mapNotNull { leaf ->
                    val dataPageIndex = leaf.dataPageIndex
                    val classification = if (classes == null) PageClass.EMIT else classes[dataPageIndex] ?: return@mapNotNull null

                    DataPage(leaf, content.temporalMetadata(dataPageIndex), content.recency(dataPageIndex, recency), classification)
                }.takeIf { it.isNotEmpty() }
            }
        }

        override fun close() = pageMetadata.close()
    }

    override suspend fun openMetadata(): Metadata = Metadata(mm.openPageMetadata(slug.metaFilePath(trieKey)))

    override suspend fun openDataFile(al: BufferAllocator): Segment.OpenDataFile =
        bp.openDataFileLoader(al, dataFilePath).closeOnCatch { LoaderDataFile(al, it) }

    override fun close() = dataFile.use { relPool.closeAll() }

    companion object {
        suspend fun open(al: BufferAllocator, bp: BufferPool, mm: PageMetadata.Factory, slug: TableSlug, trieKey: TrieKey) =
            bp.openDataFile(slug.dataFilePath(trieKey)).closeOnCatch { dataFile ->
                BufferPoolSegment(al, bp, mm, slug, trieKey, dataFile)
            }

        @JvmStatic
        fun openSync(al: BufferAllocator, bp: BufferPool, mm: PageMetadata.Factory, slug: TableSlug, trieKey: TrieKey) =
            runBlocking { open(al, bp, mm, slug, trieKey) }
    }
}
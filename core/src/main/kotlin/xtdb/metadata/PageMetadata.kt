package xtdb.metadata

import com.carrotsearch.hppc.LongArrayList
import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import xtdb.storage.BufferPool
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader
import xtdb.log.proto.TemporalMetadata
import xtdb.time.MICRO_HZ
import xtdb.trie.ArrowHashTrie
import xtdb.trie.ColumnName
import xtdb.trie.RecencyMicros
import xtdb.trie.Trie
import xtdb.util.closeOnCatch
import xtdb.util.openChildAllocator
import java.nio.file.Path
import kotlin.math.ceil
import kotlin.math.floor
import kotlin.Long.Companion.MAX_VALUE as MAX_LONG
import kotlin.Long.Companion.MIN_VALUE as MIN_LONG

private typealias PageIdxsMap = Map<ColumnName, PageRows>

internal class PageRows private constructor(internal val pages: IntArray, internal val rows: IntArray) {

    /**
     * The row holding [page]'s metadata, or -1 where the page has none.
     */
    fun rowOf(page: Int): Int {
        val i = pages.binarySearch(page)
        return if (i >= 0) rows[i] else -1
    }

    inline fun forEachIn(selected: Mask, f: (page: Int, row: Int) -> Unit) {
        for (i in pages.indices) {
            val page = pages[i]
            if (selected.isSet(page)) f(page, rows[i])
        }
    }

    companion object {
        fun fromEntries(entries: LongArrayList): PageRows {
            val sorted = entries.toArray().also { it.sort() }
            val pages = IntArray(sorted.size)
            val rows = IntArray(sorted.size)
            var n = 0
            for (entry in sorted) {
                val page = (entry ushr 32).toInt()
                if (n > 0 && pages[n - 1] == page) n--
                pages[n] = page
                rows[n] = entry.toInt()
                n++
            }
            return PageRows(pages.copyOf(n), rows.copyOf(n))
        }
    }
}

/**
 * A meta file's per-column metadata: one row of [columns] per column of each page, and [rowsOf] to find a page's row.
 */
class ContentMetadata internal constructor(
    val pageCount: Int,
    val columns: VectorReader,
    private val pageIdxs: Map<ColumnName, PageRows>,
) {
    internal fun rowsOf(columnName: String): PageRows? = pageIdxs[columnName]

    private val minReader: VectorReader?
    private val maxReader: VectorReader?

    init {
        val temporalColTypesReader = columns.fieldVectorOrNull("date-times")

        minReader = temporalColTypesReader?.fieldVectorOrNull("min")
        maxReader = temporalColTypesReader?.fieldVectorOrNull("max")
    }

    fun rowIndex(columnName: String, pageIdx: Int) = rowsOf(columnName)?.rowOf(pageIdx) ?: -1

    fun temporalMetadata(pageIdx: Int): TemporalMetadata {
        val minReader = requireNotNull(minReader)
        val maxReader = requireNotNull(maxReader)

        val systemFromIdx = rowIndex("_system_from", pageIdx).coerceAtLeast(0)
        val validFromIdx = rowIndex("_valid_from", pageIdx).coerceAtLeast(0)
        val validToIdx = rowIndex("_valid_to", pageIdx).coerceAtLeast(0)

        // a 0-row page (e.g. an empty table) writes its temporal columns' metadata but no min/max,
        // so the bounds are absent. Report the empty-set (proto defaults, min > max): the page then
        // matches no temporal predicate and is skipped, rather than dereferencing the missing value.
        if (minReader.isNull(validFromIdx)) return TemporalMetadata.newBuilder().build()

        return TemporalMetadata.newBuilder()
            .setMinValidFrom(floor(minReader.getDouble(validFromIdx) * MICRO_HZ).toLong())
            .setMaxValidFrom(ceil(maxReader.getDouble(validFromIdx) * MICRO_HZ).toLong())
            .setMinValidTo(floor(minReader.getDouble(validToIdx) * MICRO_HZ).toLong())
            .setMaxValidTo(ceil(maxReader.getDouble(validToIdx) * MICRO_HZ).toLong())
            .setMinSystemFrom(floor(minReader.getDouble(systemFromIdx) * MICRO_HZ).toLong())
            .setMaxSystemFrom(ceil(maxReader.getDouble(systemFromIdx) * MICRO_HZ).toLong())
            .build()
    }

    /**
     * The newest `_recency` on the page, rounded up to the microsecond so that it stays an upper bound;
     * null when the data carries no `_recency`.
     */
    fun maxRecency(pageIdx: Int): RecencyMicros? {
        val maxReader = maxReader ?: return null
        val idx = rowIndex(Trie.RECENCY_COL, pageIdx)
        if (idx < 0 || maxReader.isNull(idx)) return null
        return ceil(maxReader.getDouble(idx) * MICRO_HZ).toLong()
    }

    /**
     * The page's [maxRecency], no later than [fileRecency], the recency of the file it is in.
     */
    fun recency(pageIdx: Int, fileRecency: RecencyMicros): RecencyMicros =
        minOf(fileRecency, maxRecency(pageIdx) ?: Long.MAX_VALUE)
}

internal val UNBOUND_TEMPORAL_METADATA =
    TemporalMetadata.newBuilder()
        .setMinValidFrom(MIN_LONG)
        .setMaxValidFrom(MAX_LONG)
        .setMinValidTo(MIN_LONG)
        .setMaxValidTo(MAX_LONG)
        .setMinSystemFrom(MIN_LONG)
        .setMaxSystemFrom(MAX_LONG)
        .build()

class PageMetadata private constructor(private val rel: Relation, pageIdxs: PageIdxsMap) : AutoCloseable {

    val trie = ArrowHashTrie(rel["nodes"])

    companion object {
        @JvmStatic
        fun factory(al: BufferAllocator, bp: BufferPool, cacheSize: Long = 128) = Factory(al, bp, cacheSize)

        @JvmStatic
        fun open(al: BufferAllocator, metaFilePath: Path): PageMetadata =
            Relation.loader(al, metaFilePath).use { loader ->
                loader.loadPage(0, al).closeOnCatch { rel ->
                    PageMetadata(rel, readPageIdxs(rel))
                }
            }

        private fun readPageIdxs(rel: RelationReader): PageIdxsMap {
            val metadataReader = rel["nodes"].legFor("leaf").vector

            val entries = HashMap<ColumnName, LongArrayList>()
            val dataPageIdxReader = metadataReader.fieldVector("data-page-idx")

            val columnsReader = metadataReader.fieldVector("columns")
            val columnReader = columnsReader.listElements
            val colNameReader = columnReader.fieldVector("col-name")
            val rootColReader = columnReader.fieldVector("root-col?")

            val colNames = HashSet<ColumnName>()

            for (idx in 0 until metadataReader.valueCount) {
                if (columnsReader.isNull(idx)) continue

                val colsStartIdx = columnsReader.getListStartIndex(idx)
                val dataPageIdx = dataPageIdxReader.takeUnless { it.isNull(idx) }?.getInt(idx)

                for (colsDataIdx in colsStartIdx until colsStartIdx + columnsReader.getListCount(idx)) {
                    val colName = colNameReader.getObject(colsDataIdx) as String
                    colNames.add(colName)

                    if (dataPageIdx != null && rootColReader.getBoolean(colsDataIdx)) {
                        entries.getOrPut(colName) { LongArrayList() }.add((dataPageIdx.toLong() shl 32) or colsDataIdx.toLong())
                    }
                }
            }

            return entries.mapValues { (_, colEntries) -> PageRows.fromEntries(colEntries) }
        }
    }

    val metadataLeafReader: VectorReader = rel["nodes"].legFor("leaf").vector

    val content = ContentMetadata(metadataLeafReader.valueCount, metadataLeafReader.fieldVector("columns").listElements, pageIdxs)

    val pageCount get() = content.pageCount

    override fun close() = rel.close()

    // TODO inline this into BP
    class Factory(al: BufferAllocator, private val bp: BufferPool, cacheSize: Long) : AutoCloseable {
        private val pageIdxCache: Cache<Path, PageIdxsMap> =
            Caffeine.newBuilder().maximumSize(cacheSize).build()

        private val al = al.openChildAllocator("metadata-mgr")

        fun openPageMetadataSync(metaFilePath: Path): PageMetadata = runBlocking { openPageMetadata(metaFilePath) }

        suspend fun openPageMetadata(metaFilePath: Path): PageMetadata =
            bp.getRecordBatch(metaFilePath, 0).use { rb ->
                val footer = bp.getFooter(metaFilePath)
                Relation.fromRecordBatch(al, footer.schema, rb).closeOnCatch { rel ->
                    PageMetadata(rel, pageIdxCache.get(metaFilePath) { readPageIdxs(rel) })
                }
            }

        override fun close() {
            al.close()
        }
    }
}
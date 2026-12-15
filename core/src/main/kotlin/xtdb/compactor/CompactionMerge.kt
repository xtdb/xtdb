package xtdb.compactor

import com.carrotsearch.hppc.ByteArrayList
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.ArrowUtil.readArrowFooter
import xtdb.arrow.Encoding
import xtdb.arrow.MergeFields.Companion.mergeFields
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.arrow.RunEndWidth
import xtdb.arrow.unsupported
import xtdb.bitemporal.PolygonCalculator
import xtdb.compactor.OutWriter.OutWriters
import xtdb.compactor.OutWriter.OutWriters.RecencyColumn
import xtdb.compactor.RecencyPartition.WEEK
import xtdb.log.proto.TemporalMetadata
import xtdb.metadata.PageMetadata
import xtdb.metadata.UNBOUND_TEMPORAL_METADATA
import xtdb.segment.PageClassifier
import xtdb.segment.PageSelection.PageClass
import xtdb.segment.RecencyCellRelations
import xtdb.segment.Segment
import xtdb.storage.PathDataFile
import xtdb.table.TableSlug
import xtdb.table.fromSchemaAndTable
import xtdb.trie.ArrowHashTrie
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.trie.EventRowPointer
import xtdb.trie.LeafHeap
import xtdb.trie.LeafPointer
import xtdb.trie.Trie
import xtdb.trie.Trie.dataRelSchema
import xtdb.trie.RecencyMicros
import xtdb.trie.TrieKey
import xtdb.arrow.withName
import xtdb.util.*
import xtdb.time.LocalDateTimeUtil.asMicros
import java.nio.file.Path
import java.time.LocalDate
import java.util.*
import java.util.function.Predicate
import kotlin.io.path.deleteExisting
import kotlin.math.min
import kotlin.Long.Companion.MAX_VALUE as MAX_LONG
import kotlin.Long.Companion.MIN_VALUE as MIN_LONG

private fun ByteArray.toPathPredicate() =
    Predicate<ByteArray> { pagePath ->
        val len = min(size, pagePath.size)
        Arrays.equals(this, 0, len, pagePath, 0, len)
    }

/**
 * A function to do bitemporal resolution for events with the same system-time (same transaction). See #4303
 */
fun resolveSameSystemTimeEvents(
    dataReader: RelationReader, relWriter: Relation, path: ByteArray = byteArrayOf()
): Relation {
    val isValidPtr = ArrowBufPointer()
    val startIidPtr = ArrowBufPointer()
    val curIidPtr = ArrowBufPointer()
    var curSystemFrom: Long

    val iidVec = dataReader["_iid"].rowCopier(relWriter["_iid"])
    val sysFromVec = dataReader["_system_from"].rowCopier(relWriter["_system_from"])
    val validFromVec = relWriter["_valid_from"]
    val validToVec = relWriter["_valid_to"]
    val opCopier = dataReader["op"].rowCopier(relWriter["op"])
    val recencyCopier = dataReader.vectorForOrNull(Trie.RECENCY_COL)?.let { it.rowCopier(relWriter[Trie.RECENCY_COL]) }

    val evPtr = EventRowPointer(dataReader, path)
    val polygonCalculator = PolygonCalculator()

    var seenErase = false

    while (evPtr.isValid()) {
        evPtr.getIidPointer(startIidPtr)
        curSystemFrom = evPtr.systemFrom

        while (evPtr.isValid()
            && evPtr.systemFrom == curSystemFrom
            && startIidPtr == evPtr.getIidPointer(curIidPtr)
        ) {

            when (val polygon = polygonCalculator.calculate(evPtr)) {
                // here we are only taking care of an erase that happens within the same transaction
                null -> {
                    if (!seenErase) {
                        iidVec.copyRow(evPtr.index)
                        sysFromVec.copyRow(evPtr.index)
                        validFromVec.writeLong(MIN_LONG)
                        validToVec.writeLong(MAX_LONG)
                        opCopier.copyRow(evPtr.index)
                        recencyCopier?.copyRow(evPtr.index)
                        relWriter.endRow()
                    }
                    seenErase = true
                }

                else -> {
                    repeat(polygon.validTimeRangeCount) { i ->
                        if (polygon.getSystemTo(i) > curSystemFrom) {
                            iidVec.copyRow(evPtr.index)
                            sysFromVec.copyRow(evPtr.index)
                            validFromVec.writeLong(polygon.getValidFrom(i))
                            validToVec.writeLong(polygon.getValidTo(i))
                            opCopier.copyRow(evPtr.index)
                            recencyCopier?.copyRow(evPtr.index)
                            relWriter.endRow()
                        }
                    }
                }
            }
            evPtr.nextIndex()
        }
        polygonCalculator.reset()
        seenErase = false
    }
    return relWriter
}

private val IID_RUNS = Encoding.RunEnd(RunEndWidth.I32)

/**
 * @param writesRecency whether historical outputs carry `_recency`, so that they branch on it:
 *   computed as rows leave the current tier, and copied through a historical merge whose inputs all carry it.
 *   Off, every output drops the column.
 */
internal class CompactionMerge(
    private val al: BufferAllocator,
    private val reeIids: Boolean = false,
    // TODO(#6263): goes once recency branching is unconditional
    private val writesRecency: Boolean = false
) : AutoCloseable {

    class Result(internal val path: Path, val recency: LocalDate?, val leaves: List<PageTree.Leaf>) : AutoCloseable {
        fun openForRead() = path.openReadableChannel()

        override fun close() = path.deleteExisting()
    }

    /**
     * Closing these results deletes the temporary files.
     */
    class Results(private val results: List<Result>, private val dir: Path? = null) : Iterable<Result>, AutoCloseable {
        override fun iterator() = results.iterator()

        override fun close() {
            results.closeAll()
            dir?.deleteExisting()
        }
    }

    fun Result.openAllAsRelation() =
        Relation.loader(al, openForRead()).use { inLoader ->
            val schema = inLoader.schema
            Relation(al, schema).closeOnCatch { outRel ->
                Relation(al, schema).use { inRel ->
                    while (inLoader.loadNextPage(inRel))
                        outRel.append(inRel)
                }

                outRel
            }
        }

    private val outWriters = OutWriters(al)

    private class InputPage(val page: Segment.Page, private val dataFile: Segment.OpenDataFile) : HasPath {
        override val path get() = page.path

        suspend fun load() = dataFile.loadPage(page)
    }

    internal interface HasPath {
        val path: ByteArray
    }

    internal class Merge<P>(val path: ByteArray, val pages: List<P>)

    /**
     * The merges of [pages] at or beneath [root], in IID order.
     * A merge sits at the shallowest path with no page strictly beneath it, and holds every page whose path is a prefix of its own.
     *
     * @param pages each path either a prefix of [root] or beneath it; in the order each merge holds them in.
     */
    internal fun <P : HasPath> plan(pages: List<P>, root: ByteArray): List<Merge<P>> = buildList {
        fun walk(path: ByteArray, covering: List<IndexedValue<P>>, beneath: List<IndexedValue<P>>) {
            if (beneath.isEmpty()) {
                if (covering.isNotEmpty()) add(Merge(path, covering.sortedBy { it.index }.map { it.value }))
                return
            }

            val byBucket = beneath.groupBy { it.value.path[path.size] }

            for (bucket in 0..<DEFAULT_LEVEL_WIDTH) {
                val (atChild, belowChild) = byBucket[bucket.toByte()].orEmpty().partition { it.value.path.size == path.size + 1 }
                walk(path + bucket.toByte(), covering + atChild, belowChild)
            }
        }

        val (covering, beneath) = pages.withIndex().partition { it.value.path.size <= root.size }
        walk(root, covering, beneath)
    }

    private suspend fun Merge<InputPage>.merge(outWriter: OutWriter) {
        val resolvedRels = mutableListOf<Relation>()

        try {
            val rels = pages.map { page ->
                val rel = page.load()
                if (page.page.sameSystemTimeResolved) rel
                else Relation(al, rel.schema).also { resolvedRels.add(it) }.let { resolveSameSystemTimeEvents(rel, it) }
            }

            val rowCopiers = rels.map { outWriter.rowCopier(it) }
            val heap = LeafHeap(rels.mapIndexed { idx, rel -> LeafPointer(EventRowPointer(rel, path), idx) })

            val polygonCalculator = PolygonCalculator()

            while (true) {
                val leafPtr = heap.top() ?: break
                val evPtr = leafPtr.evPtr

                polygonCalculator.calculate(evPtr)
                    ?.let { polygon ->
                        rowCopiers[leafPtr.relIdx].copyRow(polygon.recency, evPtr.index)
                    }

                evPtr.nextIndex()
                heap.reseatTop()
            }

            outWriter.endPage(ByteArrayList.from(*path))
        } finally {
            resolvedRels.closeAll()
        }
    }

    sealed interface RecencyPartitioning {
        data object Partition : RecencyPartitioning

        class Preserve(val recency: LocalDate?) : RecencyPartitioning
    }

    suspend fun mergeSegments(
        segments: List<Segment>,
        pathFilter: ByteArray?,
        recencyPartitioning: RecencyPartitioning,
        recencyPartition: RecencyPartition? = WEEK
    ): Results {
        val putFields = segments.mapNotNull { seg ->
            seg.schema
                .findField("op")
                .children
                .find { it.name == "put" && it.children.isNotEmpty() }
        }

        // an all-put-less merge (deletes/erases only) contributes no put fields — omit the put leg
        // rather than minting a present Null one, matching a raw L0 block. dataRelSchema drops a null
        // putDocField from the op union. #5714
        val putDocField = putFields.takeIf { it.isNotEmpty() }?.let { mergeFields(it).withName("put") }

        fun schemaFor(recency: LocalDate?) =
            dataRelSchema(putDocField, if (reeIids && recency != null) IID_RUNS else Encoding.Plain)

        val outWriter = when (recencyPartitioning) {
            RecencyPartitioning.Partition ->
                outWriters.PartitionedOutWriter(
                    ::schemaFor, recencyPartition,
                    // TODO(#6263): goes once recency branching is unconditional
                    historicalRecency = if (writesRecency) RecencyColumn.COMPUTED else RecencyColumn.ABSENT
                )
            is RecencyPartitioning.Preserve -> {
                // TODO(#6263): `writesRecency` goes once recency branching is unconditional
                val recencyColumn =
                    if (writesRecency && recencyPartitioning.recency != null && segments.all { it.schema.fields.any { f -> f.name == Trie.RECENCY_COL } })
                        RecencyColumn.CARRIED
                    else RecencyColumn.ABSENT

                outWriters.OutRel(schemaFor(recencyPartitioning.recency), recency = recencyPartitioning.recency, recencyColumn = recencyColumn)
            }
        }

        val pathPred = pathFilter?.toPathPredicate()
        val dataFiles = mutableListOf<Segment.OpenDataFile>()

        return dataFiles.useAll { _ ->
            outWriter.use {
                val pages = segments.flatMap { seg ->
                    val segPages = seg.openMetadata().use { meta -> meta.pages(pathPred, null).flatten() }
                    if (segPages.isEmpty()) return@flatMap emptyList()

                    val dataFile = seg.openDataFile(al).also { dataFiles += it }
                    segPages.map { InputPage(it, dataFile) }
                }

                for (merge in plan(pages, pathFilter ?: byteArrayOf())) {
                    if (Thread.interrupted()) throw InterruptedException()
                    currentCoroutineContext().ensureActive()
                    merge.merge(it)
                }

                it.end()
            }
        }
    }

    override fun close() = outWriters.close()
}

/*
 *  Utilities to call CompactionMerge manually
 */

private class LocalSegment(
    private val al: BufferAllocator, slug: TableSlug, dir: Path, trieKey: TrieKey,
) : Segment, AutoCloseable {

    private val dataFile = dir.resolve(slug.dataFilePath(trieKey))
    private val metaFile = dir.resolve(slug.metaFilePath(trieKey))
    private val parsedTrieKey = Trie.parseKey(trieKey)
    private val recency: RecencyMicros = parsedTrieKey.recency?.atStartOfDay()?.asMicros ?: Long.MAX_VALUE

    private inner class LeafPage(val leaf: ArrowHashTrie.Leaf) : Segment.Page {
        override val path get() = leaf.path
        override val sameSystemTimeResolved get() = this@LocalSegment.sameSystemTimeResolved
        override val temporalMetadata: TemporalMetadata get() = UNBOUND_TEMPORAL_METADATA
        override val recency get() = this@LocalSegment.recency
        override val classification get() = PageClass.EMIT

        override suspend fun loadDataPage(al: BufferAllocator) = unsupported("loadDataPage")

        override fun close() = Unit
    }

    inner class Metadata : Segment.Metadata {
        private val pageMetadata = PageMetadata.open(al, metaFile)

        override fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?): List<List<Segment.Page>> =
            pageMetadata.trie.leafRuns(pathPred).map { run -> run.map { leaf -> LeafPage(leaf) } }

        override fun close() = pageMetadata.close()
    }

    override val part = parsedTrieKey.part?.toArray()
    override val sameSystemTimeResolved = parsedTrieKey.level != 0L

    override suspend fun openMetadata(): Metadata = Metadata()

    override suspend fun openDataFile(al: BufferAllocator): Segment.OpenDataFile {
        val rels = RecencyCellRelations(al, PathDataFile(al, dataFile, footer, null))

        return object : Segment.OpenDataFile {
            override suspend fun loadPage(page: Segment.Page) = rels.load((page as LeafPage).leaf)

            override fun close() = rels.close()
        }
    }

    private val footer = dataFile.openReadableChannel().use { it.readArrowFooter() }

    override val schema: Schema = footer.schema

    override fun close() = Unit
}

internal fun main() = runBlocking {
    val dir = "/tmp/downloads/compactor-error".asPath
    val slug = TableSlug.of(fromSchemaAndTable("foo"))
    val trieKeys = listOf("l01-rc-b2c74", "l00-rc-b2c75")

    try {
        RootAllocator().use { al ->
            CompactionMerge(al, writesRecency = false).use { segMerge ->
                trieKeys
                    .safeMap { trieKey -> LocalSegment(al, slug, dir, trieKey) }
                    .useAll { segments ->
                        segMerge.mergeSegments(
                            segments, null, CompactionMerge.RecencyPartitioning.Partition
                        ).use { results ->
                            with(segMerge) {
                                // here's probably where you want to do something other than printing the schema :)
                                results.forEach { it.openAllAsRelation().use { rel -> println(rel.schema) } }
                            }
                        }
                    }
            }
        }
    } catch (e: Throwable) {
        e.printStackTrace()
        throw e
    }
}

package xtdb.compactor

import com.carrotsearch.hppc.ByteArrayList
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.Encoding
import xtdb.arrow.MergeFields.Companion.mergeFields
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.arrow.RunEndWidth
import xtdb.bitemporal.PolygonCalculator
import xtdb.compactor.OutWriter.OutWriters
import xtdb.compactor.OutWriter.OutWriters.RecencyColumn
import xtdb.compactor.RecencyPartition.WEEK
import xtdb.metadata.PageMetadata
import xtdb.metadata.UNBOUND_TEMPORAL_METADATA
import xtdb.segment.MergePlan
import xtdb.segment.MergeWalk
import xtdb.segment.Segment
import xtdb.segment.Segment.PageMeta.Companion.pageMeta
import xtdb.api.TableRef
import xtdb.table.TableSlug
import xtdb.table.fromSchemaAndTable
import xtdb.trie.ArrowHashTrie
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
internal class SegmentMerge(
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

    /**
     * Owns nothing: [rel] is the page's, released when the walk closes the page.
     */
    private class LoadedPage(val rel: RelationReader) : AutoCloseable {
        override fun close() = Unit
    }

    private suspend fun MergeWalk.Step.Task<LoadedPage>.merge(outWriter: OutWriter, pathFilter: ByteArray?) {
        val path = path.let { if (pathFilter == null || it.size > pathFilter.size) it else pathFilter }

        val resolvedRels = mutableListOf<Relation>()

        try {
            val rels = pages.map { mergePage ->
                val rel = mergePage.open().rel
                if (mergePage.page.sameSystemTimeResolved) rel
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

            outWriter.endPage(ByteArrayList.from(*this.path))
        } finally {
            resolvedRels.closeAll()
        }
    }

    sealed interface RecencyPartitioning {
        data object Partition : RecencyPartitioning

        class Preserve(val recency: LocalDate?) : RecencyPartitioning
    }

    @JvmOverloads
    fun mergeSegmentsSync(
        segments: List<Segment<*>>,
        pathFilter: ByteArray?,
        recencyPartitioning: RecencyPartitioning,
        recencyPartition: RecencyPartition? = WEEK
    ) = runBlocking { mergeSegments(segments, pathFilter, recencyPartitioning, recencyPartition) }

    suspend fun mergeSegments(
        segments: List<Segment<*>>,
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

        return outWriter.use {
            MergePlan.open(segments, pathFilter?.toPathPredicate()).use { plan ->
                plan.walk { page -> LoadedPage(page.loadDataPage(al)) }.use { walk ->
                    while (true) {
                        when (val step = walk.next() ?: break) {
                            is MergeWalk.Step.Task -> {
                                if (Thread.interrupted()) throw InterruptedException()

                                step.merge(it, pathFilter)
                            }

                            is MergeWalk.Step.Release -> step.close()
                        }
                    }
                }
            }

            it.end()
        }
    }

    override fun close() = outWriters.close()
}

/*
 *  Utilities to call SegmentMerge manually
 */

private class LocalSegment(
    private val al: BufferAllocator, slug: TableSlug, dir: Path, trieKey: TrieKey,
) : Segment<ArrowHashTrie.Leaf>, AutoCloseable {

    private val dataFile = dir.resolve(slug.dataFilePath(trieKey))
    private val metaFile = dir.resolve(slug.metaFilePath(trieKey))
    private val parsedTrieKey = Trie.parseKey(trieKey)
    private val recency: RecencyMicros = parsedTrieKey.recency?.atStartOfDay()?.asMicros ?: Long.MAX_VALUE

    inner class Metadata : Segment.Metadata<ArrowHashTrie.Leaf> {
        private val pageMetadata = PageMetadata.open(al, metaFile)
        override val trie get() = pageMetadata.trie

        // in the utility, we keep the Segments open throughout,
        // so can be excused for the dataLoader being used 'outside its lifetime'
        override fun page(leaf: ArrowHashTrie.Leaf) =
            pageMeta(Page(leaf.path, leaf.dataPageIndex), this, leaf, UNBOUND_TEMPORAL_METADATA, recency)

        override fun testPage(leaf: ArrowHashTrie.Leaf) = true

        override fun close() = pageMetadata.close()
    }

    private inner class Page(override val path: ByteArray, private val pageIdx: Int) : Segment.Page<ArrowHashTrie.Leaf> {
        override val sameSystemTimeResolved get() = this@LocalSegment.sameSystemTimeResolved

        private var rel: Relation? = null

        override suspend fun loadDataPage(al: BufferAllocator): RelationReader =
            rel ?: dataLoader.loadPage(pageIdx, al).also { rel = it }

        override fun close() {
            rel?.close()
            rel = null
        }
    }

    override val part = parsedTrieKey.part?.toArray()
    override val sameSystemTimeResolved = parsedTrieKey.level != 0L

    override suspend fun openMetadata(): Metadata = Metadata()

    private val dataLoader = Relation.loader(al, dataFile)
    override val schema: Schema get() = dataLoader.schema

    override fun close() {
        dataLoader.close()
    }
}

internal fun main() {
    val dir = "/tmp/downloads/compactor-error".asPath
    val slug = TableSlug.of(fromSchemaAndTable("foo"))
    val trieKeys = listOf("l01-rc-b2c74", "l00-rc-b2c75")

    try {
        RootAllocator().use { al ->
            SegmentMerge(al, writesRecency = false).use { segMerge ->
                trieKeys
                    .safeMap { trieKey -> LocalSegment(al, slug, dir, trieKey) }
                    .useAll { segments ->
                        segMerge.mergeSegmentsSync(
                            segments, null, SegmentMerge.RecencyPartitioning.Partition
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

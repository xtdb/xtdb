package xtdb.operator.scan

import com.carrotsearch.hppc.IntArrayList
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import xtdb.api.ICursor
import xtdb.arrow.RelationReader
import xtdb.operator.SelectionSpec
import xtdb.operator.scan.BitemporalConsumer.RelBuilder
import xtdb.segment.MergePlan
import xtdb.segment.MergeWalk
import xtdb.segment.Segment
import xtdb.trie.ColumnName
import xtdb.trie.EventRowPointer
import xtdb.trie.LeafPointer
import xtdb.util.TemporalBounds
import xtdb.util.closeAll
import java.util.*
import java.util.function.Consumer

class ScanCursor(
    private val al: BufferAllocator,

    private val colNames: List<ColumnName>, private val colPreds: Map<ColumnName, SelectionSpec>,
    private val temporalBounds: TemporalBounds, private val clampValidTime: Boolean,

    private val ownedSegments: List<Segment<*>>,
    private val mergePlan: MergePlan<Segment.ScanPage<*>>,

    private val metrics: ScanMetrics
) : ICursor {

    override val cursorType get() = "scan"
    override val childCursors get() = emptyList<ICursor>()
    override val cursorAttributes get() = metrics.snapshot()

    private fun openResolver(): EntityResolver =
        if (temporalBounds.validTime.isPoint && temporalBounds.systemTime.isPoint)
            AsOfResolver(temporalBounds, clampValidTime)
        else PolygonResolver(temporalBounds, clampValidTime)

    private fun RelationReader.maybeSelect(iidPred: SelectionSpec?, path: ByteArray) =
        when (iidPred) {
            null -> this
            is MultiIidSelector -> select(iidPred.select(al, this, path))
            else -> select(iidPred.select(this))
        }

    private val bufferedRels: Queue<RelationReader> = LinkedList()

    private val contentColPreds = colPreds.entries.filterNot { it.key == "_iid" }.map { it.value }

    private val spareContentSels = ArrayDeque<IntArrayList>()

    private inner class OpenPage(val loadedRowCount: Int, val rel: RelationReader) : AutoCloseable {
        private val contentSel = spareContentSels.poll() ?: IntArrayList()
        val out = RelBuilder.open(al, rel, colNames, contentSel)

        override fun close() {
            out.close()
            contentSel.clear()
            spareContentSels.push(contentSel)
        }
    }

    private val walk = mergePlan.walk { page ->
        val rel = page.loadDataPage(al)
        OpenPage(rel.rowCount, rel.maybeSelect(colPreds["_iid"], page.path))
    }

    private fun emitPage(page: OpenPage) {
        page.out.build(contentColPreds)
            .takeIf { it.rowCount > 0 }
            ?.let { bufferedRels.add(it.openSlice(al)) }
    }

    private fun bufferTask(task: MergeWalk.Step.Task<OpenPage>) {
        metrics.addPages(task.skippedPageCount.toLong(), task.pages.size.toLong())

        if (task.pages.isEmpty()) return

        val resolver = openResolver()

        // we're not in coroutine land here, so it's a good boundary for runBlocking
        val pages = runBlocking { task.pages.map { async { it.open() } }.awaitAll() }

        // rows physically read off the pages we loaded — the scan's throughput denominator,
        // before iid-selection and bitemporal resolution whittle them down to the emitted rows
        metrics.addRowsRead(pages.sumOf { it.loadedRowCount.toLong() })

        val pointers = pages.mapIndexedNotNull { idx, page ->
            EventRowPointer(page.rel, task.path).takeIf { it.isValid() }?.let { LeafPointer(it, idx) }
        }

        val merge = EntityMerge(pointers)
        val out = BitemporalConsumer(pages.map { it.out })

        while (merge.nextEntity())
            resolver.resolveEntity(merge, out)
    }

    override fun tryAdvance(c: Consumer<in RelationReader>): Boolean {
        while (true) {
            bufferedRels.poll()?.use {
                c.accept(it)
                return true
            }

            when (val step = walk.next() ?: return false) {
                is MergeWalk.Step.Task -> bufferTask(step)
                is MergeWalk.Step.Release -> step.use { it.states.forEach(::emitPage) }
            }
        }
    }

    override fun close() {
        (bufferedRels + listOf(walk, mergePlan) + ownedSegments + colPreds.values).closeAll()
        bufferedRels.clear()
    }
}

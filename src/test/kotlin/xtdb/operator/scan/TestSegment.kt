package xtdb.operator.scan

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.log.proto.TemporalMetadata
import xtdb.metadata.MetadataPredicate
import xtdb.segment.PageClassifier
import xtdb.segment.PageSelection
import xtdb.segment.PageSelection.PageClass
import xtdb.segment.Segment
import xtdb.trie.RecencyMicros
import xtdb.util.TemporalBounds
import java.util.function.Predicate

/**
 * Its pages carry the class and temporal metadata [pageMetas] gives them - by default a [PageClass.EMIT] page over all time - whatever classifier it is given.
 */
class TestSegment(
    val name: String, val trie: TestTrie,
    private val closeLog: MutableList<Page>? = null, override val part: ByteArray? = null,
    private val pageMetas: Map<Int, PageMeta> = emptyMap(),
    private val metadataLog: MutableList<String>? = null,
) : Segment {
    override val sameSystemTimeResolved = true
    override val schema: Schema get() = error("schema")

    class PageMeta(val classification: PageClass, val temporalMetadata: TemporalMetadata)

    inner class Page(val name: String, val pageIdx: Int, override val path: ByteArray) : Segment.Page {
        private val meta = pageMetas[pageIdx] ?: EMIT_ALL_TIME
        override val sameSystemTimeResolved = true
        override suspend fun loadDataPage(al: BufferAllocator) = error("loadDataPage")
        override fun close() { closeLog?.add(this) }
        override val temporalMetadata get() = meta.temporalMetadata
        override val recency: RecencyMicros get() = Long.MAX_VALUE
        override val classification get() = meta.classification
    }

    override suspend fun openMetadata(): Segment.Metadata {
        metadataLog?.add("open $name")

        return object : Segment.Metadata {
            override fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?) =
                trie.leafRuns(pathPred).map { run -> run.map { leaf -> Page(name, leaf.pageIdx, leaf.path) } }

            override fun close() {
                metadataLog?.add("close $name")
            }
        }
    }

    override suspend fun openDataFile(al: BufferAllocator) = error("openDataFile")

    override fun close() = Unit

    companion object {
        fun tm(minValidFrom: Long, maxValidTo: Long, minSystemFrom: Long, maxSystemFrom: Long = minSystemFrom): TemporalMetadata =
            TemporalMetadata.newBuilder()
                .setMinValidFrom(minValidFrom).setMaxValidTo(maxValidTo)
                .setMinSystemFrom(minSystemFrom).setMaxSystemFrom(maxSystemFrom)
                .build()

        val EMIT_ALL_TIME = PageMeta(PageClass.EMIT, tm(Long.MIN_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE))

        fun scanClassifier(metrics: ScanMetrics = ScanMetrics("xtdb", "test")) =
            ScanPageClassifier(
                PageSelection(TemporalBounds(), projectsTemporalCols = false, clampValidTime = false),
                MetadataPredicate { _, pages -> pages },
                metrics
            )

        fun seg(
            name: String, trie: TestTrie.Companion.Builder,
            closeLog: MutableList<Page>? = null, pageMetas: Map<Int, PageMeta> = emptyMap(),
        ) = TestSegment(name, TestTrie(trie.build()), closeLog, pageMetas = pageMetas)
    }
}

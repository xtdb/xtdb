package xtdb.segment

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.RelationReader
import xtdb.log.proto.TemporalMetadata
import xtdb.metadata.UNBOUND_TEMPORAL_METADATA
import xtdb.segment.PageSelection.PageClass
import xtdb.trie.MemoryHashTrie
import xtdb.trie.RecencyMicros
import java.util.function.Predicate

class MemorySegment(val trie: MemoryHashTrie, val rel: RelationReader) : Segment {
    override val part = null
    override val sameSystemTimeResolved = false

    override val schema: Schema get() = rel.schema

    private inner class LeafPage(private val leaf: MemoryHashTrie.Leaf) : Segment.Page {
        override val path get() = leaf.path
        override val sameSystemTimeResolved get() = this@MemorySegment.sameSystemTimeResolved
        override val temporalMetadata: TemporalMetadata get() = UNBOUND_TEMPORAL_METADATA
        override val recency: RecencyMicros get() = Long.MAX_VALUE
        override val classification get() = PageClass.EMIT

        fun load(): RelationReader = rel.select(leaf.mergeSort(trie))

        override suspend fun loadDataPage(al: BufferAllocator) = load()

        override fun close() = Unit
    }

    inner class Metadata : Segment.Metadata {
        override fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?): List<List<Segment.Page>> =
            trie.leafRuns(pathPred).map { run -> run.map { leaf -> LeafPage(leaf) } }

        override fun close() = Unit
    }

    override suspend fun openMetadata(): Metadata = Metadata()

    override suspend fun openDataFile(al: BufferAllocator) = object : Segment.OpenDataFile {
        override suspend fun loadPage(page: Segment.Page) = (page as LeafPage).load()

        override fun close() = Unit
    }

    override fun close() = rel.close()
}

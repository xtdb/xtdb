package xtdb.segment

import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.RelationReader
import xtdb.metadata.UNBOUND_TEMPORAL_METADATA
import xtdb.segment.PageSelection.PageClass
import xtdb.trie.MemoryHashTrie
import java.util.function.Predicate

class MemorySegment(val trie: MemoryHashTrie, val rel: RelationReader) : Segment<MemoryHashTrie.Leaf> {
    override val part = null
    override val sameSystemTimeResolved = false

    override val schema: Schema get() = rel.schema

    inner class Metadata : Segment.Metadata<MemoryHashTrie.Leaf> {
        override fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?): List<List<Segment.Page<MemoryHashTrie.Leaf>>> =
            trie.leafRuns(pathPred).map { run ->
                run.map { leaf ->
                    Segment.Page.page<MemoryHashTrie.Leaf>(leaf.path, sameSystemTimeResolved, UNBOUND_TEMPORAL_METADATA, Long.MAX_VALUE, PageClass.EMIT) {
                        rel.select(leaf.mergeSort(trie))
                    }
                }
            }

        override fun close() = Unit
    }

    override suspend fun openMetadata(): Metadata = Metadata()

    override fun close() = rel.close()
}

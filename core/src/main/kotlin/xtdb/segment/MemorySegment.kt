package xtdb.segment

import org.apache.arrow.vector.types.pojo.Schema
import xtdb.arrow.RelationReader
import xtdb.segment.Segment.PageMeta
import xtdb.segment.Segment.ScanPage
import xtdb.segment.Segment.PageMeta.Companion.pageMeta
import xtdb.segment.Segment.ScanPage.Companion.unboundedScanPage
import xtdb.trie.HashTrie
import xtdb.trie.MemoryHashTrie
import java.util.function.Predicate

class MemorySegment(val trie: MemoryHashTrie, val rel: RelationReader) : Segment.Scannable<MemoryHashTrie.Leaf> {
    override val part = null
    override val sameSystemTimeResolved = false

    override val schema: Schema get() = rel.schema

    private inner class Metadata<P>(private val pageMeta: (Segment.Page<MemoryHashTrie.Leaf>) -> P) : Segment.Metadata<MemoryHashTrie.Leaf, P> {
        override val trie: HashTrie<MemoryHashTrie.Leaf> get() = this@MemorySegment.trie

        private val pages = HashMap<MemoryHashTrie.Leaf, P>()

        override fun page(leaf: MemoryHashTrie.Leaf) =
            pages.getOrPut(leaf) {
                pageMeta(Segment.Page.page(leaf.path, sameSystemTimeResolved) { rel.select(leaf.mergeSort(this@MemorySegment.trie)) })
            }

        override fun close() = Unit
    }

    override suspend fun openMetadata(): Segment.Metadata<MemoryHashTrie.Leaf, PageMeta<MemoryHashTrie.Leaf>> =
        Metadata { pageMeta(it) }

    override suspend fun openScanMetadata(pathPred: Predicate<ByteArray>?, pageSelection: PageSelection): Segment.Metadata<MemoryHashTrie.Leaf, ScanPage<MemoryHashTrie.Leaf>> =
        Metadata { unboundedScanPage(it, pageSelection) }

    override fun close() = rel.close()
}

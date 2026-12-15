package xtdb.segment

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.trie.RecencyMicros
import java.util.function.Predicate

class TestSegment(
    val name: String, val trie: TestTrie,
    private val closeLog: MutableList<Page>? = null, override val part: ByteArray? = null
) : Segment<TestTrie.Leaf> {
    override val sameSystemTimeResolved = true
    override val schema: Schema get() = error("schema")

    inner class Page(val name: String, val pageIdx: Int, override val path: ByteArray) : Segment.Page<TestTrie.Leaf> {
        override val sameSystemTimeResolved = true
        override suspend fun loadDataPage(al: BufferAllocator) = error("loadDataPage")
        override fun close() { closeLog?.add(this) }
        override val temporalMetadata get() = error("temporalMetadata")
        override val recency: RecencyMicros get() = Long.MAX_VALUE
        override val classification = PageSelection.PageClass.EMIT
    }

    override suspend fun openMetadata() = object : Segment.Metadata<TestTrie.Leaf> {
        override fun pages(pathPred: Predicate<ByteArray>?, classifier: PageClassifier?) =
            trie.leafRuns(pathPred).map { run -> run.map { leaf -> Page(name, leaf.pageIdx, leaf.path) } }

        override fun close() = Unit
    }

    override fun close() = Unit

    companion object {
        fun seg(name: String, trie: TestTrie.Companion.Builder, closeLog: MutableList<Page>? = null) =
            TestSegment(name, TestTrie(trie.build()), closeLog)
    }
}

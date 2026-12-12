package xtdb.trie

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.TaggedValue
import xtdb.arrow.Relation
import xtdb.kw
import xtdb.time.microsAsInstant

internal class ArrowHashTrieTest {

    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    private class NodesWriter(private val rel: Relation) {
        private val nodes = rel["nodes"]
        private var pageIdx = 0

        fun leaf(): Int {
            val idx = nodes.valueCount
            nodes.writeObject(TaggedValue("leaf".kw, mapOf("data-page-idx" to pageIdx++, "columns" to emptyList<Any>())))
            rel.endRow()
            return idx
        }

        fun iidBranch(vararg children: Int): Int {
            val idx = nodes.valueCount
            nodes.writeObject(TaggedValue("branch-iid".kw, children.map { it.takeIf { child -> child >= 0 } }))
            rel.endRow()
            return idx
        }

        fun recencyBranch(vararg buckets: Int): Int {
            val idx = nodes.valueCount
            val branch = buckets.mapIndexed { i, child -> mapOf("max-recency" to i.toLong().microsAsInstant, "idx" to child) }
            nodes.writeObject(TaggedValue("branch-recency".kw, branch))
            rel.endRow()
            return idx
        }
    }

    private fun cellsByPage(trie: ArrowHashTrie) = trie.leaves.associate { it.dataPageIndex to it.recencyCell }

    @Test
    fun `a trie with no nodes has no root`() {
        Relation(allocator, MetadataFileWriter.metaRelSchema(recencyBranches = false)).use { rel ->
            assertNull(ArrowHashTrie(rel["nodes"]).rootNode)
        }
    }

    @Test
    fun `a trie with no recency branches is one cell, rooted at the trie's root`() {
        Relation(allocator, MetadataFileWriter.metaRelSchema(recencyBranches = false)).use { rel ->
            val w = NodesWriter(rel)
            val root = w.iidBranch(w.leaf(), -1, w.iidBranch(w.leaf(), w.leaf()), w.leaf())

            assertEquals(mapOf(0 to root, 1 to root, 2 to root, 3 to root), cellsByPage(ArrowHashTrie(rel["nodes"])))
        }
    }

    @Test
    fun `each recency bucket starts a cell of its own, nested buckets included`() {
        Relation(allocator, MetadataFileWriter.metaRelSchema(recencyBranches = true)).use { rel ->
            val w = NodesWriter(rel)
            val outer = w.leaf()
            val bucketLeaf = w.leaf()
            val innerLeaf = w.leaf()
            val nestedA = w.leaf()
            val nestedB = w.leaf()
            val bucketBranch = w.iidBranch(innerLeaf, w.recencyBranch(nestedA, nestedB))
            val root = w.iidBranch(outer, w.recencyBranch(bucketLeaf, bucketBranch))

            assertEquals(
                mapOf(0 to root, 1 to bucketLeaf, 2 to bucketBranch, 3 to nestedA, 4 to nestedB),
                cellsByPage(ArrowHashTrie(rel["nodes"]))
            )
        }
    }

    @Test
    fun `a recency branch at the root puts every leaf in a bucket's cell`() {
        Relation(allocator, MetadataFileWriter.metaRelSchema(recencyBranches = true)).use { rel ->
            val w = NodesWriter(rel)
            val older = w.iidBranch(w.leaf(), w.leaf())
            val newer = w.leaf()
            w.recencyBranch(older, newer)

            assertEquals(mapOf(0 to older, 1 to older, 2 to newer), cellsByPage(ArrowHashTrie(rel["nodes"])))
        }
    }

    private fun leafSummary(trie: HashTrie<ArrowHashTrie.Leaf>) =
        trie.leaves.map { Triple(it.path.toList(), it.dataPageIndex, it.recencyCell) }

    @Test
    fun `a copy reads the same leaves, in the same cells, once its source has closed`() {
        val (expected, copy) = Relation(allocator, MetadataFileWriter.metaRelSchema(recencyBranches = true)).use { rel ->
            val w = NodesWriter(rel)
            val recency = w.recencyBranch(w.iidBranch(w.leaf(), w.leaf(), -1, -1), w.leaf())
            w.iidBranch(recency, w.leaf(), -1, w.leaf())

            val trie = ArrowHashTrie(rel["nodes"])
            leafSummary(trie) to trie.openCopy(allocator)
        }

        copy.use { assertEquals(expected, leafSummary(it)) }
    }

    @Test
    fun `the leaves on accepted paths are those a walk reaches, in its order`() {
        Relation(allocator, MetadataFileWriter.metaRelSchema(recencyBranches = true)).use { rel ->
            val w = NodesWriter(rel)
            val recency = w.recencyBranch(w.iidBranch(w.leaf(), w.leaf(), -1, -1), w.leaf())
            w.iidBranch(recency, w.leaf(), -1, w.leaf())

            val leaves = ArrowHashTrie(rel["nodes"])
                .leaves { path -> path.isEmpty() || path[0] == 0.toByte() && (path.size == 1 || path[1] == 1.toByte()) }

            assertEquals(listOf(listOf<Byte>(0, 1) to 1, listOf<Byte>(0) to 2), leaves.map { it.path.toList() to it.dataPageIndex })
        }
    }
}

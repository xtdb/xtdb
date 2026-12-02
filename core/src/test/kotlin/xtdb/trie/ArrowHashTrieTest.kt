package xtdb.trie

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.arrow.Relation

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
            val leaf = nodes.legFor("leaf").vector
            leaf.fieldVector("data-page-idx").writeInt(pageIdx++)
            leaf.fieldVector("columns").endList()
            leaf.endStruct()
            rel.endRow()
            return idx
        }

        fun iidBranch(vararg children: Int): Int {
            val idx = nodes.valueCount
            val branch = nodes.legFor("branch-iid").vector
            for (child in children) if (child < 0) branch.listElements.writeNull() else branch.listElements.writeInt(child)
            branch.endList()
            rel.endRow()
            return idx
        }

        fun recencyBranch(vararg buckets: Int): Int {
            val idx = nodes.valueCount
            val branch = nodes.legFor("branch-recency").vector
            buckets.forEachIndexed { i, child ->
                branch.listElements.fieldVector("max-recency").writeLong(i.toLong())
                branch.listElements.fieldVector("idx").writeInt(child)
                branch.listElements.endStruct()
            }
            branch.endList()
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
}

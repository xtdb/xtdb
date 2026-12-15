package xtdb.compactor

import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import io.kotest.property.arbitrary.arbitrary
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.compactor.CompactionMerge.Merge
import xtdb.metadata.UNBOUND_TEMPORAL_METADATA
import xtdb.segment.PageSelection.PageClass
import xtdb.segment.Segment
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import java.util.Arrays
import kotlin.random.Random

private fun List<Byte>.isPrefixOf(other: List<Byte>) = size <= other.size && other.subList(0, size) == this
private fun List<Byte>.isStrictPrefixOf(other: List<Byte>) = size < other.size && isPrefixOf(other)

class CompactionMergePlanTest {

    private class TestPage(val id: Int, override val path: ByteArray) : Segment.Page {
        override val sameSystemTimeResolved = true
        override val classification = PageClass.EMIT
        override val temporalMetadata = UNBOUND_TEMPORAL_METADATA
        override val recency = Long.MAX_VALUE
        override suspend fun loadDataPage(al: BufferAllocator) = error("loadDataPage")
        override fun close() = Unit

        override fun toString() = "p$id@${path.toList()}"
    }

    private class Case(val root: List<Byte>, val pages: List<TestPage>) {
        override fun toString() = "root ${root}, pages $pages"
    }

    companion object {
        private const val ITERATIONS = 500
        private const val MAX_ROOT_DEPTH = 3
        private const val MAX_DEPTH_BENEATH = 3

        private fun Random.bucket() = nextInt(DEFAULT_LEVEL_WIDTH).toByte()

        private val cases = arbitrary { rs ->
            val rnd = rs.random
            val root = List(rnd.nextInt(MAX_ROOT_DEPTH + 1)) { rnd.bucket() }

            Case(
                root,
                List(rnd.nextInt(16)) { id ->
                    val path =
                        if (rnd.nextInt(4) == 0) root.take(rnd.nextInt(root.size + 1))
                        else root + List(1 + rnd.nextInt(MAX_DEPTH_BENEATH)) { rnd.bucket() }

                    TestPage(id, path.toByteArray())
                }
            )
        }
    }

    private lateinit var al: BufferAllocator
    private lateinit var compactionMerge: CompactionMerge

    @BeforeEach
    fun setUp() {
        al = RootAllocator()
        compactionMerge = CompactionMerge(al)
    }

    @AfterEach
    fun tearDown() {
        compactionMerge.close()
        al.close()
    }

    private fun Case.plan() = compactionMerge.plan(pages, root.toByteArray())

    private fun checkPlans(assertPlan: (Case, List<Merge>) -> Unit) = runTest {
        checkAll(ITERATIONS, cases) { case ->
            withClue(case) { assertPlan(case, case.plan()) }
        }
    }

    @Test
    fun `every page sits in some merge`() = checkPlans { case, merges ->
        val merged = merges.flatMap { it.pages }.toSet()
        case.pages.filterNot { it in merged } shouldBe emptyList()
    }

    @Test
    fun `each merge holds exactly the pages whose path is a prefix of its own, in input order`() = checkPlans { case, merges ->
        for (merge in merges) {
            val path = merge.path.toList()
            withClue("merge at $path") {
                merge.pages shouldBe case.pages.filter { it.path.toList().isPrefixOf(path) }
            }
        }
    }

    @Test
    fun `no page lies strictly beneath a merge`() = checkPlans { case, merges ->
        for (merge in merges) {
            val path = merge.path.toList()
            withClue("merge at $path") {
                case.pages.filter { path.isStrictPrefixOf(it.path.toList()) } shouldBe emptyList()
            }
        }
    }

    @Test
    fun `merges are disjoint and in IID order`() = checkPlans { _, merges ->
        merges.forEachIndexed { i, a ->
            merges.drop(i + 1).forEach { b ->
                withClue("merge at ${a.path.toList()}, then ${b.path.toList()}") {
                    a.path.toList().isPrefixOf(b.path.toList()) shouldBe false
                    b.path.toList().isPrefixOf(a.path.toList()) shouldBe false
                    (Arrays.compare(a.path, b.path) < 0) shouldBe true
                }
            }
        }
    }
}

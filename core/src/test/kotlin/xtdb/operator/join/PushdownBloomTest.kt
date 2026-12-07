package xtdb.operator.join

import io.kotest.matchers.shouldBe
import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.Vector
import xtdb.bloom.RoaringSerializer
import xtdb.bloom.bloomPositions
import xtdb.test.AllocatorResolver

@ExtendWith(AllocatorResolver::class)
class PushdownBloomTest {

    private fun keys(prefix: String, n: Int, distinct: Int = n) = List(n) { "$prefix-${it % distinct}" }

    private fun <R> withBloom(al: BufferAllocator, buildKeys: List<String>, f: (PushdownBloom) -> R): R =
        Vector.fromList(al, buildKeys).use { buildCol -> f(PushdownBloom(al, buildCol)) }

    private fun PushdownBloom.ScanFilter.mayContain(al: BufferAllocator, pageKeys: List<String>): Boolean =
        Vector.fromList(al, pageKeys).use { pageCol ->
            val positions = bloomPositions(pageCol, al, null)
            Vector.fromList(al, listOf(RoaringSerializer.serialize(positions, positions.size))).use { pageBloom ->
                mayContain(pageBloom, 0)
            }
        }

    @Test
    fun `a small build prunes the pages that hold none of its keys, and only those`(al: BufferAllocator) {
        withBloom(al, keys("build", 100)) { bloom ->
            val scan = bloom.forScan()
            scan.mayContain(al, keys("probe", 10)) shouldBe false
            scan.mayContain(al, keys("probe", 10) + "build-42") shouldBe true
            scan.explain() - "cardinality" shouldBe mapOf("state" to "active", "pending-pages" to 0L, "tested" to 2L, "pruned" to 1L)
        }
    }

    @Test
    fun `a scan keeps the pages too dense for the build to prune, and fills on the first page it can prune`(al: BufferAllocator) {
        withBloom(al, keys("build", 2000)) { bloom ->
            val scan = bloom.forScan()
            scan.mayContain(al, keys("probe", 1000)) shouldBe true
            scan.explain() shouldBe mapOf("state" to "pending", "pending-pages" to 1L, "tested" to 0L, "pruned" to 0L)

            scan.mayContain(al, keys("probe", 10)) shouldBe false
            scan.explain()["state"] shouldBe "active"
        }
    }

    @Test
    fun `a scan whose pages never justify filling the bloom stops asking`(al: BufferAllocator) {
        withBloom(al, keys("build", 20_000)) { bloom ->
            val scan = bloom.forScan()
            repeat(128) { scan.mayContain(al, keys("probe", 1000)) shouldBe true }
            scan.explain() shouldBe mapOf("state" to "off", "pending-pages" to 128L, "tested" to 0L, "pruned" to 0L)

            scan.mayContain(al, keys("probe", 10)) shouldBe true
        }
    }

    @Test
    fun `pages kept while pending don't count against a bloom filled after them`(al: BufferAllocator) {
        withBloom(al, keys("build", 2000)) { bloom ->
            val scan = bloom.forScan()
            repeat(127) { scan.mayContain(al, keys("probe", 1000)) shouldBe true }

            scan.mayContain(al, keys("probe", 10)) shouldBe false
            scan.explain() - "cardinality" shouldBe mapOf("state" to "active", "pending-pages" to 127L, "tested" to 1L, "pruned" to 1L)
        }
    }

    @Test
    fun `a build of many rows over few distinct keys is filled`(al: BufferAllocator) {
        withBloom(al, keys("build", 50_000, distinct = 20)) { bloom ->
            val scan = bloom.forScan()
            scan.mayContain(al, keys("probe", 1000)) shouldBe false
            scan.explain()["state"] shouldBe "active"
        }
    }

    @Test
    fun `a filled bloom that prunes too few pages stops testing`(al: BufferAllocator) {
        withBloom(al, keys("build", 10)) { bloom ->
            val scan = bloom.forScan()
            repeat(128) { scan.mayContain(al, listOf("build-0")) shouldBe true }
            scan.explain() shouldBe mapOf("state" to "off", "pending-pages" to 0L, "tested" to 128L, "pruned" to 0L)

            scan.mayContain(al, keys("probe", 10)) shouldBe true
        }
    }

    @Test
    fun `each scan decides for itself whether to use the bloom`(al: BufferAllocator) {
        withBloom(al, keys("build", 2000)) { bloom ->
            val denseScan = bloom.forScan()
            val sparseScan = bloom.forScan()

            denseScan.mayContain(al, keys("probe", 1000)) shouldBe true
            sparseScan.mayContain(al, keys("probe", 10)) shouldBe false

            denseScan.explain() shouldBe mapOf("state" to "pending", "pending-pages" to 1L, "tested" to 0L, "pruned" to 0L)
            sparseScan.explain() - "cardinality" shouldBe mapOf("state" to "active", "pending-pages" to 0L, "tested" to 1L, "pruned" to 1L)
        }
    }
}

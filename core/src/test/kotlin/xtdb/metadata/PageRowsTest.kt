package xtdb.metadata

import com.carrotsearch.hppc.LongArrayList
import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Test
import xtdb.arrow.VectorIndirection.Mask

class PageRowsTest {

    private fun pageRows(vararg pageRows: Pair<Int, Int>) =
        PageRows.fromEntries(LongArrayList().apply {
            for ((page, row) in pageRows) add((page.toLong() shl 32) or row.toLong())
        })

    private fun PageRows.pairsIn(selected: Mask) =
        buildList { forEachIn(selected) { page, row -> add(page to row) } }

    @Test
    fun `entries added out of page order read back by page`() {
        val rows = pageRows(7 to 30, 2 to 10, 5 to 20)

        rows.rowOf(2) shouldBe 10
        rows.rowOf(5) shouldBe 20
        rows.rowOf(7) shouldBe 30
        rows.pairsIn(Mask.all(8)) shouldBe listOf(2 to 10, 5 to 20, 7 to 30)
    }

    @Test
    fun `a page with no entry has no row`() {
        val rows = pageRows(2 to 10, 5 to 20)

        rows.rowOf(0) shouldBe -1
        rows.rowOf(3) shouldBe -1
        rows.rowOf(1000) shouldBe -1
    }

    @Test
    fun `only the selected pages with an entry are visited`() {
        val rows = pageRows(1 to 10, 2 to 11, 4 to 12, 6 to 13)

        rows.pairsIn(Mask.range(8, 2, 6)) shouldBe listOf(2 to 11, 4 to 12)
    }

    @Test
    fun `a page given two rows keeps the higher`() {
        val rows = pageRows(3 to 40, 3 to 12)

        rows.rowOf(3) shouldBe 40
        rows.pairsIn(Mask.all(4)) shouldBe listOf(3 to 40)
    }
}

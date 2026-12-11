package xtdb.arrow

import io.kotest.matchers.shouldBe
import io.kotest.property.Arb
import io.kotest.property.arbitrary.int
import io.kotest.property.arbitrary.list
import io.kotest.property.arbitrary.nonNegativeInt
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorIndirection.Masked
import xtdb.arrow.VectorIndirection.Selected

class VectorIndirectionTest {

    @Test
    fun `a masked indirection reads its mask's set rows`() {
        val mask = rowMask(130) { it % 3 == 0 || it == 128 }
        val ind = Masked(mask)

        ind.valueCount() shouldBe mask.cardinality
        ind.idxs.toList() shouldBe mask.toSelection().toList()
    }

    @Test
    fun `a selection's footprint sets each inner row it reads, over the inner vector's rows`() = runTest {
        checkAll(Arb.int(1..200), Arb.list(Arb.nonNegativeInt(), 0..300)) { innerRowCount, rows ->
            val sel = rows.map { it % innerRowCount }.toIntArray()
            val footprint = Selected(sel, innerRowCount).footprint

            footprint.rowCount shouldBe innerRowCount
            footprint.toSelection().toList() shouldBe sel.distinct().sorted()
        }
    }

    @Test
    fun `a selection given its footprint reads that one, not one built from its rows`() {
        val footprint = Mask.all(10)
        val ind = Selected(intArrayOf(5, 2, 5, 9), footprint)

        (ind.footprint === footprint) shouldBe true
        ind.idxs.toList() shouldBe listOf(5, 2, 5, 9)
    }

    @Test
    fun `a mask over a selection keeps the selection's footprint, a superset of the rows it reads`() {
        val ind = Selected(intArrayOf(5, 2, 5, 9), 10)
        val footprint = ind.footprint
        val masked = ind.select(rowMask(4) { it != 1 })

        masked.idxs.toList() shouldBe listOf(5, 5, 9)
        ((masked as Selected).footprint === footprint) shouldBe true
    }

    @Test
    fun `a selection over an indirection reads the inner rows its slots name, over the inner footprint or mask`() {
        val mask = rowMask(10) { it % 2 == 0 }
        for (ind in listOf(Masked(mask), Selected(intArrayOf(8, 2, 2, 6, 4), 10))) {
            val footprint = when (ind) {
                is Masked -> ind.mask
                is Selected -> ind.footprint
            }
            val selected = ind.select(Selected(intArrayOf(4, 0, 0), ind.valueCount()))

            selected.idxs.toList() shouldBe listOf(ind[4], ind[0], ind[0])
            ((selected as Selected).footprint === footprint) shouldBe true
        }
    }

    @Test
    fun `a mask over a mask's indirection composes to the one exact mask`() {
        val ind = Masked(rowMask(10) { it % 2 == 0 })
        val selected = ind.select(Masked(rowMask(5) { it != 1 }))

        (selected is Masked) shouldBe true
        (selected as Masked).mask.toSelection().toList() shouldBe listOf(0, 4, 6, 8)
    }
}

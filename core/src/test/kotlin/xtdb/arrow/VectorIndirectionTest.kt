package xtdb.arrow

import io.kotest.matchers.shouldBe
import org.junit.jupiter.api.Test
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
    fun `a mask over a selection reads the inner rows of the slots it sets`() {
        val masked = Selected(intArrayOf(5, 2, 5, 9)).select(rowMask(4) { it != 1 })

        masked.idxs.toList() shouldBe listOf(5, 5, 9)
    }

    @Test
    fun `a selection over an indirection reads the inner rows its slots name`() {
        val mask = rowMask(10) { it % 2 == 0 }
        for (ind in listOf(Masked(mask), Selected(intArrayOf(8, 2, 2, 6, 4)))) {
            val selected = ind.select(Selected(intArrayOf(4, 0, 0)))

            selected.idxs.toList() shouldBe listOf(ind[4], ind[0], ind[0])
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

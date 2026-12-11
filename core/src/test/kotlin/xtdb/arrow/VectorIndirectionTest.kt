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
}

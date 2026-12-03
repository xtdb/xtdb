package xtdb.bloom

import io.kotest.matchers.shouldBe
import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.Vector
import xtdb.test.AllocatorResolver

@ExtendWith(AllocatorResolver::class)
class BloomUtilsTest {

    @Test
    fun `bloomPositions gives every row its recorded positions`(al: BufferAllocator) {
        Vector.fromList(al, listOf(1L, null, -5L, Long.MAX_VALUE, 0L)).use { col ->
            bloomPositions(col, al, null) shouldBe intArrayOf(
                2961016, 1700416, 439816, 3373520, 2112920,
                0, 0, 0, 0, 0,
                1843152, 687492, 3726136, 2570476, 1414816,
                2185103, 3543147, 706887, 2064931, 3422975,
                3380499, 3719183, 4057867, 202247, 540931,
            )
        }
    }

    @Test
    fun `bloomPositions gives each selected row its positions, in selection order`(al: BufferAllocator) {
        Vector.fromList(al, listOf("foo", null, 12L, "bar", 1.5)).use { col ->
            val sel = intArrayOf(3, 0, 1, 0)
            val everyRow = bloomPositions(col, al, null).asList().chunked(BLOOM_K)

            bloomPositions(col, al, sel) shouldBe sel.flatMap { everyRow[it] }.toIntArray()
        }
    }
}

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
    fun `bloomPositions gives each selected row its bloomHashes, in selection order`(al: BufferAllocator) {
        Vector.fromList(al, listOf("foo", null, 12L, "bar", 1.5)).use { col ->
            val sel = intArrayOf(3, 0, 1)

            bloomPositions(col, al, sel) shouldBe sel.flatMap { bloomHashes(col, it).asList() }.toIntArray()
        }
    }

    @Test
    fun `bloomPositions without a selection gives every row its bloomHashes`(al: BufferAllocator) {
        Vector.fromList(al, listOf("foo", null, 12L, "bar", 1.5)).use { col ->
            bloomPositions(col, al, null) shouldBe (0 until col.valueCount).flatMap { bloomHashes(col, it).asList() }.toIntArray()
        }
    }
}

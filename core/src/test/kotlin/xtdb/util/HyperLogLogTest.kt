package xtdb.util

import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import xtdb.TaggedValue
import xtdb.arrow.DenseUnionVector
import xtdb.kw

class HyperLogLogTest {

    @Test
    fun `each put column's HLL counts that column's own values`() {
        RootAllocator().use { al ->
            val rows = List(50) { TaggedValue("put".kw, mapOf("many" to it.toLong(), "one" to "same")) }

            DenseUnionVector(al).apply { rows.forEach(::writeObject) }.use { opVec ->
                val hlls = opVec.computeHlls(al)

                assertEquals(50.0, hlls.getValue("many").estimate(), 2.0)
                assertEquals(1.0, hlls.getValue("one").estimate(), 0.1)
            }
        }
    }

    @Test
    fun `estimate tracks the distinct count beyond the small-range correction`() {
        RootAllocator().use { al ->
            val n = 100_000
            val rows = List(n) { TaggedValue("put".kw, mapOf("many" to it.toLong())) }

            DenseUnionVector(al).apply { rows.forEach(::writeObject) }.use { opVec ->
                assertEquals(n.toDouble(), opVec.computeHlls(al).getValue("many").estimate(), n * 0.1)
            }
        }
    }

    @Test
    fun `estimate applies the large-range correction above 2^32 over 30`() {
        val hll = createHLL().apply { for (i in 0 until capacity() step Integer.BYTES) putInt(i, 18) }

        assertEquals(1.979e8, hll.estimate(), 1e5)
    }
}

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
}

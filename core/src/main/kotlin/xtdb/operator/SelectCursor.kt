package xtdb.operator

import org.apache.arrow.memory.BufferAllocator
import xtdb.api.ICursor
import xtdb.arrow.RelationReader
import xtdb.arrow.VectorIndirection.Mask
import xtdb.util.closeAll
import java.util.function.Consumer

class SelectCursor(
    private val al: BufferAllocator,
    private val inCursor: ICursor,
    private val selectors: List<SelectionSpec>,
) : ICursor {

    override val cursorType get() = "select"
    override val childCursors get() = listOf(inCursor)
    override fun tryAdvance(c: Consumer<in RelationReader>): Boolean {
        var advanced = false

        while (!advanced) {
            inCursor.tryAdvance { inRel ->
                var mask = Mask.all(inRel.rowCount)
                for (selector in selectors) {
                    if (mask.cardinality == 0) break
                    mask = selector.select(inRel, mask)
                }

                when (mask.cardinality) {
                    0 -> {}

                    inRel.rowCount -> {
                        c.accept(inRel)
                        advanced = true
                    }

                    else -> {
                        c.accept(inRel.select(mask))
                        advanced = true
                    }
                }
            } || break
        }

        return advanced
    }

    override fun close() = (selectors + inCursor).closeAll()
}
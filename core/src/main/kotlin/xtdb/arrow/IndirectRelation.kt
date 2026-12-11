package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorIndirection.Selected
import xtdb.util.closeOnCatch

/**
 * The rows of [inner] that [indirection] picks: logical row `i` is [inner]'s row `indirection[i]`.
 */
class IndirectRelation internal constructor(
    private val inner: RelationReader, internal val indirection: VectorIndirection
) : RelationReader {

    override val rowCount: Int get() = indirection.valueCount()

    override val cols: Map<String, VectorReader> =
        inner.cols.mapValuesTo(linkedMapOf()) { indirection.selectFrom(it.value) }

    override fun vectorForOrNull(name: String) = cols[name]

    override fun select(idxs: IntArray): RelationReader = IndirectRelation(inner, Selected(indirection.select(idxs)))

    override fun select(mask: Mask): RelationReader = IndirectRelation(inner, indirection.select(mask))

    override fun rowCopier(dest: RelationWriter): RowCopier {
        val innerCopier = inner.rowCopier(dest)
        return object : RowCopier {
            override fun copyRow(srcIdx: Int) = innerCopier.copyRow(indirection[srcIdx])

            override fun copyRows(sel: IntArray) = innerCopier.copyRows(indirection.select(sel))

            override fun copyRange(startIdx: Int, len: Int) =
                innerCopier.copyRows(IntArray(len) { indirection[startIdx + it] })
        }
    }

    override fun openSlice(al: BufferAllocator): RelationReader =
        inner.openSlice(al).closeOnCatch { IndirectRelation(it, indirection) }

    override fun close() = inner.close()
}

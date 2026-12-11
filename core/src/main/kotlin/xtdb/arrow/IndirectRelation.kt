package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorIndirection.Selected
import xtdb.util.closeOnCatch
import java.util.IdentityHashMap

/**
 * The rows of [inner] that [indirection] picks: logical row `i` is [inner]'s row `indirection[i]`.
 *
 * Columns that read [inner]'s rows through the same indirection instance read this relation's rows through the same instance too.
 */
class IndirectRelation internal constructor(
    private val inner: RelationReader, internal val indirection: VectorIndirection
) : RelationReader {

    override val rowCount: Int get() = indirection.valueCount()

    override val cols: Map<String, VectorReader> = run {
        val composed = IdentityHashMap<VectorIndirection, VectorIndirection>()

        inner.cols.mapValuesTo(linkedMapOf()) { (_, col) ->
            when (col) {
                is Vector -> IndirectVector(col, indirection)
                is IndirectVector ->
                    IndirectVector(col.inner, composed.getOrPut(col.indirection) { col.indirection.select(indirection) })
            }
        }
    }

    override fun vectorForOrNull(name: String) = cols[name]

    override fun select(idxs: IntArray): RelationReader = IndirectRelation(inner, indirection.select(Selected(idxs, rowCount)))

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

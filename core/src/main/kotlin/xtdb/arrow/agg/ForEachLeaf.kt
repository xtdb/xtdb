package xtdb.arrow.agg

import xtdb.api.error.Unsupported
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.IndirectVector
import xtdb.arrow.MonoVector
import xtdb.arrow.RunEndEncodedVector
import xtdb.arrow.Vector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader

/**
 * Calls [body] once per monomorphic leaf vector under this reader, with the `sel` and `mask` that address it as [VectorReader.sumInto]'s do:
 * bit `i` of the mask is row `sel[i]` of the leaf, or row `i` where `sel` is null.
 */
internal fun VectorReader.forEachLeaf(sel: IntArray?, mask: Mask, body: (MonoVector, IntArray?, Mask) -> Unit) {
    when (this) {
        is Vector -> vectorLeaves(this, sel, mask, body)

        is IndirectVector -> {
            val innerSel = if (sel == null) this.sel.idxs else IntArray(mask.rowCount) { if (mask.isSet(it)) this.sel[sel[it]] else 0 }
            inner.forEachLeaf(innerSel, mask, body)
        }

        else -> unsupportedReader(this)
    }
}

private fun vectorLeaves(vec: Vector, sel: IntArray?, mask: Mask, body: (MonoVector, IntArray?, Mask) -> Unit) {
    when (vec) {
        is MonoVector -> body(vec, sel, mask)

        is DenseUnionVector -> {
            val legRows = IntArray(mask.rowCount)
            val legMasks = Array(vec.legCount) { Mask.Builder(mask.rowCount) }

            for (i in 0 until mask.rowCount) {
                if (!mask.isSet(i)) continue
                val idx = if (sel == null) i else sel[i]
                val typeId = vec.getTypeId(idx).toInt()
                if (typeId < 0) continue
                legRows[i] = vec.getLegOffset(idx)
                legMasks[typeId].add(i)
            }

            for (typeId in 0 until vec.legCount) vectorLeaves(vec.legAt(typeId), legRows, legMasks[typeId].build(), body)
        }

        is RunEndEncodedVector -> {
            val runSel = IntArray(mask.rowCount) { if (mask.isSet(it)) vec.runIdx(if (sel == null) it else sel[it]) else 0 }
            vec.runValues.forEachLeaf(runSel, mask, body)
        }
    }
}

private fun unsupportedReader(rdr: VectorReader): Nothing =
    throw Unsupported("forEachLeaf over ${rdr::class.simpleName}", "xtdb.group-by/unsupported-agg-input-reader")

package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorIndirection.Selected
import xtdb.util.Hasher
import java.nio.ByteBuffer

class IndirectVector(internal val inner: Vector, internal val indirection: VectorIndirection) : VectorReader, LongLongVectorReader {
    override val valueCount: Int get() = indirection.valueCount()
    override val nullable: Boolean get() = inner.nullable
    override val arrowType: ArrowType get() = inner.arrowType
    override fun toField(name: String) = inner.toField(name)
    override val childFields: List<Field> get() = inner.childFields
    override val type: VectorType get() = inner.type

    override fun isNull(idx: Int) = inner.isNull(indirection[idx])
    override fun getBoolean(idx: Int) = inner.getBoolean(indirection[idx])
    override fun getByte(idx: Int) = inner.getByte(indirection[idx])
    override fun getShort(idx: Int) = inner.getShort(indirection[idx])
    override fun getInt(idx: Int) = inner.getInt(indirection[idx])
    override fun getLong(idx: Int) = inner.getLong(indirection[idx])
    override fun getFloat(idx: Int) = inner.getFloat(indirection[idx])
    override fun getDouble(idx: Int) = inner.getDouble(indirection[idx])
    override fun getAsLong(idx: Int) = inner.getAsLong(indirection[idx])
    override fun getAsDouble(idx: Int) = inner.getAsDouble(indirection[idx])
    override fun getBytes(idx: Int): ByteBuffer = inner.getBytes(indirection[idx])
    override fun getPointer(idx: Int, reuse: ArrowBufPointer) = inner.getPointer(indirection[idx], reuse)
    override fun getObject(idx: Int, keyFn: IKeyFn<*>) = inner.getObject(indirection[idx], keyFn)

    override fun getLongLongHigh(idx: Int) = (inner as LongLongVectorReader).getLongLongHigh(indirection[idx])
    override fun getLongLongLow(idx: Int) = (inner as LongLongVectorReader).getLongLongLow(indirection[idx])

    override val fieldNames get() = inner.fieldNames
    override val legNames get() = inner.legNames
    override fun fieldVectorOrNull(name: String) = inner.fieldVectorOrNull(name)?.let { IndirectVector(it, indirection) }

    /** A union's leg is in the leg's own rows, which this indirection doesn't address, so it comes back as it is: see [getLegOffset]. */
    override fun legForOrNull(name: String) = inner.legForOrNull(name)

    override fun getLeg(idx: Int) = inner.getLeg(indirection[idx])
    override fun getTypeId(idx: Int) = inner.getTypeId(indirection[idx])
    override fun getLegOffset(idx: Int) = inner.getLegOffset(indirection[idx])

    override val listElements get() = inner.listElements
    override fun getListStartIndex(idx: Int) = inner.getListStartIndex(indirection[idx])
    override fun getListCount(idx: Int) = inner.getListCount(indirection[idx])

    override val mapKeys: VectorReader get() = inner.mapKeys
    override val mapValues: VectorReader get() = inner.mapValues

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        inner.hashTo(out, al, hasher, if (sel != null) indirection.select(sel) else indirection.idxs, mask)

    override fun openSlice(al: BufferAllocator) = IndirectVector(inner.openSlice(al), indirection)

    override fun select(idxs: IntArray): VectorReader =
        IndirectVector(inner, indirection.select(Selected(idxs, valueCount)))

    override fun select(idxs: IntArray, footprint: Mask): VectorReader {
        require(footprint.rowCount == valueCount) { "footprint over ${footprint.rowCount} rows, vector has $valueCount" }
        return IndirectVector(inner, indirection.select(Selected(idxs, footprint)))
    }

    override fun select(mask: Mask): VectorReader = IndirectVector(inner, indirection.select(mask))

    override fun rowCopier(dest: VectorWriter): RowCopier {
        val innerCopier = inner.rowCopier(dest)
        return object : RowCopier {
            override fun copyRow(srcIdx: Int) = innerCopier.copyRow(indirection[srcIdx])

            override fun copyRows(sel: IntArray) {
                val translatedSel = IntArray(sel.size) { indirection[sel[it]] }
                innerCopier.copyRows(translatedSel)
            }

            override fun copyRange(startIdx: Int, len: Int) {
                val translatedSel = IntArray(len) { indirection[startIdx + it] }
                innerCopier.copyRows(translatedSel)
            }
        }
    }

    override fun valueReader(): RowValueReader {
        val inner = inner.valueReader()
        val rows = indirection.iterator()
        return object : RowValueReader, ValueReader by inner {
            private var logical = -1

            override var pos: Int
                get() = logical
                set(value) {
                    logical = value
                    rows.seek(value)
                    inner.pos = rows.nextInt()
                }

            override fun hasNext() = rows.hasNext()

            override fun next(): RowValueReader {
                if (!hasNext()) throw NoSuchElementException()
                logical++
                inner.pos = rows.nextInt()
                return this
            }
        }
    }

    private fun innerSel(sel: IntArray?, mask: Mask) =
        if (sel == null) indirection.idxs else IntArray(mask.rowCount) { if (mask.isSet(it)) indirection[sel[it]] else 0 }

    override fun sumInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask) =
        inner.sumInto(outVec, groups, innerSel(sel, mask), mask)

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) =
        inner.minMaxInto(outVec, groups, innerSel(sel, mask), mask, minMax)

    override fun boolAggInto(outVec: BitVector, groups: VectorReader, sel: IntArray?, mask: Mask, op: BoolOp) =
        inner.boolAggInto(outVec, groups, innerSel(sel, mask), mask, op)

    override fun countInto(outVec: LongVector, groups: VectorReader, sel: IntArray?, mask: Mask) =
        inner.countInto(outVec, groups, innerSel(sel, mask), mask)

    override fun squareInto(outVec: Vector): VectorReader = IndirectVector(inner.squareInto(outVec), indirection)

    override fun sqrtInto(outVec: Vector): VectorReader = IndirectVector(inner.sqrtInto(outVec), indirection)

    override fun close() = inner.close()
}
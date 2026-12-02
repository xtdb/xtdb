package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.util.Hasher
import java.nio.ByteBuffer

class IndirectVector(internal val inner: VectorReader, internal val sel: VectorIndirection) : VectorReader, LongLongVectorReader {
    override val valueCount: Int get() = sel.valueCount()
    override val nullable: Boolean get() = inner.nullable
    override val arrowType: ArrowType get() = inner.arrowType
    override fun toField(name: String) = inner.toField(name)
    override val childFields: List<Field> get() = inner.childFields
    override val type: VectorType get() = inner.type

    override fun isNull(idx: Int) = inner.isNull(sel[idx])
    override fun getBoolean(idx: Int) = inner.getBoolean(sel[idx])
    override fun getByte(idx: Int) = inner.getByte(sel[idx])
    override fun getShort(idx: Int) = inner.getShort(sel[idx])
    override fun getInt(idx: Int) = inner.getInt(sel[idx])
    override fun getLong(idx: Int) = inner.getLong(sel[idx])
    override fun getFloat(idx: Int) = inner.getFloat(sel[idx])
    override fun getDouble(idx: Int) = inner.getDouble(sel[idx])
    override fun getAsLong(idx: Int) = inner.getAsLong(sel[idx])
    override fun getAsDouble(idx: Int) = inner.getAsDouble(sel[idx])
    override fun getBytes(idx: Int): ByteBuffer = inner.getBytes(sel[idx])
    override fun getPointer(idx: Int, reuse: ArrowBufPointer) = inner.getPointer(sel[idx], reuse)
    override fun getObject(idx: Int, keyFn: IKeyFn<*>) = inner.getObject(sel[idx], keyFn)

    override fun getLongLongHigh(idx: Int) = (inner as LongLongVectorReader).getLongLongHigh(sel[idx])
    override fun getLongLongLow(idx: Int) = (inner as LongLongVectorReader).getLongLongLow(sel[idx])

    override val fieldNames get() = inner.fieldNames
    override val legNames get() = inner.legNames
    override fun fieldVectorOrNull(name: String) = inner.fieldVectorOrNull(name)?.let { IndirectVector(it, sel) }

    override fun legForOrNull(name: String): VectorReader.LegReader? = inner.legForOrNull(name)?.let { leg ->
        object : VectorReader.LegReader {
            override val name = leg.name
            override val typeId = leg.typeId
            override val vector = IndirectVector(leg.vector, sel)
        }
    }

    override fun getLeg(idx: Int) = inner.getLeg(sel[idx])
    override fun getTypeId(idx: Int) = inner.getTypeId(sel[idx])
    override fun getLegOffset(idx: Int) = inner.getLegOffset(sel[idx])

    override val listElements get() = inner.listElements
    override fun getListStartIndex(idx: Int) = inner.getListStartIndex(sel[idx])
    override fun getListCount(idx: Int) = inner.getListCount(sel[idx])

    override val mapKeys: VectorReader get() = inner.mapKeys
    override val mapValues: VectorReader get() = inner.mapValues

    override fun hashCode(idx: Int, hasher: Hasher) = inner.hashCode(sel[idx], hasher)

    override fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?) =
        inner.hashTo(out, hasher, if (sel != null) this.sel.select(sel) else this.sel.idxs)

    override fun openSlice(al: BufferAllocator) = IndirectVector(inner.openSlice(al), sel)

    override fun select(idxs: IntArray): VectorReader =
        inner.select(sel.select(idxs))

    override fun select(mask: Mask): VectorReader = IndirectVector(inner, sel.select(mask))

    override fun rowCopier(dest: VectorWriter): RowCopier {
        val innerCopier = inner.rowCopier(dest)
        return object : RowCopier {
            override fun copyRow(srcIdx: Int) = innerCopier.copyRow(sel[srcIdx])

            override fun copyRows(sel: IntArray) {
                val translatedSel = IntArray(sel.size) { this@IndirectVector.sel[sel[it]] }
                innerCopier.copyRows(translatedSel)
            }

            override fun copyRange(startIdx: Int, len: Int) {
                val translatedSel = IntArray(len) { this@IndirectVector.sel[startIdx + it] }
                innerCopier.copyRows(translatedSel)
            }
        }
    }

    override fun valueReader(): RowValueReader {
        val inner = inner.valueReader()
        val rows = sel.iterator()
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
        if (sel == null) this.sel.idxs else IntArray(mask.rowCount) { if (mask.isSet(it)) this.sel[sel[it]] else 0 }

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) =
        inner.sumInto(outVec, groupMapping, innerSel(sel, mask), mask)

    override fun countInto(outVec: LongVector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) =
        inner.countInto(outVec, groupMapping, innerSel(sel, mask), mask)

    override fun squareInto(outVec: Vector): VectorReader = IndirectVector(inner.squareInto(outVec), sel)

    override fun sqrtInto(outVec: Vector): VectorReader = IndirectVector(inner.sqrtInto(outVec), sel)

    override fun close() = inner.close()
}
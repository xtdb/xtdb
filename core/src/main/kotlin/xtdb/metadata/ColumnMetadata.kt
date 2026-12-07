package xtdb.metadata

import xtdb.api.error.Fault
import com.carrotsearch.hppc.IntArrayList
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.arrow.*
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.bloom.RoaringSerializer
import xtdb.bloom.bloomPositions
import xtdb.trie.RowIndex
import java.nio.ByteBuffer
import java.util.BitSet

class ColumnMetadata(
    private val al: BufferAllocator, private val colsVec: VectorWriter, private val calculateBlooms: Boolean
) {
    private val colNameVec = colsVec.fieldVector("col-name")
    private val rootColVec = colsVec.fieldVector("root-col?")
    private val countVec = colsVec.fieldVector("count")

    private fun writeNumericMetadata(minMax: DoubleMinMax?, metaCol: MetaCol) {
        if (minMax != null) {
            val typeVec = colsVec.fieldVector(metaCol.colName, STRUCT_TYPE, true)
            val minVec = typeVec.fieldVector("min", F64_TYPE, false)
            val maxVec = typeVec.fieldVector("max", F64_TYPE, false)

            if (minMax.min != Double.POSITIVE_INFINITY) minVec.writeDouble(minMax.min)
            if (minMax.max != Double.NEGATIVE_INFINITY) maxVec.writeDouble(minMax.max)
            typeVec.endStruct()
        }
    }

    private fun bloomOf(bytes: List<Pair<Vector, IntArray?>>): ByteBuffer {
        val positions = IntArrayList()
        for ((vec, sel) in bytes) bloomPositions(vec, al, sel).let { positions.add(it, 0, it.size) }
        return RoaringSerializer.serialize(positions.buffer, positions.size())
    }

    private fun writeBytesMetadata(bloom: ByteBuffer?) {
        val typeVec = colsVec.fieldVector(MetaCol.BYTES.colName, STRUCT_TYPE, false)
        val bloomVec = typeVec.fieldVector("bloom", VAR_BINARY_TYPE, true)

        if (bloom != null) bloomVec.writeBytes(bloom)

        typeVec.endStruct()
    }

    private inner class Fold {
        val childRefWrites = mutableListOf<() -> Unit>()
        var numbers: DoubleMinMax? = null
        var dateTimes: DoubleMinMax? = null
        var times: DoubleMinMax? = null
        var durations: DoubleMinMax? = null
        val bytes = mutableListOf<Pair<Vector, IntArray?>>()
        val presence = mutableListOf<ArrowType>()

        private inline fun DoubleMinMax?.over(vec: Vector, sel: IntArray?, metaDouble: (Int) -> Double) =
            (this ?: DoubleMinMax()).also { minMax ->
                forEachRow(vec.valueCount, sel) { if (!vec.isNull(it)) minMax.applyMinMax(metaDouble(it)) }
            }

        private fun addListElements(els: Vector, refColName: String, elSel: IntArray?) {
            val childIdx = writeMetadata(LIST_ELS_NAME, els, false, elSel)
            childRefWrites += { colsVec.fieldVector(refColName, I32_TYPE, true).writeInt(childIdx) }
        }

        fun add(vec: Vector, sel: IntArray?) {
            when (vec) {
                is DenseUnionVector -> {
                    val legSels = sel?.let { vec.legSelections(it) }
                    vec.vectors.forEachIndexed { typeId, leg -> add(leg, legSels?.get(typeId)) }
                }

                is RunEndEncodedVector -> add(vec.runValues, sel?.let { vec.runSelection(it) })

                is MonoVector -> addMono(vec, sel)
            }
        }

        private fun addMono(vec: MonoVector, sel: IntArray?) {
            when (vec) {
                is FixedWidthVector -> addFixedWidth(vec, sel)

                is VariableWidthVector -> bytes += vec to sel

                is ExtensionVector -> when (vec) {
                    is KeywordVector, is UriVector, is UuidVector -> bytes += vec to sel

                    is SetVector -> addListElements(vec.listElements, "set", sel?.let { vec.elementSelection(it) })

                    is TransitVector, is OidVector, is RegClassVector, is RegProcVector,
                    is TsTzRangeVector, is IntervalMonthDayMicroVector -> presence += vec.arrowType
                }

                is BitVector -> presence += vec.arrowType

                is NullVector -> Unit

                is ListVector -> addListElements(vec.listElements, "list", sel?.let { vec.elementSelection(it) })
                is FixedSizeListVector -> addListElements(vec.listElements, "list", sel?.let { vec.elementSelection(it) })

                is StructVector -> {
                    vec.children.forEach { (childName, child) ->
                        if (child.valueCount != vec.valueCount) throw Fault("'$childName' is over ${child.valueCount} rows, its struct over ${vec.valueCount}", "xtdb/struct-child-row-count")
                    }
                    val childSel = vec.childSelection(sel)
                    val childIdxs = vec.children.map { (childName, child) -> writeMetadata(childName, child, false, childSel) }
                    childRefWrites += {
                        val keysVec = colsVec.fieldVector("struct", LIST_TYPE, true)
                        val keyVec = keysVec.getListElements(I32_TYPE, false)
                        childIdxs.forEach { keyVec.writeInt(it) }
                        keysVec.endList()
                    }
                }

                is MapVector -> vec.unsupported("metadata")
            }
        }

        private fun addFixedWidth(vec: FixedWidthVector, sel: IntArray?) {
            when (vec) {
                is NumericVector -> numbers = numbers.over(vec, sel) { vec.getAsDouble(it) }

                is DateDayVector -> dateTimes = dateTimes.over(vec, sel) { vec.getMetaDouble(it) }
                is DateMilliVector -> dateTimes = dateTimes.over(vec, sel) { vec.getMetaDouble(it) }
                is TimestampLocalVector -> dateTimes = dateTimes.over(vec, sel) { vec.getMetaDouble(it) }
                is TimestampTzVector -> dateTimes = dateTimes.over(vec, sel) { vec.getMetaDouble(it) }

                is Time32Vector -> times = times.over(vec, sel) { vec.getMetaDouble(it) }
                is Time64Vector -> times = times.over(vec, sel) { vec.getMetaDouble(it) }

                is DurationVector -> durations = durations.over(vec, sel) { vec.getMetaDouble(it) }

                is FixedSizeBinaryVector -> bytes += vec to sel

                is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                    presence += vec.arrowType
            }
        }
    }

    private fun writeMetadata(name: String, col: Vector, rootCol: Boolean, sel: IntArray?): RowIndex {
        if (sel != null && !(sel.size <= col.valueCount && sel.all { it in 0..<col.valueCount }))
            throw Fault("selection of ${sel.size} rows isn't within '$name''s ${col.valueCount}", "xtdb/selection-out-of-bounds")
        val withBloom = calculateBlooms || (name == "_iid" && rootCol)

        val fold = Fold().also { it.add(col, sel) }

        fold.childRefWrites.forEach { it() }

        colNameVec.writeObject(name)
        rootColVec.writeBoolean(rootCol)
        countVec.writeLong(run { var n = 0L; forEachRow(col.valueCount, sel) { if (!col.isNull(it)) n++ }; n })

        writeNumericMetadata(fold.numbers, MetaCol.NUMBER)
        writeNumericMetadata(fold.dateTimes, MetaCol.DATE_TIME)
        writeNumericMetadata(fold.times, MetaCol.TIME_OF_DAY)
        writeNumericMetadata(fold.durations, MetaCol.DURATION)

        if (fold.bytes.isNotEmpty())
            writeBytesMetadata(if (withBloom) bloomOf(fold.bytes) else null)

        fold.presence.forEach { colsVec.fieldVector(it.toLeg(), BOOL_TYPE, true).writeBoolean(true) }

        colsVec.endStruct()

        return colsVec.valueCount - 1
    }

    fun writeMetadata(name: String, col: Vector): RowIndex = writeMetadata(name, col, null)

    /**
     * The metadata of the rows [sel] picks, in any order, as though they had been gathered into a vector of their own.
     * [sel]'s indices must be distinct and within [col]'s rows: one outside them faults, and a repeated one is counted twice.
     * A null [sel] picks every row.
     */
    fun writeMetadata(name: String, col: Vector, sel: IntArray?): RowIndex = writeMetadata(name, col, true, sel)
}

private inline fun forEachRow(rowCount: Int, sel: IntArray?, f: (Int) -> Unit) {
    if (sel == null) repeat(rowCount, f) else for (idx in sel) f(idx)
}

private fun StructVector.childSelection(sel: IntArray?): IntArray? =
    if (!nullable) sel
    else IntArrayList().also { rows -> forEachRow(valueCount, sel) { if (!isNull(it)) rows.add(it) } }.toArray()

private fun VectorReader.elementSelection(sel: IntArray): IntArray {
    val els = IntArrayList()
    for (idx in sel) {
        val start = getListStartIndex(idx)
        repeat(getListCount(idx)) { els.add(start + it) }
    }
    return els.toArray()
}

private fun RunEndEncodedVector.runSelection(sel: IntArray): IntArray =
    BitSet(runCount).also { runs -> for (idx in sel) runs.set(runIdx(idx)) }.stream().toArray()

package xtdb.metadata

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.arrow.*
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.bloom.RoaringSerializer
import xtdb.bloom.bloomPositions
import xtdb.hash.hashTo
import xtdb.trie.RowIndex
import xtdb.util.Hasher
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

    private fun bloomOf(bytes: List<Pair<Vector, Mask>>): ByteBuffer =
        IntVector.open(al, false).use { xxHashes ->
            IntVector.open(al, false).use { murmur3Hashes ->
                for ((vec, mask) in bytes) {
                    val sel = mask.selection()
                    vec.hashTo(xxHashes, Hasher.Xx(), sel)
                    vec.hashTo(murmur3Hashes, Hasher.Murmur3(), sel)
                }

                val positions = bloomPositions(xxHashes, murmur3Hashes)
                RoaringSerializer.serialize(positions, positions.size)
            }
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
        val bytes = mutableListOf<Pair<Vector, Mask>>()
        val presence = mutableListOf<ArrowType>()

        private inline fun DoubleMinMax?.over(vec: Vector, mask: Mask, metaDouble: (Int) -> Double) =
            (this ?: DoubleMinMax()).also { minMax ->
                repeat(vec.valueCount) { if (mask.isSet(it) && !vec.isNull(it)) minMax.applyMinMax(metaDouble(it)) }
            }

        private fun addListElements(els: Vector, refColName: String) {
            val childIdx = writeMetadata(LIST_ELS_NAME, els, false, Mask.all(els.valueCount))
            childRefWrites += { colsVec.fieldVector(refColName, I32_TYPE, true).writeInt(childIdx) }
        }

        fun add(vec: Vector, mask: Mask) {
            when (vec) {
                is DenseUnionVector ->
                    vec.vectors.forEachIndexed { typeId, leg -> add(leg, vec.legMask(typeId.toByte(), mask)) }

                is RunEndEncodedVector -> add(vec.runValues, vec.runMask(mask))

                is MonoVector -> addMono(vec, mask)
            }
        }

        private fun addMono(vec: MonoVector, mask: Mask) {
            when (vec) {
                is FixedWidthVector -> addFixedWidth(vec, mask)

                is VariableWidthVector -> bytes += vec to mask

                is ExtensionVector -> when (vec) {
                    is KeywordVector, is UriVector, is UuidVector -> bytes += vec to mask

                    is SetVector -> addListElements(vec.listElements, "set")

                    is TransitVector, is OidVector, is RegClassVector, is RegProcVector,
                    is TsTzRangeVector, is IntervalMonthDayMicroVector -> presence += vec.arrowType
                }

                is BitVector -> presence += vec.arrowType

                is NullVector -> Unit

                is ListVector -> addListElements(vec.listElements, "list")
                is FixedSizeListVector -> addListElements(vec.listElements, "list")

                is StructVector -> {
                    val childMask = vec.childMask(mask)
                    val childIdxs = vec.children.map { (childName, child) -> writeMetadata(childName, child, false, childMask) }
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

        private fun addFixedWidth(vec: FixedWidthVector, mask: Mask) {
            when (vec) {
                is NumericVector -> numbers = numbers.over(vec, mask) { vec.getAsDouble(it) }

                is DateDayVector -> dateTimes = dateTimes.over(vec, mask) { vec.getMetaDouble(it) }
                is DateMilliVector -> dateTimes = dateTimes.over(vec, mask) { vec.getMetaDouble(it) }
                is TimestampLocalVector -> dateTimes = dateTimes.over(vec, mask) { vec.getMetaDouble(it) }
                is TimestampTzVector -> dateTimes = dateTimes.over(vec, mask) { vec.getMetaDouble(it) }

                is Time32Vector -> times = times.over(vec, mask) { vec.getMetaDouble(it) }
                is Time64Vector -> times = times.over(vec, mask) { vec.getMetaDouble(it) }

                is DurationVector -> durations = durations.over(vec, mask) { vec.getMetaDouble(it) }

                is FixedSizeBinaryVector -> bytes += vec to mask

                is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                    presence += vec.arrowType
            }
        }
    }

    private fun writeMetadata(name: String, col: Vector, rootCol: Boolean, mask: Mask): RowIndex {
        check(mask.rowCount == col.valueCount) { "mask is over ${mask.rowCount} rows, '$name' over ${col.valueCount}" }
        val withBloom = calculateBlooms || (name == "_iid" && rootCol)

        val fold = Fold().also { it.add(col, mask) }

        fold.childRefWrites.forEach { it() }

        colNameVec.writeObject(name)
        rootColVec.writeBoolean(rootCol)
        countVec.writeLong((0 until col.valueCount).count { mask.isSet(it) && !col.isNull(it) }.toLong())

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

    fun writeMetadata(name: String, col: Vector): RowIndex = writeMetadata(name, col, true, Mask.all(col.valueCount))
}

private fun Mask.selection(): IntArray? = if (cardinality == rowCount) null else toSelection()

private fun StructVector.childMask(mask: Mask): Mask =
    if (!nullable) mask
    else Mask.Builder(mask.rowCount).also { rows ->
        for (idx in 0 until mask.rowCount) if (mask.isSet(idx) && !isNull(idx)) rows.add(idx)
    }.build()

private fun DenseUnionVector.legMask(typeId: Byte, mask: Mask): Mask {
    val legRowCount = vectors.elementAt(typeId.toInt()).valueCount
    if (mask.cardinality == mask.rowCount) return Mask.all(legRowCount)

    val legRows = BitSet()
    repeat(mask.rowCount) { idx ->
        if (mask.isSet(idx) && getTypeId(idx) == typeId) legRows.set(getLegOffset(idx))
    }

    // `toLongArray` drops trailing zero words, so pad back out to the one word per 64 leg rows that `ofWords` requires
    return Mask.ofWords(legRows.toLongArray().copyOf((legRowCount + 63) ushr 6), legRowCount)
}

private fun RunEndEncodedVector.runMask(rowMask: Mask): Mask {
    val runs = Mask.Builder(runCount)
    for (run in 0 until runCount)
        if ((runStart(run)..<runEnd(run)).any(rowMask::isSet)) runs.add(run)
    return runs.build()
}

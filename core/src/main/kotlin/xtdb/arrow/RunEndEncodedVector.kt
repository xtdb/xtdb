package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.util.Hasher
import xtdb.util.safelyOpening
import java.nio.ByteBuffer
import org.apache.arrow.vector.complex.RunEndEncodedVector as ArrowRunEndEncodedVector

/**
 * A column stored as runs of equal values: a `run_ends` child holding each run's exclusive logical end,
 * and a `values` child holding one value per run.
 *
 * Every accessor takes a **logical** index, so this reads exactly like the plain column it encodes, with
 * [runIdx] the only place the encoding surfaces.
 */
class RunEndEncodedVector private constructor(
    private val runEndsVector: IntegerVector,
    private val valuesVector: Vector,
    override var valueCount: Int
) : Vector(), LongLongVectorReader {

    init {
        require(runEndsVector.arrowType.let { it == I16_TYPE || it == I32_TYPE || it == I64_TYPE }) {
            "run-ends must be a signed integer vector, got ${runEndsVector.arrowType}"
        }

        require(!runEndsVector.nullable) { "run-ends must be non-nullable" }
    }

    constructor(runEndsVector: IntegerVector, valuesVector: Vector)
            : this(runEndsVector, valuesVector, 0)

    constructor(al: BufferAllocator, valuesVector: Vector)
            : this(IntVector.open(al, false), valuesVector)

    override val arrowType get() = valuesVector.arrowType
    override val childFields get() = valuesVector.childFields

    override val vectors get() = listOf(runEndsVector, valuesVector)

    override val type get() = valuesVector.type.runEndEncoded(RunEndWidth.of(runEndsVector.arrowType))

    // Having no validity buffer of its own, the parent is never nullable whatever its values are - while
    // whether the *column* admits nulls is whether those values do.
    override var nullable: Boolean
        get() = valuesVector.nullable
        set(value) {
            valuesVector.nullable = value
        }

    override val fieldType get() = FieldType(false, RUN_END_ENCODED_TYPE, null)
    override fun toField(name: String) =
        Field(name, fieldType, listOf(runEndsVector.toField(REE_RUN_ENDS_NAME), valuesVector.toField(REE_VALUES_NAME)))

    override fun ensureCapacity(valueCount: Int) {
        runEndsVector.ensureCapacity(valueCount)
        valuesVector.ensureCapacity(valueCount)
    }

    val runEnds: VectorReader get() = runEndsVector

    /** One value per run, indexed by run rather than by logical row. */
    val runValues: Vector get() = valuesVector

    val runCount get() = runEndsVector.valueCount

    fun runEnd(runIdx: Int) = runEndsVector.getAsLong(runIdx).toInt()

    fun runStart(runIdx: Int) = if (runIdx == 0) 0 else runEnd(runIdx - 1)

    // A stale hint is harmless - [runIdx] checks one covers the index before trusting it - so this needs
    // no synchronising, given int writes don't tear.
    private var runIdxHint = 0

    fun runIdx(idx: Int): Int {
        val hint = runIdxHint

        return when {
            hint < runCount && idx >= runStart(hint) && idx < runEnd(hint) -> hint
            hint + 1 < runCount && idx >= runStart(hint + 1) && idx < runEnd(hint + 1) -> hint + 1
            else -> searchRunIdx(idx)
        }.also { runIdxHint = it }
    }

    private fun searchRunIdx(idx: Int): Int {
        var lo = 0
        var hi = runCount

        while (lo < hi) {
            val mid = (lo + hi) ushr 1
            if (runEnd(mid) <= idx) lo = mid + 1 else hi = mid
        }

        return lo
    }

    override fun isNull(idx: Int) = valuesVector.isNull(runIdx(idx))

    override fun getBoolean(idx: Int) = valuesVector.getBoolean(runIdx(idx))
    override fun getByte(idx: Int) = valuesVector.getByte(runIdx(idx))
    override fun getShort(idx: Int) = valuesVector.getShort(runIdx(idx))
    override fun getInt(idx: Int) = valuesVector.getInt(runIdx(idx))
    override fun getLong(idx: Int) = valuesVector.getLong(runIdx(idx))
    override fun getFloat(idx: Int) = valuesVector.getFloat(runIdx(idx))
    override fun getDouble(idx: Int) = valuesVector.getDouble(runIdx(idx))
    override fun getAsLong(idx: Int) = valuesVector.getAsLong(runIdx(idx))
    override fun getAsDouble(idx: Int) = valuesVector.getAsDouble(runIdx(idx))
    override fun getBytes(idx: Int): ByteBuffer = valuesVector.getBytes(runIdx(idx))
    override fun getPointer(idx: Int, reuse: ArrowBufPointer) = valuesVector.getPointer(runIdx(idx), reuse)
    override fun getObject(idx: Int, keyFn: IKeyFn<*>) = valuesVector.getObject(runIdx(idx), keyFn)

    override fun getLongLongHigh(idx: Int) = (valuesVector as LongLongVectorReader).getLongLongHigh(runIdx(idx))
    override fun getLongLongLow(idx: Int) = (valuesVector as LongLongVectorReader).getLongLongLow(runIdx(idx))

    override fun storedRunEnd(idx: Int) = runEnd(runIdx(idx))

    override fun equalRunEnd(idx: Int, limit: Int): Int {
        val lastRun = (valuesVector as LongLongVectorReader).equalRunEnd(runIdx(idx), runCount) - 1
        return minOf(runEnd(lastRun), limit)
    }

    override fun getLeg(idx: Int) = valuesVector.getLeg(runIdx(idx))

    // A child here is indexed by run, not by row, so nothing is handed out or advertised - composite
    // values still read whole, through [getObject].
    override val fieldNames: Set<String>? get() = null
    override val legNames: Set<String>? get() = null

    override fun fieldVectorOrNull(name: String): Vector? =
        throw UnsupportedOperationException(
            "run-encoded columns don't expose their children - their values are indexed by run, not by row"
        )

    override fun valueReader(): RowValueReader {
        val inner = valuesVector.valueReader()

        return object : RowValueReader, ValueReader by inner {
            private val rowCount = valueCount
            override fun hasNext() = pos + 1 < rowCount

            override var pos = -1
                set(value) {
                    field = value
                    inner.pos = runIdx(value)
                }
        }
    }

    override fun rowCopier(dest: VectorWriter): RowCopier =
        if (dest is RunEndEncodedVector) RunCopier(valuesVector.rowCopier(dest.valuesVector), dest)
        else valuesVector.rowCopier(dest).let { copier -> RowCopier { srcIdx -> copier.copyRow(runIdx(srcIdx)) } }

    private inner class RunCopier(
        private val valueCopier: RowCopier, private val dest: RunEndEncodedVector
    ) : RowCopier {

        override fun copyRow(srcIdx: Int) {
            valueCopier.copyRow(runIdx(srcIdx))
            dest.endRun(1)
        }

        override fun copyRange(startIdx: Int, len: Int) {
            var idx = startIdx
            val endIdx = startIdx + len

            while (idx < endIdx) {
                val run = runIdx(idx)
                val copyTo = minOf(runEnd(run), endIdx)

                valueCopier.copyRow(run)
                dest.endRun(copyTo - idx)

                idx = copyTo
            }
        }
    }

    /** Equal neighbours are not coalesced. */
    @JvmOverloads
    fun writeRun(value: Any?, runLength: Int = 1) {
        valuesVector.writeObject(value)
        endRun(runLength)
    }

    /**
     * Writes a row holding the 128-bit value ([high], [low]), extending the last run if it holds the same value -
     * unlike the other writes, which open a run per row.
     *
     * Requires non-null 16-byte fixed-size binary values and int32 run-ends - an iid column, as the compactor writes it.
     */
    override fun writeLongLong(high: Long, low: Long) {
        val values = valuesVector as LongLongVectorReader
        val lastRun = runCount - 1

        if (lastRun >= 0 && values.getLongLongHigh(lastRun) == high && values.getLongLongLow(lastRun) == low) {
            when (runEndsVector) {
                is IntVector -> runEndsVector.increment(lastRun, 1)
                else -> unsupported("extending a run over ${runEndsVector.arrowType} run-ends")
            }

            valueCount++
        } else {
            valuesVector.writeLongLong(high, low)
            endRun(1)
        }
    }

    private inline fun writeSingletonRun(writeValue: (VectorWriter) -> Unit) {
        writeValue(valuesVector)
        endRun(1)
    }

    override fun writeObject(obj: Any?) = writeRun(obj)
    override fun writeValue0(v: ValueReader) = writeSingletonRun { it.writeValue(v) }
    override fun writeUndefined() = writeSingletonRun { it.writeUndefined() }

    override fun writeBoolean(v: Boolean) = writeSingletonRun { it.writeBoolean(v) }
    override fun writeByte(v: Byte) = writeSingletonRun { it.writeByte(v) }
    override fun writeShort(v: Short) = writeSingletonRun { it.writeShort(v) }
    override fun writeInt(v: Int) = writeSingletonRun { it.writeInt(v) }
    override fun writeLong(v: Long) = writeSingletonRun { it.writeLong(v) }
    override fun writeFloat(v: Float) = writeSingletonRun { it.writeFloat(v) }
    override fun writeDouble(v: Double) = writeSingletonRun { it.writeDouble(v) }
    override fun writeBytes(v: ByteBuffer) = writeSingletonRun { it.writeBytes(v) }

    private fun endRun(runLength: Int) {
        require(runLength > 0) { "run length must be positive, got $runLength" }

        check(valuesVector.valueCount == runCount + 1) {
            "expected exactly one value written for the run, got ${valuesVector.valueCount - runCount}"
        }

        val runEnd = valueCount + runLength

        when (runEndsVector) {
            is ShortVector -> {
                require(runEnd <= Short.MAX_VALUE) { "$runEnd rows overflow int16 run-ends" }
                runEndsVector.writeShort(runEnd.toShort())
            }

            is IntVector -> runEndsVector.writeInt(runEnd)
            is LongVector -> runEndsVector.writeLong(runEnd.toLong())
            else -> error("unreachable: run-ends type checked at construction")
        }

        valueCount = runEnd
    }

    override fun rowCopier0(src: VectorReader): RowCopier {
        val valueCopier = src.rowCopier(valuesVector)
        return RowCopier { srcIdx -> valueCopier.copyRow(srcIdx); endRun(1) }
    }

    override fun maybePromote(al: BufferAllocator, targetType: ArrowType, targetNullable: Boolean): Vector {
        if (targetType != arrowType && targetType != NULL_TYPE) unsupported("maybePromote")
        if (!nullable && (targetNullable || targetType == NULL_TYPE)) nullable = true
        return this
    }

    // The run-ends are absolute from the start of the vector, and a slice here carries the whole vector
    // rather than a logical offset into it, so they stay valid as they are.
    override fun openSlice(al: BufferAllocator) = safelyOpening {
        val runEndsSlice = open { runEndsVector.openSlice(al) }
        val valuesSlice = open { valuesVector.openSlice(al) }

        RunEndEncodedVector(runEndsSlice, valuesSlice, valueCount)
    }

    // An REE parent carries no buffers of its own - the encoding lives entirely in its two children.
    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), 0))

        runEndsVector.unloadPage(nodes, buffers)
        valuesVector.unloadPage(nodes, buffers)
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        out.writeNode(len, 0)

        if (startIdx == 0 && len == valueCount) {
            runEndsVector.write(out)
            valuesVector.write(out)
            return
        }

        val endIdx = startIdx + len
        val firstRun = if (len == 0) 0 else runIdx(startIdx)
        val runs = if (len == 0) 0 else runIdx(endIdx - 1) - firstRun + 1

        fun rebasedEnd(run: Int) = minOf(runEnd(firstRun + run), endIdx) - startIdx

        out.writeNode(runs, 0)
        out.writeEmptyBuffer()
        when (runEndsVector.arrowType) {
            I16_TYPE -> out.writeBuffer(runs * 2L) { dst -> repeat(runs) { dst.putShort(rebasedEnd(it).toShort()) } }
            I32_TYPE -> out.writeBuffer(runs * 4L) { dst -> repeat(runs) { dst.putInt(rebasedEnd(it)) } }
            else -> out.writeBuffer(runs * 8L) { dst -> repeat(runs) { dst.putLong(rebasedEnd(it).toLong()) } }
        }
        valuesVector.write(out, firstRun, runs)
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: error("missing node")
        valueCount = node.length
        runIdxHint = 0

        runEndsVector.loadPage(nodes, buffers)
        valuesVector.loadPage(nodes, buffers)

        checkRuns()
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowRunEndEncodedVector)

        runEndsVector.loadFromArrow(vec.runEndsVector)
        valuesVector.loadFromArrow(vec.valuesVector)

        valueCount = vec.valueCount
        runIdxHint = 0

        checkRuns()
    }

    private fun checkRuns() {
        check(runCount == valuesVector.valueCount) {
            "$runCount runs against ${valuesVector.valueCount} values"
        }

        var prev = 0L

        for (i in 0..<runCount) {
            val end = runEndsVector.getAsLong(i)
            check(end in prev + 1..Int.MAX_VALUE.toLong()) { "run end $end at run $i doesn't follow $prev" }
            prev = end
        }

        // `>=`, because the spec allows a logical length shorter than the runs covering it.
        check(prev >= valueCount) { "run ends cover $prev of $valueCount rows" }
    }

    override fun clear() {
        runEndsVector.clear()
        valuesVector.clear()
        valueCount = 0
        runIdxHint = 0
    }

    override fun close() {
        runEndsVector.close()
        valuesVector.close()
        valueCount = 0
        runIdxHint = 0
    }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) {
        val runIdxs = IntArray(sel?.size ?: valueCount) {
            if (mask == null || mask.isSet(it)) runIdx(if (sel == null) it else sel[it]) else 0
        }
        valuesVector.hashTo(out, al, hasher, runIdxs, mask)
    }
}

package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.BaseFixedWidthVector
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import org.apache.arrow.vector.types.TimeUnit
import xtdb.arrow.VectorType.Scalar
import xtdb.arrow.agg.GroupMapping
import xtdb.arrow.metadata.DoubleMinMax
import java.nio.ByteBuffer

internal fun TimeUnit.toLong(seconds: Long, nanos: Int): Long = when (this) {
    TimeUnit.SECOND -> seconds
    TimeUnit.MILLISECOND -> seconds * 1000 + nanos / 1_000_000
    TimeUnit.MICROSECOND -> seconds * 1_000_000 + nanos / 1000
    TimeUnit.NANOSECOND -> seconds * 1_000_000_000 + nanos
}

internal inline fun FixedWidthVector.minMaxOver(mask: Mask, minMax: DoubleMinMax, doubleAt: (idx: Int) -> Double) {
    val validity = validityBuffer
    val valueCount = valueCount

    for (w in 0 until ((valueCount + 63) ushr 6)) {
        val base = w shl 6
        val rows = -1L ushr (64 - minOf(64, valueCount - base))
        var liveWord = mask.wordOrAll(w) and (validity?.wordAt(w) ?: -1L) and rows

        if (liveWord == -1L) {
            for (idx in base until base + 64) minMax.applyMinMax(doubleAt(idx))
        } else {
            while (liveWord != 0L) {
                minMax.applyMinMax(doubleAt(base + liveWord.countTrailingZeroBits()))
                liveWord = liveWord and (liveWord - 1)
            }
        }
    }
}

sealed class FixedWidthVector : MonoVector() {

    protected abstract val al: BufferAllocator
    internal abstract val byteWidth: Int

    override val vectors: Iterable<Vector> = emptyList()
    override val monoType get() = Scalar(arrowType)

    internal abstract var validityBuffer: BitBuffer?
    internal abstract val dataBuffer: ExtensibleBuffer

    final override var nullable: Boolean
        get() = validityBuffer != null
        set(value) {
            if (value && validityBuffer == null)
                BitBuffer(al, valueCount).also { validityBuffer = it }.setOnes(0, valueCount)
        }

    final override fun isNull(idx: Int) = validityBuffer?.getBoolean(idx) == false

    final override fun valueReader(): RowValueReader = FixedWidthRows(this)

    override fun notNull(sel: IntArray?, mask: Mask): Mask = notNullBits(validityBuffer, valueCount, sel, mask)

    /**
     * Appends to [out] one slot per entry of [sel], or else per row, in order, holding the integer a scalar comparison reads for that row:
     * the value of an integer vector, the epoch day of a date.
     * A null row is a null slot, and so is a slot [mask] leaves out - whose row isn't read through the vector's getters.
     * A null slot's value is unspecified.
     * [out] is made nullable, whether or not any slot is null.
     *
     * @throws UnsupportedOperationException on the vectors without an integer reading.
     */
    open fun asLongsTo(out: LongVector, al: BufferAllocator, sel: IntArray?, mask: Mask?): Unit = unsupported("asLongsTo")

    /**
     * As [asLongsTo], holding the double a scalar comparison reads for the row: the value of an integer or floating-point vector, widened.
     *
     * @throws UnsupportedOperationException on the vectors without a double reading.
     */
    open fun asDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?): Unit = unsupported("asDoublesTo")

    /**
     * Appends to [out] one slot per entry of [sel], or else per row, in order, holding the double that [hashTo] hashes for that row.
     * A null row is a null slot, and so is a slot [mask] leaves out - whose row isn't read through the vector's getters.
     * A null slot's value is unspecified.
     * [out] is made nullable, whether or not any slot is null.
     *
     * @throws UnsupportedOperationException on the vectors that hash their raw bytes rather than a double.
     */
    abstract fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?)

    /**
     * Folds into [minMax], in row order, the double that this vector's column min/max metadata is taken over, for each non-null row that [mask] sets.
     * Rows past the end of [mask] are left out.
     *
     * @throws UnsupportedOperationException on the vectors with no min/max metadata.
     */
    abstract fun metaMinMax(mask: Mask, minMax: DoubleMinMax)

    final override fun countInto(outVec: LongVector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        val validity = validityBuffer
        for (i in 0 until mask.rowCount) {
            if (mask.isSet(i) && (validity == null || validity.getBoolean(if (sel == null) i else sel[i]))) {
                val groupIdx = groupMapping.getInt(i)
                outVec.setLong(groupIdx, outVec.getLong(groupIdx) + 1)
            }
        }
    }

    final override fun writeUndefined() {
        val idx = nextIdx()
        validityBuffer?.setBit(idx, 0)
        dataBuffer.setZero(idx.toLong() * byteWidth, byteWidth.toLong())
        valueCount = idx + 1
    }

    final override fun writeNull() {
        nullable = true
        writeUndefined()
    }

    protected fun setNotNull(idx: Int) {
        validityBuffer?.setBit(idx, 1)
    }

    protected fun nextIdx(): Int {
        val idx = valueCount
        ensureCapacity(idx + 1)
        return idx
    }

    protected fun writeNotNull(idx: Int) {
        validityBuffer?.setBit(idx, 1)
        valueCount = idx + 1
    }

    protected fun getByte0(idx: Int) =
        if (NULL_CHECKS && isNull(idx)) throw NullPointerException("null at index $idx")
        else dataBuffer.getByte(idx)

    protected fun writeByte0(value: Byte) {
        val idx = nextIdx()
        dataBuffer[idx] = value
        writeNotNull(idx)
    }

    protected fun getShort0(idx: Int) =
        if (NULL_CHECKS && isNull(idx)) throw NullPointerException("null at index $idx")
        else dataBuffer.getShort(idx)

    protected fun writeShort0(value: Short) {
        val idx = nextIdx()
        dataBuffer[idx] = value
        writeNotNull(idx)
    }

    protected fun getInt0(idx: Int) =
        if (NULL_CHECKS && isNull(idx)) throw NullPointerException("null at index $idx")
        else dataBuffer.getInt(idx)

    override fun ensureCapacity(valueCount: Int) {
        validityBuffer?.ensureCapacity(valueCount)
        dataBuffer.ensureCapacity(valueCount.toLong() * byteWidth)
    }

    override fun setNull(idx: Int) {
        validityBuffer?.setBit(idx, 0)
    }

    protected fun setByte0(idx: Int, v: Byte) {
        setNotNull(idx)
        dataBuffer[idx] = v
    }

    protected fun setShort0(idx: Int, v: Short) {
        setNotNull(idx)
        dataBuffer[idx] = v
    }

    protected fun setInt0(idx: Int, v: Int) {
        setNotNull(idx)
        dataBuffer[idx] = v
    }

    protected fun setLong0(idx: Int, v: Long) {
        setNotNull(idx)
        dataBuffer[idx] = v
    }

    protected fun setFloat0(idx: Int, v: Float) {
        setNotNull(idx)
        dataBuffer[idx] = v
    }

    protected fun setDouble0(idx: Int, v: Double) {
        setNotNull(idx)
        dataBuffer[idx] = v
    }

    protected fun writeInt0(value: Int) {
        val idx = nextIdx()
        dataBuffer[idx] = value
        writeNotNull(idx)
    }

    protected fun getLong0(idx: Int) =
        if (NULL_CHECKS && isNull(idx)) throw NullPointerException("null at index $idx")
        else dataBuffer.getLong(idx)

    protected fun writeLong0(value: Long) {
        val idx = nextIdx()
        dataBuffer[idx] = value
        writeNotNull(idx)
    }

    protected fun getFloat0(idx: Int) =
        if (NULL_CHECKS && isNull(idx)) throw NullPointerException("null at index $idx")
        else dataBuffer.getFloat(idx)

    protected fun getDouble0(idx: Int) =
        if (NULL_CHECKS && isNull(idx)) throw NullPointerException("null at index $idx")
        else dataBuffer.getDouble(idx)

    protected fun writeDouble0(value: Double) {
        val idx = nextIdx()
        dataBuffer[idx] = value
        writeNotNull(idx)
    }

    protected fun getBytes0(idx: Int) = dataBuffer.getBytes(idx * byteWidth, byteWidth)

    protected fun getByteArray(idx: Int): ByteArray {
        val buf = getBytes0(idx)
        return ByteArray(buf.remaining()).also { buf.duplicate().get(it) }
    }

    protected fun writeBytes0(v: ByteBuffer) {
        val idx = nextIdx()
        dataBuffer.setBytes(idx.toLong() * byteWidth, v)
        writeNotNull(idx)
    }

    override fun getPointer(idx: Int, reuse: ArrowBufPointer) =
        dataBuffer.getPointer(idx * byteWidth, byteWidth, reuse)

    override fun rowCopier0(src: VectorReader): RowCopier {
        nullable = nullable || src.nullable

        check(src is FixedWidthVector)
        check(src.byteWidth == byteWidth)

        return object : RowCopier {
            // duplicated here because accessing in the outer class was non-negligible in the profiler
            private val srcValidity = src.validityBuffer
            private val srcData = src.dataBuffer
            private val destValidity = this@FixedWidthVector.validityBuffer
            private val destData = this@FixedWidthVector.dataBuffer
            private val byteWidth = this@FixedWidthVector.byteWidth

            private fun copyBytes(destIdx: Int, srcIdx: Int, len: Int) {
                destData.setBytes(
                    destIdx.toLong() * byteWidth,
                    srcData, srcIdx.toLong() * byteWidth, len.toLong() * byteWidth
                )
            }

            override fun copyRow(srcIdx: Int) {
                val destIdx = valueCount
                ensureCapacity(destIdx + 1)
                destValidity?.setBit(destIdx, if (srcValidity?.getBoolean(srcIdx) == false) 0 else 1)
                copyBytes(destIdx, srcIdx, 1)
                valueCount = destIdx + 1
            }

            override fun copyRows(sel: IntArray) {
                val destStart = valueCount
                ensureCapacity(destStart + sel.size)
                destValidity?.setBits(destStart, srcValidity, sel)
                destData.gather(destStart, srcData, sel, byteWidth)
                valueCount = destStart + sel.size
            }

            override fun copyRange(startIdx: Int, len: Int) {
                val destStart = valueCount
                ensureCapacity(destStart + len)
                destValidity?.setBits(destStart, srcValidity, startIdx, len)
                copyBytes(destStart, startIdx, len)
                valueCount = destStart + len
            }
        }
    }

    final override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), if (nullable) -1 else 0))
        if (nullable) validityBuffer?.unloadBuffer(buffers, valueCount) else buffers.add(al.empty)
        dataBuffer.unloadBuffer(buffers, valueCount.toLong() * byteWidth)
    }

    @InternalApi
    final override fun write(out: PageOutput, startIdx: Int, len: Int) {
        out.writeNode(len, if (nullable) -1 else 0)
        if (nullable) validityBuffer?.writePage(out, startIdx, len) else out.writeEmptyBuffer()
        dataBuffer.writePage(out, startIdx.toLong() * byteWidth, len.toLong() * byteWidth)
    }

    final override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: throw IllegalStateException("missing node")
        valueCount = node.length

        val validityBuf = buffers.removeFirstOrNull() ?: throw IllegalStateException("missing validity buffer")
        validityBuffer?.loadBuffer(validityBuf, valueCount)
        dataBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing data buffer"))
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is BaseFixedWidthVector)
        validityBuffer?.loadBuffer(vec.validityBuffer, vec.valueCount)
        dataBuffer.loadBuffer(vec.dataBuffer)

        valueCount = vec.valueCount
    }

    final override fun clear() {
        validityBuffer?.clear()
        dataBuffer.clear()
        valueCount = 0
    }

    final override fun close() {
        validityBuffer?.close()
        dataBuffer.close()
    }
}

private class FixedWidthRows(private val vec: FixedWidthVector) :
    ValidityWordRows(vec.valueCount) {

    private val data = vec.dataBuffer
    override val validity get() = vec.validityBuffer

    private fun rawPos(): Int {
        if (NULL_CHECKS && isNull) throw NullPointerException("null at index $pos")
        return pos
    }

    override val leg get() = vec.getLeg(pos)

    override fun readBoolean() = vec.getBoolean(pos)
    override fun readByte() = data.getByte(rawPos())
    override fun readShort() = data.getShort(rawPos())
    override fun readInt() = data.getInt(rawPos())
    override fun readLong() = data.getLong(rawPos())
    override fun readFloat() = data.getFloat(rawPos())
    override fun readDouble() = data.getDouble(rawPos())
    override fun readAsLong() = vec.getAsLong(pos)
    override fun readAsDouble() = vec.getAsDouble(pos)
    override fun readBytes() = vec.getBytes(pos)
    override fun readObject(keyFn: IKeyFn<*>) = vec.getObject(pos, keyFn)
}

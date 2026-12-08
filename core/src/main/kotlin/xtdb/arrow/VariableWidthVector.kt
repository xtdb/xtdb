package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.BaseVariableWidthVector
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Scalar
import java.nio.ByteBuffer

sealed class VariableWidthVector : MonoVector() {

    internal companion object {
        const val MAX_DATA_BYTES = Int.MAX_VALUE.toLong()
    }

    override val vectors: Iterable<Vector> = emptyList()
    override val monoType get() = Scalar(arrowType)

    internal abstract val al: BufferAllocator
    internal abstract var validityBuffer: BitBuffer?
    internal abstract val offsetBuffer: ExtensibleBuffer
    internal abstract val dataBuffer: ExtensibleBuffer

    override var nullable: Boolean
        get() = validityBuffer != null
        set(value) {
            if (value && validityBuffer == null)
                BitBuffer(al, valueCount).also { validityBuffer = it }.setOnes(0, valueCount)
        }

    override fun isNull(idx: Int) = nullable && !validityBuffer!!.getBoolean(idx)

    final override fun valueReader(): RowValueReader = VariableWidthRows(this)

    override fun ensureCapacity(valueCount: Int) {
        validityBuffer?.ensureCapacity(valueCount)
        offsetBuffer.ensureCapacity((valueCount + 1L) * Int.SIZE_BYTES)
    }

    private fun endOffset() = if (valueCount == 0) 0 else offsetBuffer.getInt(valueCount)

    private inline fun appendValue(len: Int, validBit: Int, setData: (startByte: Long) -> Unit) {
        val idx = valueCount
        val start = endOffset()
        dataBuffer.ensureCapacity(start.toLong() + len)
        offsetBuffer.ensureCapacity((idx + 2L) * Int.SIZE_BYTES)
        validityBuffer?.ensureCapacity(idx + 1)

        setData(start.toLong())
        if (idx == 0) offsetBuffer[0] = 0
        offsetBuffer[idx + 1] = start + len
        validityBuffer?.setBit(idx, validBit)
        valueCount = idx + 1
    }

    override fun writeUndefined() = appendValue(0, 0) {}

    override fun getBytes(idx: Int): ByteBuffer {
        val start = offsetBuffer.getInt(idx)
        val end = offsetBuffer.getInt(idx + 1)
        return dataBuffer.getBytes(start, end - start)
    }

    override fun writeBytes(v: ByteBuffer) = appendValue(v.remaining(), 1) { dataBuffer.setBytes(it, v) }

    override fun writeBytes(v: ByteArray) = appendValue(v.size, 1) { dataBuffer.setBytes(it, v) }

    override fun writeValue0(v: ValueReader) = writeBytes(v.readBytes())

    override fun getPointer(idx: Int, reuse: ArrowBufPointer): ArrowBufPointer =
        offsetBuffer.getInt(idx).let { start ->
            dataBuffer.getPointer(start, offsetBuffer.getInt(idx + 1) - start, reuse)
        }

    internal fun bytesEqual(idx: Int, other: VariableWidthVector, otherIdx: Int): Boolean {
        val start = offsetBuffer.getInt(idx)
        val otherStart = other.offsetBuffer.getInt(otherIdx)
        return dataBuffer.bytesEqual(
            start, offsetBuffer.getInt(idx + 1) - start,
            other.dataBuffer, otherStart, other.offsetBuffer.getInt(otherIdx + 1) - otherStart
        )
    }

    protected fun getByteArray(idx: Int): ByteArray {
        val buf = getBytes(idx)
        return ByteArray(buf.remaining()).also { buf.duplicate().get(it) }
    }

    override fun rowCopier0(src: VectorReader): RowCopier {
        check(src is VariableWidthVector)
        nullable = nullable || src.nullable

        return object : RowCopier {
            // duplicated here because accessing in the outer class was non-negligible in the profiler
            private val srcValidity = src.validityBuffer
            private val srcOffset = src.offsetBuffer
            private val srcData = src.dataBuffer
            private val destValidity = this@VariableWidthVector.validityBuffer
            private val destOffset = this@VariableWidthVector.offsetBuffer
            private val destData = this@VariableWidthVector.dataBuffer

            private fun ensureRoomFor(len: Int, dataBytes: Long) {
                destValidity?.ensureCapacity(valueCount + len)
                destOffset.ensureCapacity((valueCount + len + 1L) * Int.SIZE_BYTES)
                destData.ensureCapacity(endOffset() + dataBytes)
            }

            private fun copyValues(startIdx: Int, len: Int) {
                val destIdx = valueCount
                if (destIdx == 0) destOffset[0] = 0

                val srcStartOffset = srcOffset.getInt(startIdx)
                val srcEndOffset = srcOffset.getInt(startIdx + len)
                val destStartOffset = destOffset.getInt(destIdx)
                val offsetDelta = destStartOffset - srcStartOffset

                repeat(len) {
                    destOffset[destIdx + it + 1] = srcOffset.getInt(startIdx + it + 1) + offsetDelta
                }

                val dataLen = srcEndOffset - srcStartOffset
                destData.setBytes(destStartOffset.toLong(), srcData, srcStartOffset.toLong(), dataLen.toLong())

                valueCount = destIdx + len
            }

            override fun copyRow(srcIdx: Int) {
                ensureRoomFor(1, (srcOffset.getInt(srcIdx + 1) - srcOffset.getInt(srcIdx)).toLong())
                destValidity?.setBits(valueCount, srcValidity, srcIdx, 1)

                copyValues(srcIdx, 1)
            }

            override fun copyRows(sel: IntArray) {
                var totalDataBytes = 0L
                for (srcIdx in sel) {
                    val startOffset = srcOffset.getInt(srcIdx)
                    val endOffset = srcOffset.getInt(srcIdx + 1)
                    totalDataBytes += endOffset - startOffset
                }

                ensureRoomFor(sel.size, totalDataBytes)

                destValidity?.setBits(valueCount, srcValidity, sel)

                for (srcIdx in sel)
                    copyValues(srcIdx, 1)
            }

            override fun copyRange(startIdx: Int, len: Int) {
                if (len <= 0) return

                val totalDataBytes = (srcOffset.getInt(startIdx + len) - srcOffset.getInt(startIdx)).toLong()

                ensureRoomFor(len, totalDataBytes)

                destValidity?.setBits(valueCount, srcValidity, startIdx, len)

                copyValues(startIdx, len)
            }
        }
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), if (nullable) -1 else 0))
        if (nullable) validityBuffer?.unloadBuffer(buffers, valueCount) else buffers.add(al.empty)
        offsetBuffer.unloadBuffer(buffers, if (valueCount == 0) 0 else (valueCount + 1L) * Int.SIZE_BYTES)
        dataBuffer.unloadBuffer(buffers, endOffset().toLong())
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        out.writeNode(len, if (nullable) -1 else 0)
        if (nullable) validityBuffer?.writePage(out, startIdx, len) else out.writeEmptyBuffer()

        if (valueCount == 0) {
            // nothing has been written, so there isn't even the leading zero offset to rebase from
            out.writeEmptyBuffer()
            out.writeEmptyBuffer()
        } else {
            val dataStart = offsetBuffer.getInt(startIdx)
            val dataLen = offsetBuffer.getInt(startIdx + len) - dataStart
            offsetBuffer.writeRebasedOffsets(out, startIdx, len)
            dataBuffer.writePage(out, dataStart.toLong(), dataLen.toLong())
        }
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: error("missing node")
        valueCount = node.length

        val validityBuf = buffers.removeFirstOrNull() ?: error("missing validity buffer")
        validityBuffer?.loadBuffer(validityBuf, valueCount)
        offsetBuffer.loadBuffer(buffers.removeFirstOrNull() ?: error("missing offset buffer"))
        dataBuffer.loadBuffer(buffers.removeFirstOrNull() ?: error("missing data buffer"))
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is BaseVariableWidthVector)

        validityBuffer?.loadBuffer(vec.validityBuffer, vec.valueCount)
        offsetBuffer.loadBuffer(vec.offsetBuffer)
        dataBuffer.loadBuffer(vec.dataBuffer)

        valueCount = vec.valueCount
    }

    override fun clear() {
        validityBuffer?.clear()
        offsetBuffer.clear()
        dataBuffer.clear()
        valueCount = 0
    }

    override fun compare(op: CmpOp, rhs: ByteArray, mask: Mask): Mask? {
        fun eq(idx: Int): Boolean {
            val start = offsetBuffer.getInt(idx)
            return dataBuffer.bytesEqual(start, offsetBuffer.getInt(idx + 1) - start, rhs)
        }

        return when (op) {
            CmpOp.EQ -> evalWords(validityBuffer, valueCount, mask) { eq(it) }
            CmpOp.NEQ -> evalWords(validityBuffer, valueCount, mask) { !eq(it) }
            CmpOp.LT, CmpOp.LTE, CmpOp.GT, CmpOp.GTE -> null
        }
    }

    override fun notNull(mask: Mask) = notNullBits(validityBuffer, valueCount, mask)

    override fun close() {
        validityBuffer?.close()
        offsetBuffer.close()
        dataBuffer.close()
    }
}

private class VariableWidthRows(private val vec: VariableWidthVector) :
    ValidityWordRows(vec.valueCount) {

    private val offsets = vec.offsetBuffer
    private val data = vec.dataBuffer
    override val validity get() = vec.validityBuffer

    private var boundsPos = Int.MIN_VALUE
    private var start = 0
    private var end = 0

    private fun loadBounds() {
        val pos = pos
        if (pos == boundsPos) return
        start = if (pos == boundsPos + 1) end else offsets.getInt(pos)
        end = offsets.getInt(pos + 1)
        boundsPos = pos
    }

    override fun onSeek() {
        boundsPos = Int.MIN_VALUE
    }

    override val leg get() = vec.getLeg(pos)

    override fun readBytes(): ByteBuffer {
        loadBounds()
        return data.getBytes(start, end - start)
    }

    override fun readObject(keyFn: IKeyFn<*>) = vec.getObject(pos, keyFn)
}

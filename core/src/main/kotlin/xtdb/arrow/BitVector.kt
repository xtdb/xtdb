package xtdb.arrow

import java.time.ZoneId
import java.util.function.IntBinaryOperator
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.BOOL
import xtdb.hash.writeHashes
import xtdb.util.Hasher
import org.apache.arrow.vector.BitVector as ArrowBitVector
import org.apache.arrow.vector.types.pojo.ArrowType.Bool.INSTANCE as BIT_TYPE

class BitVector private constructor(
    private val al: BufferAllocator,
    override var valueCount: Int,
    private var validityBuffer: BitBuffer?, private val dataBuffer: BitBuffer
) : MonoVector() {

    constructor(
        al: BufferAllocator, nullable: Boolean
    ) : this(al, 0, if (nullable) BitBuffer(al) else null, BitBuffer(al))

    override var nullable: Boolean
        get() = validityBuffer != null
        set(value) {
            if (value && validityBuffer == null)
                BitBuffer(al, valueCount).also { validityBuffer = it }.setOnes(0, valueCount)
        }

    override val arrowType: ArrowType = BIT_TYPE
    override val monoType = BOOL
    override val vectors: Iterable<Vector> = emptyList()

    override fun ensureCapacity(valueCount: Int) {
        validityBuffer?.ensureCapacity(valueCount)
        dataBuffer.ensureCapacity(valueCount)
    }

    override fun isNull(idx: Int) = nullable && validityBuffer?.getBoolean(idx) == false

    override fun writeUndefined() {
        val idx = valueCount
        ensureCapacity(idx + 1)
        validityBuffer?.setBit(idx, 0)
        dataBuffer.setBit(idx, 0)
        valueCount = idx + 1
    }

    override fun setNull(idx: Int) {
        validityBuffer?.setBit(idx, 0)
    }

    override fun writeNull() {
        nullable = true
        writeUndefined()
    }

    override fun getBoolean(idx: Int) =
        if (NULL_CHECKS && isNull(idx)) throw NullPointerException("null at index $idx") else dataBuffer.getBoolean(idx)

    override fun setBoolean(idx: Int, v: Boolean) {
        validityBuffer?.setBit(idx, 1)
        dataBuffer.setBit(idx, if (v) 1 else 0)
    }

    override fun writeBoolean(v: Boolean) {
        val idx = valueCount
        ensureCapacity(idx + 1)
        validityBuffer?.setBit(idx, 1)
        dataBuffer.setBit(idx, if (v) 1 else 0)
        valueCount = idx + 1
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getBoolean(idx)

    override fun writeObject0(value: Any) {
        if (value is Boolean) writeBoolean(value) else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeBoolean(v.readBoolean())

    override fun rowCopier0(src: VectorReader): RowCopier {
        check(src is BitVector)
        val srcNullable = src.nullable

        return RowCopier { srcIdx ->
            if (srcNullable && !nullable) nullable = true
            if (src.isNull(srcIdx)) writeNull() else writeBoolean(src.getBoolean(srcIdx))
        }
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), if (nullable) -1 else 0))
        if (nullable) {
            validityBuffer?.unloadBuffer(buffers, valueCount)
        } else {
            buffers.add(al.empty)
        }
        dataBuffer.unloadBuffer(buffers, valueCount)
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        out.writeNode(len, if (nullable) -1 else 0)
        if (nullable) validityBuffer?.writePage(out, startIdx, len) else out.writeEmptyBuffer()
        dataBuffer.writePage(out, startIdx, len)
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: error("missing node")
        valueCount = node.length

        val validityBuf = buffers.removeFirstOrNull() ?: error("missing validity buffer")
        validityBuffer?.loadBuffer(validityBuf, valueCount)
        dataBuffer.loadBuffer(buffers.removeFirstOrNull() ?: error("missing data buffer"), valueCount)
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowBitVector)
        validityBuffer?.loadBuffer(vec.validityBuffer, vec.valueCount)
        dataBuffer.loadBuffer(vec.dataBuffer, vec.valueCount)

        valueCount = vec.valueCount
    }

    override fun clear() {
        validityBuffer?.clear()
        dataBuffer.clear()
        valueCount = 0
    }

    override fun close() {
        validityBuffer?.close()
        dataBuffer.close()
    }

    override fun openSlice(al: BufferAllocator) =
        BitVector(al, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        if (sel == null) out.writeHashes(validityBuffer, valueCount, mask) { if (getBoolean(it)) 17 else 19 }
        else out.writeHashes(validityBuffer, sel, mask) { if (getBoolean(it)) 17 else 19 }

    override fun boolAggInto(outVec: BitVector, groups: VectorReader, sel: IntArray?, mask: Mask, op: BoolOp) {
        mask.forEachLiveRow(validityBuffer, sel) { i, idx ->
            val groupIdx = groups.getInt(i)
            val v = getBoolean(idx)
            if (outVec.isNull(groupIdx) || v == op.absorbing) outVec.setBoolean(groupIdx, v)
        }
    }

    override fun equiRows(other: Vector, zone: ZoneId) = if (other is BitVector) IntBinaryOperator { l, r -> b3(getBoolean(l) == other.getBoolean(r)) } else null
    override fun compareRows(other: Vector, zone: ZoneId) = if (other is BitVector) IntBinaryOperator { l, r -> getBoolean(l).compareTo(other.getBoolean(r)) } else null
}
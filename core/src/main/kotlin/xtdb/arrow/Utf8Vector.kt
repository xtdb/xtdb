package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.hash.variableWidthHashes
import xtdb.util.Hasher
import java.nio.ByteBuffer

class Utf8Vector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?,
    override val offsetBuffer: ExtensibleBuffer,
    override val dataBuffer: ExtensibleBuffer
) : VariableWidthVector() {

    constructor(al: BufferAllocator, nullable: Boolean) :
            this(al, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al), ExtensibleBuffer.withMaxCapacity(al, MAX_DATA_BYTES))

    override val arrowType: ArrowType = UTF8_TYPE

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): String = getByteArray(idx).toString(Charsets.UTF_8)

    override fun writeObject0(value: Any) = when {
        value is String -> writeBytes(ByteBuffer.wrap(value.toByteArray()))
        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun openSlice(al: BufferAllocator) =
        Utf8Vector(
            al, valueCount,
            validityBuffer?.openSlice(al), offsetBuffer.openSlice(al), dataBuffer.openSlice(al)
        )

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.variableWidthHashes(out, sel, mask, hasher)

    override fun equiRows(other: Vector, zone: ZoneId) = if (other.isBytes) equiBytes(this, other) else null
    override fun compareRows(other: Vector, zone: ZoneId) = if (other is Utf8Vector) compareBytes(this, other) else null
}

package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.TimeUnit.*
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.hash.rawBytesHashes
import xtdb.time.MICRO_HZ
import xtdb.time.MILLI_HZ
import xtdb.time.NANO_HZ
import xtdb.util.Hasher
import java.time.LocalTime

internal fun TimeUnit.toInt(value: LocalTime) = when (this) {
    SECOND, MILLISECOND -> toLong(value.toSecondOfDay().toLong(), value.nano).toInt()
    else -> throw UnsupportedOperationException("can't convert to int: $this")
}

internal fun TimeUnit.toLocalTime(value: Int): LocalTime = when (this) {
    SECOND -> LocalTime.ofSecondOfDay(value.toLong())
    MILLISECOND -> LocalTime.ofNanoOfDay(value.toLong() * 1000_000)
    else -> throw UnsupportedOperationException("can't convert from int: $this")
}

internal fun TimeUnit.toLocalTime(value: Long): LocalTime = when (this) {
    SECOND, MILLISECOND -> toLocalTime(value.toInt())
    MICROSECOND -> LocalTime.ofNanoOfDay(value * 1000)
    NANOSECOND -> LocalTime.ofNanoOfDay(value)
}

class Time32Vector private constructor(
    override val al: BufferAllocator,
    val unit: TimeUnit,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer,
    override var valueCount: Int
) : FixedWidthVector() {

    override val arrowType = ArrowType.Time(unit, Int.SIZE_BITS)
    override val byteWidth = Int.SIZE_BYTES

    constructor(al: BufferAllocator, nullable: Boolean, unit: TimeUnit)
            : this(al, unit, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al), 0)

    override fun getInt(idx: Int) = getInt0(idx)
    override fun writeInt(v: Int) = writeInt0(v)
    override fun setInt(idx: Int, v: Int) = setInt0(idx, v)

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) {
        when (outVec) {
            is Time32Vector -> {
                val factor = unit.factorTo(outVec.unit)
                minMaxIntsInto(outVec, groups, sel, mask, minMax) { getInt(it).toLong().scaledBy(factor) }
            }

            is Time64Vector -> {
                val factor = unit.factorTo(outVec.unit)
                minMaxLongsInto(outVec, groups, sel, mask, minMax) { getInt(it).toLong().scaledBy(factor) }
            }

            else -> super.minMaxInto(outVec, groups, sel, mask, minMax)
        }
    }

    override fun writeLong(v: Long) = writeInt(v.toInt())

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = unit.toLocalTime(getInt(idx))

    override fun writeObject0(value: Any) {
        if (value is LocalTime) writeInt(unit.toInt(value))
        else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeInt(v.readInt())

    fun getMetaDouble(idx: Int) = when(unit) {
        SECOND -> getInt(idx).toDouble()
        MILLISECOND -> getInt(idx) / (MILLI_HZ.toDouble())
        else -> error("invalid unit")
    }

    override fun openSlice(al: BufferAllocator) =
        Time32Vector(al, unit, validityBuffer?.openSlice(al), dataBuffer.openSlice(al), valueCount)

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.rawBytesHashes(out, sel, mask, hasher)

    override fun equiRows(other: Vector, zone: ZoneId) = compareTimeRows(this, other)?.asEqui()
    override fun compareRows(other: Vector, zone: ZoneId) = compareTimeRows(this, other)
}

class Time64Vector private constructor(
    override val al: BufferAllocator,
    internal val unit: TimeUnit,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer,
    override var valueCount: Int
) : FixedWidthVector() {

    override val arrowType = ArrowType.Time(unit, Long.SIZE_BITS)
    override val byteWidth = Long.SIZE_BYTES

    constructor(al: BufferAllocator, nullable: Boolean, unit: TimeUnit)
            : this(al, unit, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al), 0)

    override fun getLong(idx: Int) = getLong0(idx)
    override fun writeLong(v: Long) = writeLong0(v)
    override fun setLong(idx: Int, v: Long) = setLong0(idx, v)

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) {
        when (outVec) {
            is Time64Vector -> {
                val factor = unit.factorTo(outVec.unit)
                minMaxLongsInto(outVec, groups, sel, mask, minMax) { getLong(it).scaledBy(factor) }
            }

            else -> super.minMaxInto(outVec, groups, sel, mask, minMax)
        }
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = unit.toLocalTime(getLong(idx))

    override fun writeObject0(value: Any) {
        if (value is LocalTime) writeLong(unit.toLong(value.toSecondOfDay().toLong(), value.nano))
        else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeLong(v.readLong())

    fun getMetaDouble(idx: Int) =
        getLong(idx) / when (unit) {
            MICROSECOND -> MICRO_HZ
            NANOSECOND -> NANO_HZ
            else -> error("unsupported unit")
        }.toDouble()

    override fun openSlice(al: BufferAllocator) =
        Time64Vector(al, unit, validityBuffer?.openSlice(al), dataBuffer.openSlice(al), valueCount)

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.rawBytesHashes(out, sel, mask, hasher)

    override fun equiRows(other: Vector, zone: ZoneId) = compareTimeRows(this, other)?.asEqui()
    override fun compareRows(other: Vector, zone: ZoneId) = compareTimeRows(this, other)
}

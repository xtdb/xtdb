package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.TimeUnit.*
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.hash.doubleHashes
import xtdb.time.MICRO_HZ
import xtdb.time.MILLI_HZ
import xtdb.time.NANO_HZ
import xtdb.util.Hasher
import java.time.*
import java.time.ZoneOffset.UTC
import java.time.temporal.ChronoUnit
import java.util.*

private fun TimeUnit.toInstant(value: Long) = when (this) {
    SECOND -> Instant.ofEpochSecond(value)
    MILLISECOND -> Instant.ofEpochMilli(value)
    MICROSECOND -> Instant.EPOCH.plus(value, ChronoUnit.MICROS)
    NANOSECOND -> Instant.EPOCH.plusNanos(value)
}

class TimestampLocalVector private constructor(
    override val al: BufferAllocator,
    val unit: TimeUnit = MICROSECOND,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer,
    override var valueCount: Int
) : FixedWidthVector() {

    override val arrowType = ArrowType.Timestamp(unit, null)
    override val byteWidth = Long.SIZE_BYTES

    constructor(al: BufferAllocator, nullable: Boolean, unit: TimeUnit) :
            this(al, unit, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al), 0)

    override fun getLong(idx: Int) = getLong0(idx)
    override fun writeLong(v: Long) = writeLong0(v)
    override fun setLong(idx: Int, v: Long) = setLong0(idx, v)

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) {
        when (outVec) {
            is TimestampLocalVector -> {
                val factor = unit.factorTo(outVec.unit)
                minMaxLongsInto(outVec, groups, sel, mask, minMax) { getLong(it).scaledBy(factor) }
            }

            else -> super.minMaxInto(outVec, groups, sel, mask, minMax)
        }
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): LocalDateTime =
        LocalDateTime.ofInstant(unit.toInstant(getLong(idx)), UTC)

    override fun writeObject0(value: Any) = writeLong(
        when (value) {
            is LocalDateTime -> unit.toLong(value.toEpochSecond(UTC), value.nano)
            else -> throw InvalidWriteObjectException(this, value)
        }
    )

    override fun writeValue0(v: ValueReader) = writeLong(v.readLong())

    fun getMetaDouble(idx: Int) =
        when (unit) {
            SECOND -> getLong(idx).toDouble()
            MILLISECOND -> getLong(idx) / MILLI_HZ.toDouble()
            MICROSECOND -> getLong(idx) / MICRO_HZ.toDouble()
            NANOSECOND -> getLong(idx) / NANO_HZ.toDouble()
        }

    override fun openSlice(al: BufferAllocator) =
        TimestampLocalVector(al, unit, validityBuffer?.openSlice(al), dataBuffer.openSlice(al), valueCount)

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.doubleHashes(out, sel, mask, hasher) { getMetaDouble(it) }

    override fun equiRows(other: Vector, zone: ZoneId) = compareDateTimeRows(this, other, zone)?.asEqui()
    override fun compareRows(other: Vector, zone: ZoneId) = compareDateTimeRows(this, other, zone)
}

class TimestampTzVector private constructor(
    override val al: BufferAllocator,
    val unit: TimeUnit = MICROSECOND, val zone: ZoneId = UTC,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer,
    override var valueCount: Int
) : FixedWidthVector() {

    override val arrowType = ArrowType.Timestamp(unit, zone.toString())
    override val byteWidth = Long.SIZE_BYTES

    constructor(al: BufferAllocator, nullable: Boolean, unit: TimeUnit, zone: ZoneId)
            : this(al, unit, zone, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al), 0)

    override fun getLong(idx: Int) = getLong0(idx)
    override fun writeLong(v: Long) = writeLong0(v)
    override fun setLong(idx: Int, v: Long) = setLong0(idx, v)

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) {
        when (outVec) {
            is TimestampTzVector -> {
                val factor = unit.factorTo(outVec.unit)
                minMaxLongsInto(outVec, groups, sel, mask, minMax) { getLong(it).scaledBy(factor) }
            }

            else -> super.minMaxInto(outVec, groups, sel, mask, minMax)
        }
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): ZonedDateTime =
        ZonedDateTime.ofInstant(unit.toInstant(getLong(idx)), zone)

    // False positive in Kotlin 2.2.0: bug KT-78352
    @Suppress("IDENTITY_SENSITIVE_OPERATIONS_WITH_VALUE_TYPE")
    override fun writeObject0(value: Any): Unit =
        when (value) {
            is Instant -> value
            is ZonedDateTime ->
                if (value.zone == zone) value.toInstant()
                else throw InvalidWriteObjectException(this, value)

            is OffsetDateTime ->
                if (value.offset == zone) value.toInstant()
                else throw InvalidWriteObjectException(this, value)

            is Date -> value.toInstant()
            else -> throw InvalidWriteObjectException(this, value)
        }.let {
            writeLong(unit.toLong(it.epochSecond, it.nano))
        }

    override fun writeValue0(v: ValueReader) = writeLong(v.readLong())

    fun getMetaDouble(idx: Int) =
        when (unit) {
            SECOND -> getLong(idx).toDouble()
            MILLISECOND -> getLong(idx) / MILLI_HZ.toDouble()
            MICROSECOND -> getLong(idx) / MICRO_HZ.toDouble()
            NANOSECOND -> getLong(idx) / NANO_HZ.toDouble()
        }

    override fun openSlice(al: BufferAllocator) =
        TimestampTzVector(
            al, unit, zone, validityBuffer?.openSlice(al),
            dataBuffer.openSlice(al), valueCount
        )

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.doubleHashes(out, sel, mask, hasher) { getMetaDouble(it) }

    override fun equiRows(other: Vector, zone: ZoneId) = compareDateTimeRows(this, other, zone)?.asEqui()
    override fun compareRows(other: Vector, zone: ZoneId) = compareDateTimeRows(this, other, zone)
}
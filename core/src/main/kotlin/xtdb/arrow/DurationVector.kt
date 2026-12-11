package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.TimeUnit.*
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.hash.doublesTo
import xtdb.hash.hashViaDoubles
import xtdb.time.MICRO_HZ
import xtdb.time.MILLI_HZ
import xtdb.time.NANO_HZ
import xtdb.time.hz
import xtdb.util.Hasher
import java.time.Duration
import java.time.temporal.ChronoUnit

internal fun TimeUnit.toDuration(value: Long): Duration = when (this) {
    SECOND -> Duration.ofSeconds(value)
    MILLISECOND -> Duration.ofMillis(value)
    MICROSECOND -> Duration.of(value, ChronoUnit.MICROS)
    NANOSECOND -> Duration.ofNanos(value)
}

class DurationVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    val unit: TimeUnit = MICROSECOND,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : FixedWidthVector() {

    override val byteWidth = Long.SIZE_BYTES
    override val arrowType = ArrowType.Duration(unit)

    constructor(
        al: BufferAllocator, nullable: Boolean, unit: TimeUnit
    ) : this(al, 0, unit, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al))

    override fun getLong(idx: Int) = getLong0(idx)
    override fun writeLong(v: Long) = writeLong0(v)
    override fun setLong(idx: Int, v: Long) = setLong0(idx, v)

    fun increment(idx: Int, v: Long) {
        setLong(idx, if (isNull(idx)) v else getLong(idx) + v)
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = unit.toDuration(getLong(idx))

    override fun writeObject0(value: Any) = when (value) {
        is Duration -> writeLong(unit.toLong(value.seconds, value.nano))
        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeLong(v.readLong())

    override fun divideInto(divisorVec: Vector, outVec: Vector): Vector {
        check(divisorVec is IntegerVector) { "Cannot divide DurationVector by ${divisorVec.arrowType}" }
        check(outVec is DurationVector) { "Cannot divide DurationVector into ${outVec.arrowType}" }

        repeat(valueCount) { idx ->
            if (isNull(idx) || divisorVec.isNull(idx)) {
                outVec.writeNull()
            } else {
                val dividend = getLong(idx)
                val divisor = divisorVec.getAsLong(idx)
                if (divisor == 0L) outVec.writeNull() else outVec.writeLong(dividend / divisor)
            }
        }

        return outVec
    }

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        check(outVec is DurationVector) { "Cannot sum DurationVector into ${outVec.arrowType}" }
        check(outVec.unit >= unit) {
            "Cannot sum DurationVector with unit $unit into DurationVector with unit ${outVec.unit}"
        }

        val multiplier = outVec.unit.hz / unit.hz

        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            if (!isNull(idx)) outVec.increment(groupMapping.getInt(i), getLong(idx) * multiplier)
        }
    }

    fun getMetaDouble(idx: Int) =
        when (unit) {
            SECOND -> getLong(idx).toDouble()
            MILLISECOND -> getLong(idx) / MILLI_HZ.toDouble()
            MICROSECOND -> getLong(idx) / MICRO_HZ.toDouble()
            NANOSECOND -> getLong(idx) / NANO_HZ.toDouble()
        }

    override fun openSlice(al: BufferAllocator) =
        DurationVector(al, valueCount, unit, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        this.doublesTo(out, sel, mask) { getMetaDouble(it) }

    override fun metaMinMax(mask: Mask, minMax: DoubleMinMax) = minMaxOver(mask, minMax) { getMetaDouble(it) }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        hashViaDoubles(out, al, hasher, sel, mask)

    override fun equiRows(other: Vector, zone: ZoneId) = compareTimeRows(this, other)?.asEqui()
    override fun compareRows(other: Vector, zone: ZoneId) = compareTimeRows(this, other)
}
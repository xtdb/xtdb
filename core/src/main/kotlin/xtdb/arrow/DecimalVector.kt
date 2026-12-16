package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.ArrowType.Decimal
import xtdb.api.query.IKeyFn
import xtdb.api.query.IKeyFn.KeyFn.KEBAB_CASE_KEYWORD
import xtdb.arrow.VectorIndirection.Mask
import xtdb.api.error.Unsupported
import xtdb.hash.doubleHashes
import xtdb.util.Hasher
import java.math.BigDecimal

private const val DECIMAL_ERROR_KEY = "xtdb.error/decimal-error"

class DecimalVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer,
    private val decimalType: Decimal
) : NumericVector() {

    companion object {
        private val BIT_WIDTHS = setOf(32, 64, 128, 256)
    }

    val precision = decimalType.precision
    val scale = decimalType.scale
    val bitWidth = decimalType.bitWidth

    init {
        require(bitWidth in BIT_WIDTHS) { "Invalid bit width for DecimalVector: $bitWidth" }
    }

    constructor(al: BufferAllocator, nullable: Boolean, decimalType: Decimal)
            : this(al, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al), decimalType)

    override val byteWidth = (bitWidth / 8)

    override val arrowType: ArrowType = Decimal(precision, scale, bitWidth)

    fun getDecimal(idx: Int) = dataBuffer.readBigDecimal(idx, scale, byteWidth)

    override fun getAsFloat(idx: Int): Float = getDecimal(idx).toFloat()
    override fun getAsDouble(idx: Int): Double = getDecimal(idx).toDouble()

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) {
        when (outVec) {
            is DecimalVector -> minMaxDecimalsInto(outVec, groups, sel, mask, minMax) { getDecimal(it) }
            is FloatVector -> minMaxFloatsInto(outVec, groups, sel, mask, minMax) { getDecimal(it).toFloat() }
            is DoubleVector -> minMaxDoublesInto(outVec, groups, sel, mask, minMax) { getDecimal(it).toDouble() }
            else -> super.minMaxInto(outVec, groups, sel, mask, minMax)
        }
    }

    // a decimal compares exactly, which comparing its double wouldn't
    override fun compare(op: CmpOp, rhs: Long, mask: Mask): Mask? = null
    override fun compare(op: CmpOp, rhs: Double, mask: Mask): Mask? = null

    override fun setBigDecimal(idx: Int, v: BigDecimal) {
        setNotNull(idx)
        dataBuffer.setBigDecimal(idx, v, byteWidth)
    }

    fun increment(idx: Int, v: BigDecimal) = setBigDecimal(idx, if (isNull(idx)) v else getDecimal(idx).add(v))

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): BigDecimal = getDecimal(idx)

    override fun writeObject0(value: Any) {
        if (value is BigDecimal) {
            if (value.precision() > precision || value.scale() != scale) {
                throw InvalidWriteObjectException(this, value)
            }

            // HACK, we throw unsupported here, but it should likely be dealt with in the EE if an object doesn't fit
            val idx = nextIdx()
            try {
                dataBuffer.setBigDecimal(idx, value, byteWidth)
            } catch (e: UnsupportedOperationException) {
                throw Unsupported(e.message, DECIMAL_ERROR_KEY, cause = e)
            }
            writeNotNull(idx)
        } else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeObject(v.readObject())

    override fun sumInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask) {
        if (outVec !is DecimalVector) return super.sumInto(outVec, groups, sel, mask)

        mask.forEachLiveRow(validityBuffer, sel) { i, idx -> outVec.increment(groups.getInt(i), getDecimal(idx)) }
    }

    override fun openSlice(al: BufferAllocator) =
        DecimalVector(al, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al), decimalType)

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.doubleHashes(out, sel, mask, hasher) { getDecimal(it).toDouble() }

    override fun getAsBigDecimal(idx: Int): BigDecimal = getDecimal(idx)
}
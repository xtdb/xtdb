package xtdb.arrow

import java.time.ZoneId
import java.util.function.IntBinaryOperator
import org.apache.arrow.memory.BufferAllocator
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.Scalar
import xtdb.types.Oid
import xtdb.arrow.extensions.OidType

class OidVector(override val inner: IntVector) : ExtensionVector() {
    override val arrowType = OidType
    override val monoType = Scalar(arrowType)

    override fun getInt(idx: Int) = inner.getInt(idx)
    override fun writeInt(v: Int) = inner.writeInt(v)

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = Oid(inner.getInt(idx))

    override fun writeObject0(value: Any) = when (value) {
        is Oid -> inner.writeInt(value.oid)
        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun openSlice(al: BufferAllocator) = OidVector(inner.openSlice(al))

    override fun equiRows(other: Vector, zone: ZoneId) = when (other) {
        is OidVector -> IntBinaryOperator { l, r -> b3(getInt(l) == other.getInt(r)) }
        is LongVector -> IntBinaryOperator { l, r -> b3(Integer.toUnsignedLong(getInt(l)) == other.getLong(r)) }
        is IntegerVector -> IntBinaryOperator { l, r -> b3(getInt(l) == other.getAsLong(r).toInt()) }
        else -> null
    }

    override fun compareRows(other: Vector, zone: ZoneId) = when (other) {
        is OidVector -> IntBinaryOperator { l, r -> Integer.compareUnsigned(getInt(l), other.getInt(r)) }
        is LongVector -> IntBinaryOperator { l, r -> Integer.toUnsignedLong(getInt(l)).compareTo(other.getLong(r)) }
        is IntegerVector -> IntBinaryOperator { l, r -> Integer.compareUnsigned(getInt(l), other.getAsLong(r).toInt()) }
        else -> null
    }
}

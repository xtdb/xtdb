@file:OptIn(InternalApi::class)

package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.VarCharVector
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.Scalar
import xtdb.arrow.extensions.UriType
import xtdb.arrow.extensions.XtExtensionVector
import xtdb.InternalApi
import xtdb.util.Uris.normalise
import xtdb.util.Uris.parse
import java.net.URI

class UriVector(override val inner: Utf8Vector) : ExtensionVector() {

    override val arrowType = UriType
    override val monoType = Scalar(arrowType)

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) =
        URI.create(inner.getObject0(idx, keyFn))

    override fun writeObject0(value: Any) = when (value) {
        is URI -> inner.writeObject(normalise(value).toString())
        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is XtExtensionVector<*>)
        val src = vec.underlyingVector as VarCharVector
        clear()
        repeat(src.valueCount) { idx ->
            if (src.isNull(idx)) writeNull() else writeObject(parse(src.getObject(idx).toString()))
        }
    }

    private fun normaliseInPlace() {
        val strs = List(valueCount) { idx -> inner.getObject(idx) as String? }
        clear()
        strs.forEach { if (it == null) writeNull() else writeObject(parse(it)) }
    }

    override fun writeValue0(v: ValueReader) = writeObject(v.readObject())

    override fun openSlice(al: BufferAllocator) = UriVector(inner.openSlice(al))

    override fun equiRows(other: Vector, zone: ZoneId) = if (other is UriVector) equiBytes(this, other) else null
    override fun compareRows(other: Vector, zone: ZoneId) = if (other is UriVector) compareBytes(this, other) else null

    companion object {
        /**
         * Re-writes every URI in [vec], at any depth, in its normal form - for a vector whose buffers were loaded from Arrow that XTDB didn't write.
         */
        @JvmStatic
        fun normaliseUris(vec: Vector) {
            if (vec is UriVector) vec.normaliseInPlace() else vec.vectors.forEach(::normaliseUris)
        }
    }
}

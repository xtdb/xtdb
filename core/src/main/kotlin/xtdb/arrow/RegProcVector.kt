package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.Scalar
import xtdb.types.RegProc
import xtdb.arrow.extensions.RegProcType

class RegProcVector(override val inner: IntVector) : ExtensionVector() {
    override val arrowType = RegProcType
    override val monoType = Scalar(arrowType)

    override fun getInt(idx: Int) = inner.getInt(idx)
    override fun writeInt(v: Int) = inner.writeInt(v)

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = RegProc(inner.getInt(idx))

    override fun writeObject0(value: Any) = when (value) {
        is RegProc -> inner.writeInt(value.oid)
        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun openSlice(al: BufferAllocator) = RegProcVector(inner.openSlice(al))

    override fun equiRows(other: Vector, zone: ZoneId) = if (other is RegProcVector) equiObjects(this, other) else null
}

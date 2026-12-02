package xtdb.arrow

import java.time.ZoneId
import java.util.function.IntBinaryOperator
import xtdb.api.error.Unsupported
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Listy
import xtdb.hash.elementHashes
import xtdb.util.Hasher
import xtdb.arrow.extensions.SetType

class SetVector(override val inner: ListVector) : ExtensionVector() {

    override val arrowType = SetType
    override val monoType get() = Listy(SetType, inner.listElements.type)

    override val listElements get() = inner.listElements
    override fun getListElements(arrowType: ArrowType, nullable: Boolean) = inner.getListElements(arrowType, nullable)

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = inner.getObject0(idx, keyFn).toSet()

    override fun writeObject0(value: Any) =
        when (value) {
            is Set<*> -> inner.writeObject(value.toList())
            is ListValueReader -> inner.writeObject(value)
            else -> throw InvalidWriteObjectException(this, value)
        }

    override fun hashCode0(idx: Int, hasher: Hasher): Int {
        val elVector = inner.listElements
        return (inner.getListStartIndex(idx) until inner.getListEndIndex(idx))
            .sumOf { elIdx -> elVector.hashCode(elIdx, hasher) }
    }

    override fun openSlice(al: BufferAllocator) = SetVector(inner.openSlice(al))

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        inner.listElements.elementHashes(
            out, al, hasher, valueCount, sel, mask, inner::isNull, inner::getListStartIndex,
            inner::getListCount, Int::plus
        )

    override fun equiRows(other: Vector, zone: ZoneId): IntBinaryOperator? =
        if (other is SetVector) throw Unsupported("TODO: `==` on sets", "xtdb.expression/set-equality") else null
}

package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer.NULL_HASH_CODE
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.*
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.hash.writeHashes
import xtdb.util.Hasher
import org.apache.arrow.vector.NullVector as ArrowNullVector

class NullVector(
    // nullable = false used for vectors that only contain 'undefined' values
    override var nullable: Boolean = true, override var valueCount: Int = 0
) : MonoVector() {
    override val vectors = emptyList<Vector>()

    override val arrowType: ArrowType = NULL_TYPE
    override val monoType = Null

    // a non-nullable NULL vector holds only 'undefined' (no values seen) — the lattice bottom Nothing,
    // distinct from the nullable Null marker. Keeps a declared-but-empty column (CREATE TABLE foo (a))
    // from polluting to Maybe on its first insert: Nothing ⊔ I64 = I64, whereas Null ⊔ I64 = Maybe(I64).
    override val type get() = if (nullable) Null else Nothing

    /**
     * Answers for the `Null` reading. A `Nothing`-typed vector (see [type]) has no defined cells, so this
     * is vacuous there rather than a claim that reading the bottom yields null - the bottom is not read.
     */
    override fun isNull(idx: Int) = true

    override fun writeUndefined() {
        valueCount++
    }

    override fun ensureCapacity(valueCount: Int) = Unit

    override fun setNull(idx: Int) = Unit

    override fun writeNull() {
        if (!nullable) nullable = true
        valueCount++
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = error("NullVector getObject0")

    override fun writeObject0(value: Any) = throw InvalidWriteObjectException(this, value)

    override fun writeValue0(v: ValueReader) = writeNull()

    override fun hashCode0(idx: Int, hasher: Hasher) = error("hashCode0 called on NullVector")

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        check(outVec is MonoVector)
    }

    override fun maybePromote(al: BufferAllocator, targetType: ArrowType, targetNullable: Boolean): Vector =
        if (targetType == arrowType) this
        else
            al.openVector(targetType, targetNullable)
                .also { newVec ->
                    repeat(this.valueCount) {
                        // if we've only ever written undefined, write undefineds in the new vec
                        if (nullable) newVec.writeNull() else newVec.writeUndefined()
                    }
                }

    override fun rowCopier(dest: VectorWriter) =
        if (dest is DenseUnionVector) dest.rowCopier0(this)
        else {
            RowCopier { dest.writeNull() }
        }

    override fun rowCopier0(src: VectorReader) = RowCopier { writeNull() }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), valueCount.toLong()))
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) = out.writeNode(len, len)

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirst()
        valueCount = node.length
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowNullVector)

        valueCount = vec.valueCount
    }

    override fun clear() {
        valueCount = 0
    }

    override fun close() {
    }

    override fun openSlice(al: BufferAllocator) = NullVector(nullable, valueCount)

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        if (sel == null) out.writeHashes(null, valueCount, mask) { NULL_HASH_CODE }
        else out.writeHashes(null, sel, mask) { NULL_HASH_CODE }
}

package xtdb.arrow

import java.time.ZoneId
import java.util.function.IntBinaryOperator
import clojure.lang.Keyword
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ByteFunctionHelpers
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.complex.NonNullableStructVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.api.error.Incorrect
import xtdb.arrow.VectorIndirection.Mask
import xtdb.hash.liveSlots
import xtdb.hash.writeHashes
import xtdb.util.Hasher
import xtdb.util.closeAllOnCatch
import xtdb.util.closeOnCatch
import xtdb.util.normalForm
import java.util.*

internal val STRUCT = ArrowType.Struct.INSTANCE

class StructVector private constructor(
    private val allocator: BufferAllocator,
    private var validityBuffer: BitBuffer?,
    private val childWriters: SequencedMap<String, Vector> = LinkedHashMap(),
    override var valueCount: Int = 0,
) : MonoVector() {

    override var nullable: Boolean
        get() = validityBuffer != null
        set(value) {
            if (value && validityBuffer == null)
                BitBuffer(allocator, valueCount).also { validityBuffer = it }.setOnes(0, valueCount)
        }

    @JvmOverloads
    constructor(
        allocator: BufferAllocator,
        nullable: Boolean,
        childWriters: SequencedMap<String, Vector> = LinkedHashMap(),
        valueCount: Int = 0,
    ) : this(
        allocator,
        if (nullable) BitBuffer(allocator) else null, childWriters, valueCount
    )

    override val arrowType: ArrowType = STRUCT
    override val monoType get() = VectorType.Struct(childWriters.mapValues { it.value.type })

    override val vectors: Iterable<Vector> get() = childWriters.sequencedValues()
    val children: Map<String, Vector> get() = childWriters
    override val childFields get() = childWriters.map { (name, child) -> child.toField(name) }

    override fun isNull(idx: Int) = nullable && !validityBuffer!!.getBoolean(idx)

    override fun ensureCapacity(valueCount: Int) {
        validityBuffer?.ensureCapacity(valueCount)
        childWriters.sequencedValues().forEach { it.ensureCapacity(valueCount) }
    }

    private fun appendValidity(bit: Int) {
        val idx = valueCount
        validityBuffer?.run { ensureCapacity(idx + 1); setBit(idx, bit) }
        valueCount = idx + 1
    }

    override fun writeUndefined() {
        appendValidity(0)
        childWriters.sequencedValues().forEach { it.writeUndefined() }
    }

    override val fieldNames get() = childWriters.keys

    override fun fieldVectorOrNull(name: String) = childWriters[name]

    override fun fieldVector(name: String) = childWriters[name] ?: error("missing child vector: $name")

    operator fun get(name: String) = fieldVector(name)

    override fun fieldVector(name: String, arrowType: ArrowType, nullable: Boolean) =
        childWriters.compute(name) { _, existingChild ->
            when {
                existingChild == null ->
                    allocator.openVector(arrowType, nullable).also { newVec ->
                        repeat(valueCount) { if (isNull(it)) newVec.writeUndefined() else newVec.writeNull() }
                    }

                existingChild.arrowType != arrowType || (!existingChild.nullable && nullable) ->
                    existingChild.maybePromote(allocator, arrowType, nullable)

                else -> existingChild
            }
        }!!

    override fun endStruct() {
        appendValidity(1)

        val valueCount = valueCount

        childWriters.sequencedValues().forEach { child ->
            repeat(valueCount - child.valueCount) { child.writeNull() }
        }
    }

    override val mapKeys get() = childWriters.sequencedValues().firstOrNull() ?: TODO("auto-creation")
    override val mapValues get() = childWriters.sequencedValues().lastOrNull() ?: TODO("auto-creation")

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): Any =
        childWriters.sequencedEntrySet()
            .associateBy({ keyFn.denormalize(it.key) }, { it.value.getObject(idx, keyFn) })
            .filterValues { it != null }

    private fun keyString(key: Any?): String = when (key) {
        is String -> key
        is Keyword -> normalForm(key.sym).toString()
        else -> error("invalid key type: $key")
    }

    override fun writeObject0(value: Any) =
        if (value !is Map<*, *>) throw InvalidWriteObjectException(this, value)
        else {
            value.forEach {
                val key = keyString(it.key)
                val obj = it.value

                if (obj is ValueReader) {
                    val childWriter = childWriters[key]
                        ?: obj.readObject().let { v -> fieldVector(key, v.toArrowType(), v == null) }

                    if (childWriter.valueCount != this.valueCount)
                        throw Incorrect(
                            errorCode = "xtdb/key-already-set",
                            data = mapOf("ks" to value.keys, "k" to key)
                        )

                    try {
                        childWriter.writeValue(obj)
                    } catch (e: InvalidWriteObjectException) {
                        val newWriter = childWriter.maybePromote(allocator, e.obj.toArrowType(), e.obj == null)
                        childWriters[key] = newWriter
                        newWriter.writeValue(obj)
                    }
                } else {
                    val childWriter = childWriters[key] ?: fieldVector(key, obj.toArrowType(), obj == null)

                    if (childWriter.valueCount != this.valueCount)
                        throw Incorrect(
                            errorCode = "xtdb/key-already-set",
                            data = mapOf("ks" to value.keys, "k" to key)
                        )

                    try {
                        childWriter.writeObject(obj)
                    } catch (e: InvalidWriteObjectException) {
                        val newWriter = childWriter.maybePromote(allocator, e.obj.toArrowType(), e.obj == null)
                        childWriters[key] = newWriter
                        newWriter.writeObject(obj)
                    }
                }
            }
            endStruct()
        }

    override fun writeValue0(v: ValueReader) = writeObject(v.readStruct())

    override fun valueReader() = object : RowValueReader {
        val readers = childWriters.mapValues { it.value.valueReader() }

        private val rowCount = valueCount
        override fun hasNext() = pos + 1 < rowCount

        override var pos = -1
            set(value) {
                field = value
                if (!isNull) readers.forEach { it.value.pos = value }
            }

        override val isNull get() = this@StructVector.isNull(pos)

        override fun readStruct() = readers
        override fun readObject(keyFn: IKeyFn<*>) = getObject(pos, keyFn)
    }

    override fun hashCode0(idx: Int, hasher: Hasher) =
        childWriters.values.fold(0) { hash, child ->
            ByteFunctionHelpers.combineHash(hash, child.hashCode(idx, hasher))
        }

    override fun rowCopier0(src: VectorReader): RowCopier {
        nullable = nullable || src.nullable

        check(src is StructVector)
        val colNames = (src.childWriters.keys + childWriters.keys)

        val childCopiers = colNames.map { colName ->
            // zero rows means no values seen, so this must not widen the destination (#6100)
            val srcVec = src.fieldVectorOrNull(colName) ?: NullVector(src.valueCount > 0, src.valueCount)
            srcVec.rowCopier(fieldVector(colName, srcVec.arrowType, srcVec.nullable))
        }

        return object : RowCopier {
            override fun copyRow(srcIdx: Int) {
                if (src.isNull(srcIdx)) {
                    writeNull()
                } else {
                    childCopiers.forEach { it.copyRow(srcIdx) }
                    endStruct()
                }
            }

            override fun copyRows(sel: IntArray) {
                val destStart = valueCount
                validityBuffer?.run { ensureCapacity(destStart + sel.size); setBits(destStart, src.validityBuffer, sel) }
                childCopiers.forEach { it.copyRows(sel) }
                valueCount = destStart + sel.size
            }

            override fun copyRange(startIdx: Int, len: Int) {
                val destStart = valueCount
                validityBuffer?.run { ensureCapacity(destStart + len); setBits(destStart, src.validityBuffer, startIdx, len) }
                childCopiers.forEach { it.copyRange(startIdx, len) }
                valueCount = destStart + len
            }
        }
    }

    private fun unloadOwnPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), if (nullable) -1 else 0))
        if (nullable) validityBuffer?.unloadBuffer(buffers, valueCount) else buffers.add(allocator.empty)
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        unloadOwnPage(nodes, buffers)
        childWriters.sequencedValues().forEach { it.unloadPage(nodes, buffers) }
    }

    override fun unloadPage(target: Field, unloader: ConformingUnloader) {
        if (target.type != arrowType) return unloader.copy(this, target)

        val targetChildren = target.children.associateBy { it.name }
        childWriters.entries.firstOrNull { it.key !in targetChildren }?.let { unloader.notInTarget(it.key, it.value, target) }

        unloadOwnPage(unloader.nodes, unloader.buffers)

        for (child in target.children)
            childWriters[child.name]?.let { unloader.unload(it, child) } ?: unloader.nulls(child, valueCount)
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        out.writeNode(len, if (nullable) -1 else 0)
        if (nullable) validityBuffer?.writePage(out, startIdx, len) else out.writeEmptyBuffer()

        childWriters.sequencedValues().forEach { it.write(out, startIdx, len) }
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: error("missing node")
        valueCount = node.length

        val validityBuf = buffers.removeFirstOrNull() ?: error("missing validity buffer")
        validityBuffer?.loadBuffer(validityBuf, valueCount)
        childWriters.sequencedValues().forEach { it.loadPage(nodes, buffers) }
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is NonNullableStructVector)
        val valCount = vec.valueCount
        validityBuffer?.loadBuffer(vec.validityBuffer, valCount)
        childWriters.forEach { (name, child) -> child.loadFromArrow(vec.getChild(name)) }

        valueCount = valCount
    }

    override fun openSlice(al: BufferAllocator) =
        validityBuffer?.openSlice(al).closeOnCatch { validityBuffer ->
            StructVector(
                al, validityBuffer,
                LinkedHashMap<String, Vector>().closeAllOnCatch { cws ->
                    childWriters.entries.associateTo(cws) { it.key to it.value.openSlice(al) }
                },
                valueCount
            )
        }


    override fun clear() {
        validityBuffer?.clear()
        valueCount = 0
        childWriters.sequencedValues().forEach(Vector::clear)
    }

    override fun close() {
        validityBuffer?.close()
        childWriters.sequencedValues().forEach(Vector::close)
    }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) {
        val start = out.valueCount
        val n = sel?.size ?: valueCount
        if (sel == null) out.writeHashes(validityBuffer, valueCount, mask) { 0 }
        else out.writeHashes(validityBuffer, sel, mask) { 0 }
        if (childWriters.isEmpty()) return

        val live = liveSlots(validityBuffer, valueCount, sel, mask)

        IntVector.open(al, false).use { childHashes ->
            for (child in childWriters.values) {
                childHashes.clear()
                child.hashTo(childHashes, al, hasher, sel, live)
                for (slot in 0 until n) {
                    if (live == null || live.isSet(slot))
                        out[start + slot] = ByteFunctionHelpers.combineHash(out.getInt(start + slot), childHashes.getInt(slot))
                }
            }
        }
    }

    override fun equiRows(other: Vector, zone: ZoneId): IntBinaryOperator? = when {
        other !is StructVector -> null
        fieldNames != other.fieldNames -> IntBinaryOperator { _, _ -> FALSE_3VL }
        else -> fieldNames.map { nestedEquiComparator(fieldVector(it), other.fieldVector(it), zone) }
            .reduceOrNull(::and3) ?: IntBinaryOperator { _, _ -> TRUE_3VL }
    }
}

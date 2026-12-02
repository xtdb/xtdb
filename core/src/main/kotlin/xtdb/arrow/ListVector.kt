package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ByteFunctionHelpers
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.InternalApi
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Listy
import xtdb.hash.elementHashes
import xtdb.util.Hasher
import org.apache.arrow.vector.complex.ListVector as ArrowListVector

internal val LIST: ArrowType.List = ArrowType.List.INSTANCE

class ListVector private constructor(
    private val al: BufferAllocator,
    private var elVector: Vector,
    private var validityBuffer: BitBuffer?,
    private val offsetBuffer: ExtensibleBuffer,
    override var valueCount: Int = 0
) : MonoVector() {

    override var nullable: Boolean
        get() = validityBuffer != null
        set(value) {
            if (value && validityBuffer == null)
                BitBuffer(al, valueCount).also { validityBuffer = it }.setOnes(0, valueCount)
        }

    @JvmOverloads
    constructor(
        allocator: BufferAllocator, nullable: Boolean, elVector: Vector = NullVector(),
    ) : this(
        allocator, elVector,
        if (nullable) BitBuffer(allocator) else null, ExtensibleBuffer(allocator)
    )

    override val arrowType: ArrowType = LIST
    override val monoType: Listy get() = Listy(LIST, elVector.type)

    override val vectors get() = listOf(elVector)
    override val childFields get() = listOf(elVector.toField(LIST_ELS_NAME))

    override fun isNull(idx: Int) = nullable && !validityBuffer!!.getBoolean(idx)

    override fun ensureCapacity(valueCount: Int) {
        validityBuffer?.ensureCapacity(valueCount)
        offsetBuffer.ensureCapacity((valueCount + 1L) * Int.SIZE_BYTES)
    }

    private fun endOffset() = if (valueCount == 0) 0 else offsetBuffer.getInt(valueCount)

    private fun appendList(len: Int, validBit: Int) {
        val idx = valueCount
        offsetBuffer.ensureCapacity((idx + 2L) * Int.SIZE_BYTES)
        if (idx == 0) offsetBuffer[0] = 0
        offsetBuffer[idx + 1] = offsetBuffer.getInt(idx) + len
        validityBuffer?.run { ensureCapacity(idx + 1); setBit(idx, validBit) }
        valueCount = idx + 1
    }

    override fun writeUndefined() = appendList(0, 0)

    private fun writeNotNull(len: Int) = appendList(len, 1)

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>): List<*> {
        val start = offsetBuffer.getInt(idx)
        val end = offsetBuffer.getInt(idx + 1)

        return (start until end).map { elVector.getObject(it, keyFn) }
    }

    override fun writeObject0(value: Any) = when (value) {
        is List<*> -> {
            writeNotNull(value.size)

            value.forEach { el ->
                try {
                    elVector.writeObject(el)
                } catch (e: InvalidWriteObjectException) {
                    elVector = elVector.maybePromote(al, e.obj.toArrowType(), e.obj == null)
                    elVector.writeObject(el)
                }
            }
        }

        is ListValueReader -> {
            val len = value.size()
            writeNotNull(len)

            for (i in 0..<len) {
                val el = value.nth(i)
                try {
                    elVector.writeValue(el)
                } catch (e: InvalidWriteObjectException) {
                    elVector = elVector.maybePromote(al, e.obj.toArrowType(), e.obj == null)
                    elVector.writeValue(el)
                }
            }
        }

        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeObject(v.readList())

    override val listElements get() = elVector

    override fun getListElements(arrowType: ArrowType, nullable: Boolean): VectorWriter =
        when {
            elVector.arrowType == arrowType && elVector.nullable == nullable -> elVector

            elVector is NullVector && elVector.valueCount == 0 ->
                al.openVector(arrowType, nullable).also { elVector = it }

            else -> elVector.maybePromote(al, arrowType, nullable).also { elVector = it }
        }

    override fun endList() = writeNotNull(elVector.valueCount - endOffset())

    override fun getListCount(idx: Int) = getListEndIndex(idx) - getListStartIndex(idx)
    override fun getListStartIndex(idx: Int) = offsetBuffer.getInt(idx)
    internal fun getListEndIndex(idx: Int) = offsetBuffer.getInt(idx + 1)

    override fun hashCode0(idx: Int, hasher: Hasher) =
        (getListStartIndex(idx) until getListEndIndex(idx)).fold(0) { hash, elIdx ->
            ByteFunctionHelpers.combineHash(hash, elVector.hashCode(elIdx, hasher))
        }

    override fun rowCopier0(src: VectorReader): RowCopier {
        check(src is ListVector)

        val elCopier = try {
            src.elVector.rowCopier(elVector)
        } catch (_: InvalidCopySourceException) {
            elVector = elVector.maybePromote(al, src.elVector.arrowType, src.elVector.nullable)
            src.elVector.rowCopier(elVector)
        }

        return RowCopier { srcIdx ->
            if (src.isNull(srcIdx)) {
                writeNull()
            } else {
                val startIdx = src.getListStartIndex(srcIdx)
                elCopier.copyRange(startIdx, src.getListEndIndex(srcIdx) - startIdx)

                endList()
            }
        }
    }

    private fun unloadOwnPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), if (nullable) -1 else 0))
        if (nullable) validityBuffer?.unloadBuffer(buffers, valueCount) else buffers.add(al.empty)
        // Arrow's ListVector sets an empty list's offset writerIndex to 4 whatever the capacity (apache/arrow-java#1194),
        // which would otherwise land on `al.empty`, shared JVM-wide (#6231).
        if (valueCount == 0) offsetBuffer.ensureCapacity(Int.SIZE_BYTES.toLong())
        offsetBuffer.unloadBuffer(buffers, if (valueCount == 0) 0 else (valueCount + 1L) * Int.SIZE_BYTES)
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        unloadOwnPage(nodes, buffers)
        elVector.unloadPage(nodes, buffers)
    }

    override fun unloadPage(target: Field, unloader: ConformingUnloader) =
        if (target.type == arrowType) unloadPageWithElements(target.children.single(), unloader) else unloader.copy(this, target)

    /** The [MapVector] this backs has a map type of its own, but the same layout. */
    internal fun unloadPageWithElements(elTarget: Field, unloader: ConformingUnloader) {
        unloadOwnPage(unloader.nodes, unloader.buffers)
        unloader.unload(elVector, elTarget)
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        out.writeNode(len, if (nullable) -1 else 0)
        if (nullable) validityBuffer?.writePage(out, startIdx, len) else out.writeEmptyBuffer()

        if (valueCount == 0) {
            // nothing has been written, so there isn't even the leading zero offset to rebase from
            out.writeEmptyBuffer()
            elVector.write(out)
        } else {
            val elStart = offsetBuffer.getInt(startIdx)
            val elLen = offsetBuffer.getInt(startIdx + len) - elStart
            offsetBuffer.writeRebasedOffsets(out, startIdx, len)
            elVector.write(out, elStart, elLen)
        }
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: error("missing node")
        valueCount = node.length

        val validityBuf = buffers.removeFirstOrNull() ?: error("missing validity buffer")
        validityBuffer?.loadBuffer(validityBuf, valueCount)
        offsetBuffer.loadBuffer(buffers.removeFirstOrNull() ?: error("missing offset buffer"))

        elVector.loadPage(nodes, buffers)
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowListVector)

        validityBuffer?.loadBuffer(vec.validityBuffer, vec.valueCount)
        offsetBuffer.loadBuffer(vec.offsetBuffer)
        elVector.loadFromArrow(vec.dataVector)

        valueCount = vec.valueCount
    }

    override fun openSlice(al: BufferAllocator) =
        ListVector(
            al, elVector.openSlice(al),
            validityBuffer?.openSlice(al),
            offsetBuffer.openSlice(al),
            valueCount
        )

    override fun valueReader() = object : RowValueReader {
        private val rowCount = valueCount
        override fun hasNext() = pos + 1 < rowCount

        override var pos = -1

        val elValueReader = elVector.valueReader()

        val listValReader = object : ListValueReader {
            override fun size(): Int = getListCount(pos)

            override fun nth(idx: Int): ValueReader {
                elValueReader.pos = getListStartIndex(pos) + idx
                return elValueReader
            }
        }

        override val isNull get() = this@ListVector.isNull(pos)
        override fun readList() = listValReader
        override fun readObject(keyFn: IKeyFn<*>) = getObject(pos, keyFn)
    }

    override fun clear() {
        validityBuffer?.clear()
        offsetBuffer.clear()
        elVector.clear()
        valueCount = 0
    }

    override fun close() {
        validityBuffer?.close()
        offsetBuffer.close()
        elVector.close()
        valueCount = 0
    }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        elVector.elementHashes(
            out, al, hasher, valueCount, sel, mask, ::isNull, ::getListStartIndex,
            ::getListCount, ByteFunctionHelpers::combineHash
        )

    override fun equiRows(other: Vector, zone: ZoneId) = if (other is ListVector || other is FixedSizeListVector) equiLists(this, other, zone) else null
}

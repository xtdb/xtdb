package xtdb.arrow

import com.carrotsearch.hppc.IntArrayList
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer.NULL_HASH_CODE
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.InternalApi
import xtdb.TaggedValue
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.fromLegs
import xtdb.api.error.Unsupported
import xtdb.hash.writeHashes
import xtdb.kw
import xtdb.util.Hasher
import xtdb.util.safeMap
import xtdb.util.safelyOpening
import java.nio.ByteBuffer
import org.apache.arrow.vector.complex.DenseUnionVector as ArrowDenseUnionVector

class DenseUnionVector private constructor(
    private val allocator: BufferAllocator,
    legNames: List<String> = emptyList(), legVectors: List<Vector> = emptyList(),
    internal val typeBuffer: ExtensibleBuffer = ExtensibleBuffer(allocator),
    internal val offsetBuffer: ExtensibleBuffer = ExtensibleBuffer(allocator),
    override var valueCount: Int = 0
) : Vector() {

    @JvmOverloads
    constructor(
        al: BufferAllocator, legNames: List<String> = emptyList(), legVectors: List<Vector> = emptyList(), valueCount: Int = 0
    ) : this(
        al, legNames, legVectors,
        ExtensibleBuffer(al), ExtensibleBuffer(al),
        valueCount
    )

    override var nullable: Boolean
        get() = false
        set(_) {
            error("can't set DUV nullable")
        }

    override val arrowType = UNION_TYPE
    override val type get() = fromLegs(vectors.map { it.type })

    init {
        require(legNames.size == legVectors.size) { "a union names each of its legs" }
    }

    /**
     * One of this union's legs: write values into [vector], then [endLeg] them to give them slots in the union.
     */
    inner class Leg internal constructor(
        override val name: String, override val typeId: Byte, override val vector: Vector
    ) : VectorReader.LegReader {
        /**
         * Appends [count] slots pointing at this leg's next [count] rows not yet pointed at, in order.
         *
         * Throws if [vector] holds fewer than [count] such rows.
         */
        @JvmOverloads
        fun endLeg(count: Int = 1) = this@DenseUnionVector.endLeg(typeId.toInt(), count)
    }

    private val legs = legNames.zip(legVectors).mapIndexedTo(mutableListOf()) { typeId, (name, vector) ->
        Leg(name, typeId.toByte(), vector)
    }

    private val nextOffsets = IntArrayList().apply { legs.forEach { add(it.vector.valueCount) } }

    private fun reseedNextOffsets() {
        legs.forEach { nextOffsets[it.typeId.toInt()] = it.vector.valueCount }
    }

    override val vectors: Iterable<Vector> get() = legs.asSequence().map { it.vector }.asIterable()
    override val childFields get() = legs.map { it.vector.toField(it.name) }

    override fun getTypeId(idx: Int) = typeBuffer.getByte(idx)
    internal fun typeIds() = (0 until valueCount).map { typeBuffer.getByte(it) }

    override fun getLegOffset(idx: Int) = offsetBuffer.getInt(idx)
    internal fun offsets() = (0 until valueCount).map { offsetBuffer.getInt(it) }

    internal val legCount get() = legs.size
    internal fun legAt(typeId: Int): Vector = legs[typeId].vector

    private fun leg(idx: Int) = getTypeId(idx).takeIf { it >= 0 }?.let { legs[it.toInt()].vector }

    override fun isNull(idx: Int) = leg(idx)?.isNull(getLegOffset(idx)) ?: true

    override fun getBoolean(idx: Int): Boolean = leg(idx)!!.getBoolean(getLegOffset(idx))
    override fun getByte(idx: Int): Byte = leg(idx)!!.getByte(getLegOffset(idx))
    override fun getShort(idx: Int): Short = leg(idx)!!.getShort(getLegOffset(idx))
    override fun getInt(idx: Int): Int = leg(idx)!!.getInt(getLegOffset(idx))
    override fun getLong(idx: Int): Long = leg(idx)!!.getLong(getLegOffset(idx))
    override fun getFloat(idx: Int): Float = leg(idx)!!.getFloat(getLegOffset(idx))
    override fun getDouble(idx: Int): Double = leg(idx)!!.getDouble(getLegOffset(idx))
    override fun getAsLong(idx: Int): Long = leg(idx)!!.getAsLong(getLegOffset(idx))
    override fun getAsDouble(idx: Int): Double = leg(idx)!!.getAsDouble(getLegOffset(idx))
    override fun getBytes(idx: Int): ByteBuffer = leg(idx)!!.getBytes(getLegOffset(idx))

    override fun ensureCapacity(valueCount: Int) {
        typeBuffer.ensureCapacity(valueCount.toLong())
        offsetBuffer.ensureCapacity(valueCount.toLong() * Int.SIZE_BYTES)
    }

    internal fun appendSlot(typeId: Byte, offset: Int) {
        val idx = valueCount
        ensureCapacity(idx + 1)
        typeBuffer[idx] = typeId
        offsetBuffer[idx] = offset
        valueCount = idx + 1
    }

    private fun endLeg(typeId: Int, count: Int) {
        val leg = legs[typeId]
        val legStart = nextOffsets[typeId]
        check(legStart + count <= leg.vector.valueCount) {
            "can't end $count more row(s) of leg ${leg.name}: $legStart of its ${leg.vector.valueCount} already ended"
        }

        val start = valueCount
        ensureCapacity(start + count)
        repeat(count) { i ->
            typeBuffer[start + i] = typeId.toByte()
            offsetBuffer[start + i] = legStart + i
        }

        nextOffsets[typeId] = legStart + count
        valueCount = start + count
    }

    override fun writeUndefined() = appendSlot(-1, 0)

    override fun writeNull() {
        val leg = legFor(NULL_TYPE, true)
        leg.vector.writeNull()
        leg.endLeg()
    }

    override fun getObject(idx: Int, keyFn: IKeyFn<*>): Any? {
        val typeId = getTypeId(idx).toInt()
        check(typeId >= 0) { "no leg for index $idx" }
        val leg = legs[typeId]
        val value = leg.vector.getObject(getLegOffset(idx), keyFn)

        return if (leg.name == leg.vector.arrowType.toLeg()) value else TaggedValue(leg.name.kw, value)
    }

    override fun writeObject(obj: Any?) {
        val leg = if (obj is TaggedValue) {
            val value = obj.value
            legFor(obj.tag.sym.toString(), value.toArrowType(), value == null)
                .also { it.vector.writeObject(value) }
        } else {
            legFor(obj.toArrowType(), false)
                .also { it.vector.writeObject(obj) }
        }

        leg.endLeg()
    }

    // DUV overrides the nullable one because DUVs themselves can't be null.
    override fun writeValue(v: ValueReader) {
        val leg = legFor(v.leg!!)
        leg.vector.writeValue(v)
        leg.endLeg()
    }

    override fun writeValue0(v: ValueReader) = throw UnsupportedOperationException()

    override fun getLeg(idx: Int) = getTypeId(idx).takeIf { it >= 0 }?.let { legs[it.toInt()].name }

    override val legNames: Set<String> get() = legs.mapTo(linkedSetOf()) { it.name }

    override fun legForOrNull(name: String): Leg? = legs.find { it.name == name }

    /**
     * The leg named [name], creating it if there isn't one, without appending a slot: write to its [Leg.vector], then [Leg.endLeg] it.
     *
     * An existing leg keeps its type, and throws if asked for another; it widens to nullable in place if [nullable].
     */
    fun legFor(name: String, arrowType: ArrowType, nullable: Boolean): Leg {
        legs.find { it.name == name }?.let { leg ->
            if (leg.vector.arrowType != arrowType) throw Unsupported("cannot promote DUV leg")
            leg.vector.nullable = leg.vector.nullable || nullable
            return leg
        }

        return Leg(name, legs.size.toByte(), allocator.openVector(arrowType, nullable))
            .also { legs.add(it); nextOffsets.add(0) }
    }

    operator fun get(name: String) = legFor(name).vector

    fun legFor(arrowType: ArrowType, nullable: Boolean) = legFor(arrowType.toLeg(), arrowType, nullable)

    override fun valueReader(): RowValueReader {
        val legReaders = Array(legs.size) { legs[it].vector.valueReader() }
        val absentReader = ValueReader.ForVector(this)

        return object : RowValueReader {
            lateinit var legReader: ValueReader

            private val rowCount = valueCount
            override fun hasNext() = pos + 1 < rowCount
            override var leg: String? = null

            override var pos = -1
                set(value) {
                    field = value
                    val typeId = typeBuffer.getByte(value).toInt()
                    if (typeId < 0) {
                        leg = null
                        legReader = absentReader.also { it.pos = value }
                    } else {
                        leg = legs[typeId].name
                        legReader = legReaders[typeId].also { it.pos = getLegOffset(value) }
                    }
                }

            override val isNull: Boolean get() = legReader.isNull
            override fun readBoolean() = legReader.readBoolean()
            override fun readByte() = legReader.readByte()
            override fun readShort() = legReader.readShort()
            override fun readInt() = legReader.readInt()
            override fun readLong() = legReader.readLong()
            override fun readFloat() = legReader.readFloat()
            override fun readDouble() = legReader.readDouble()
            override fun readAsLong() = legReader.readAsLong()
            override fun readAsDouble() = legReader.readAsDouble()
            override fun readBytes() = legReader.readBytes()
            override fun readObject(keyFn: IKeyFn<*>) = legReader.readObject(keyFn)
            override fun readList() = legReader.readList()
            override fun readStruct() = legReader.readStruct()
        }
    }

    override fun rowCopier0(src: VectorReader): RowCopier =
        when (src) {
            is DenseUnionVector -> {
                val destTypeIds = IntArray(src.legs.size) { srcTypeId ->
                    val srcLeg = src.legs[srcTypeId]
                    legFor(srcLeg.name, srcLeg.vector.arrowType, srcLeg.vector.nullable).typeId.toInt()
                }
                val legCopiers = Array(destTypeIds.size) { src.legs[it].vector.rowCopier(legs[destTypeIds[it]].vector) }

                object : RowCopier {
                    override fun copyRow(srcIdx: Int) {
                        val srcTypeId = src.getTypeId(srcIdx).toInt()
                        if (srcTypeId < 0) {
                            writeUndefined()
                        } else {
                            legCopiers[srcTypeId].copyRow(src.getLegOffset(srcIdx))
                            endLeg(destTypeIds[srcTypeId], 1)
                        }
                    }

                    override fun copyRows(sel: IntArray) {
                        val legSelSizes = IntArray(legCopiers.size)
                        for (srcIdx in sel) {
                            val srcTypeId = src.getTypeId(srcIdx).toInt()
                            if (srcTypeId >= 0) legSelSizes[srcTypeId]++
                        }

                        val legSels = Array(legCopiers.size) { IntArray(legSelSizes[it]) }
                        val legSelIdxs = IntArray(legCopiers.size)

                        val destStart = valueCount
                        ensureCapacity(destStart + sel.size)

                        for ((i, srcIdx) in sel.withIndex()) {
                            val destIdx = destStart + i
                            val srcTypeId = src.getTypeId(srcIdx).toInt()
                            if (srcTypeId < 0) {
                                typeBuffer[destIdx] = (-1).toByte()
                                offsetBuffer[destIdx] = 0
                            } else {
                                val destTypeId = destTypeIds[srcTypeId]
                                val legSelIdx = legSelIdxs[srcTypeId]++
                                typeBuffer[destIdx] = destTypeId.toByte()
                                offsetBuffer[destIdx] = nextOffsets[destTypeId] + legSelIdx
                                legSels[srcTypeId][legSelIdx] = src.getLegOffset(srcIdx)
                            }
                        }

                        legCopiers.forEachIndexed { srcTypeId, legCopier ->
                            legCopier.copyRows(legSels[srcTypeId])
                            nextOffsets[destTypeIds[srcTypeId]] += legSelSizes[srcTypeId]
                        }

                        valueCount = destStart + sel.size
                    }

                    override fun copyRange(startIdx: Int, len: Int) {
                        if (startIdx != 0 || len != src.valueCount) return copyRows(IntArray(len) { startIdx + it })

                        val destStart = valueCount
                        ensureCapacity(destStart + len)

                        repeat(len) { srcIdx ->
                            val destIdx = destStart + srcIdx
                            val srcTypeId = src.typeBuffer.getByte(srcIdx).toInt()
                            if (srcTypeId < 0) {
                                typeBuffer[destIdx] = (-1).toByte()
                                offsetBuffer[destIdx] = 0
                            } else {
                                val destTypeId = destTypeIds[srcTypeId]
                                typeBuffer[destIdx] = destTypeId.toByte()
                                offsetBuffer[destIdx] = src.offsetBuffer.getInt(srcIdx) + nextOffsets[destTypeId]
                            }
                        }

                        legCopiers.forEachIndexed { srcTypeId, legCopier ->
                            val srcLegCount = src.legs[srcTypeId].vector.valueCount
                            legCopier.copyRange(0, srcLegCount)
                            nextOffsets[destTypeIds[srcTypeId]] += srcLegCount
                        }

                        valueCount = destStart + len
                    }
                }
            }

            else -> {
                val leg = legFor(src.arrowType.toLeg(), src.arrowType, src.nullable)
                val legCopier = src.rowCopier(leg.vector)

                object : RowCopier {
                    override fun copyRow(srcIdx: Int) {
                        legCopier.copyRow(srcIdx)
                        leg.endLeg()
                    }

                    override fun copyRows(sel: IntArray) {
                        legCopier.copyRows(sel)
                        leg.endLeg(sel.size)
                    }

                    override fun copyRange(startIdx: Int, len: Int) {
                        legCopier.copyRange(startIdx, len)
                        leg.endLeg(len)
                    }
                }
            }
        }

    override fun rowCopier(dest: VectorWriter) =
        when {
            legs.size == 1 -> {
                val copier = legs.first().vector.rowCopier(dest)
                RowCopier { srcIdx -> copier.copyRow(getLegOffset(srcIdx)) }
            }

            legs.size == 2 && legs.filter { it.vector.arrowType == NULL_TYPE }.size == 1 -> {
                val copier = legs.first { it.vector.arrowType != NULL_TYPE }.vector.rowCopier(dest)

                RowCopier { srcIdx ->
                    if (isNull(srcIdx)) dest.writeNull() else copier.copyRow(getLegOffset(srcIdx))
                }
            }

            else -> super.rowCopier(dest)
        }

    override fun sumInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask) {
        val offsets = IntArray(mask.rowCount)
        val legMasks = Array(legs.size) { Mask.Builder(mask.rowCount) }

        mask.forEachRow { i ->
            val idx = if (sel == null) i else sel[i]
            offsets[i] = getLegOffset(idx)
            legMasks[getTypeId(idx).toInt()].add(i)
        }

        legs.forEachIndexed { typeId, leg ->
            leg.vector.sumInto(outVec, groups, offsets, legMasks[typeId].build())
        }
    }

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) {
        val offsets = IntArray(mask.rowCount)
        val legMasks = Array(legs.size) { Mask.Builder(mask.rowCount) }

        mask.forEachRow { i ->
            val idx = if (sel == null) i else sel[i]
            val typeId = getTypeId(idx).toInt()
            if (typeId >= 0) {
                offsets[i] = getLegOffset(idx)
                legMasks[typeId].add(i)
            }
        }

        legs.forEachIndexed { typeId, leg ->
            leg.vector.minMaxInto(outVec, groups, offsets, legMasks[typeId].build(), minMax)
        }
    }

    override fun boolAggInto(outVec: BitVector, groups: VectorReader, sel: IntArray?, mask: Mask, op: BoolOp) {
        val offsets = IntArray(mask.rowCount)
        val legMasks = Array(legs.size) { Mask.Builder(mask.rowCount) }

        mask.forEachRow { i ->
            val idx = if (sel == null) i else sel[i]
            val typeId = getTypeId(idx).toInt()
            if (typeId >= 0) {
                offsets[i] = getLegOffset(idx)
                legMasks[typeId].add(i)
            }
        }

        legs.forEachIndexed { typeId, leg ->
            leg.vector.boolAggInto(outVec, groups, offsets, legMasks[typeId].build(), op)
        }
    }

    private fun checkLegsEnded() {
        legs.forEach { leg ->
            val nextOffset = nextOffsets[leg.typeId.toInt()]
            check(nextOffset == leg.vector.valueCount) {
                "leg ${leg.name} has ${leg.vector.valueCount - nextOffset} row(s) no slot points at - end them with endLeg"
            }
        }
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        checkLegsEnded()
        nodes.add(ArrowFieldNode(valueCount.toLong(), -1))
        typeBuffer.unloadBuffer(buffers, valueCount.toLong())
        offsetBuffer.unloadBuffer(buffers, valueCount.toLong() * Int.SIZE_BYTES)

        legs.forEach { it.vector.unloadPage(nodes, buffers) }
    }

    override fun unloadPage(target: Field, unloader: ConformingUnloader) {
        if (target.type !is ArrowType.Union) return unloader.copy(this, target)
        checkLegsEnded()

        val targetLegIdxs = legs.map { leg ->
            target.children.indexOfFirst { it.name == leg.name }.also { if (it < 0) unloader.notInTarget(leg.name, leg.vector, target) }
        }

        unloader.nodes.add(ArrowFieldNode(valueCount.toLong(), -1))

        if (targetLegIdxs == targetLegIdxs.indices.toList()) typeBuffer.unloadBuffer(unloader.buffers, valueCount.toLong())
        else unloader.unloadTypeIds(valueCount) { idx ->
            // a negative type-id is an undefined row, which has no leg
            typeBuffer.getByte(idx).let { if (it < 0) it else targetLegIdxs[it.toInt()].toByte() }
        }

        offsetBuffer.unloadBuffer(unloader.buffers, valueCount.toLong() * Int.SIZE_BYTES)

        for ((idx, leg) in target.children.withIndex()) {
            val legIdx = targetLegIdxs.indexOf(idx)
            if (legIdx >= 0) unloader.unload(legs[legIdx].vector, leg) else unloader.empty(leg)
        }
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        checkLegsEnded()
        out.writeNode(len, -1)

        typeBuffer.writePage(out, startIdx.toLong(), len.toLong())

        // the whole vector is every leg's whole self, so it needs none of the scan below - worth the branch
        // because this is the common case and the scan is per-row where the rest of a page is per-buffer
        if (startIdx == 0 && len == valueCount) {
            offsetBuffer.writePage(out, 0, valueCount.toLong() * Int.SIZE_BYTES)
            legs.forEach { it.vector.write(out) }
            return
        }

        // a leg's offsets ascend by one each time it appears, so its rows within a row range are themselves a row range of that leg
        val legStarts = IntArray(legs.size) { -1 }
        val legLens = IntArray(legs.size)

        for (idx in startIdx until startIdx + len) {
            val typeId = getTypeId(idx).toInt()
            if (typeId < 0) continue

            val offset = getLegOffset(idx)
            if (legStarts[typeId] < 0) legStarts[typeId] = offset

            check(offset == legStarts[typeId] + legLens[typeId]) {
                "non-contiguous DUV leg offsets: leg ${legs[typeId].name}, row $idx"
            }

            legLens[typeId]++
        }

        val offsetBytes = len.toLong() * Int.SIZE_BYTES

        // a range starting at row zero starts every leg at its own row zero, and an absent row already
        // holds the zero this would write (`writeUndefined`), so the offsets are already what we'd rebase to
        if (startIdx == 0)
            offsetBuffer.writePage(out, 0, offsetBytes)
        else
            out.writeBuffer(offsetBytes) { dst ->
                for (i in 0 until len) {
                    val typeId = getTypeId(startIdx + i).toInt()
                    val rebased = if (typeId < 0) 0 else getLegOffset(startIdx + i) - legStarts[typeId]
                    dst.setIntLE(i * Int.SIZE_BYTES, rebased)
                }
            }

        legs.forEachIndexed { typeId, leg ->
            leg.vector.write(out, legStarts[typeId].coerceAtLeast(0), legLens[typeId])
        }
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: throw IllegalStateException("missing node")

        typeBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing type buffer"))
        offsetBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing offset buffer"))
        legs.forEach { it.vector.loadPage(nodes, buffers) }
        reseedNextOffsets()

        valueCount = node.length
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowDenseUnionVector)
        val vc = vec.valueCount

        typeBuffer.loadBuffer(vec.typeBuffer)
        offsetBuffer.loadBuffer(vec.offsetBuffer)

        legs.forEach { it.vector.loadFromArrow(vec.getChild(it.name)) }
        reseedNextOffsets()

        valueCount = vc
    }

    override fun openSlice(al: BufferAllocator) = safelyOpening {
        val legSlices = openAll { legs.safeMap { it.vector.openSlice(al) } }
        val typeSlice = open { typeBuffer.openSlice(al) }
        val offsetSlice = open { offsetBuffer.openSlice(al) }
        DenseUnionVector(al, legs.map { it.name }, legSlices.toList(), typeSlice, offsetSlice, valueCount)
    }

    override fun maybePromote(al: BufferAllocator, targetType: ArrowType, targetNullable: Boolean) = apply {
        if (targetType != arrowType)
            legFor(targetType, targetNullable)
    }

    override fun clear() {
        typeBuffer.clear()
        offsetBuffer.clear()
        legs.forEach { it.vector.clear() }
        reseedNextOffsets()
        valueCount = 0
    }

    override fun close() {
        typeBuffer.close()
        offsetBuffer.close()
        legs.forEach { it.vector.close() }
        repeat(nextOffsets.size()) { nextOffsets[it] = 0 }
        valueCount = 0
    }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) {
        val n = sel?.size ?: valueCount
        val start = out.valueCount
        out.writeHashes(null, n, mask) { NULL_HASH_CODE }

        val legSlots = Array(legs.size) { IntArrayList() }
        val legOffsets = Array(legs.size) { IntArrayList() }

        for (slot in 0 until n) {
            if (mask != null && !mask.isSet(slot)) continue
            val idx = if (sel == null) slot else sel[slot]
            val typeId = getTypeId(idx).toInt()
            if (typeId < 0) continue
            legSlots[typeId].add(slot)
            legOffsets[typeId].add(getLegOffset(idx))
        }

        IntVector.open(al, false).use { legHashes ->
            for ((typeId, leg) in legs.withIndex()) {
                val slots = legSlots[typeId]
                if (slots.isEmpty) continue

                legHashes.clear()
                leg.vector.hashTo(legHashes, al, hasher, legOffsets[typeId].toArray())
                for (i in 0 until slots.size()) out[start + slots[i]] = legHashes.getInt(i)
            }
        }
    }
}

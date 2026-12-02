package xtdb.arrow

import com.carrotsearch.hppc.IntArrayList
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import xtdb.InternalApi
import xtdb.TaggedValue
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.fromLegs
import xtdb.arrow.agg.GroupMapping
import xtdb.arrow.metadata.MetadataFlavour
import xtdb.arrow.metadata.MetadataFlavour.Companion.translatingRows
import xtdb.api.error.Unsupported
import xtdb.hash.perRowHashes
import xtdb.kw
import xtdb.util.Hasher
import xtdb.util.safeMap
import xtdb.util.safelyOpening
import java.nio.ByteBuffer
import java.util.BitSet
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
     * One of this union's legs: write values into [raw], then [endLeg] them to give them slots in the union.
     */
    inner class Leg internal constructor(
        override val name: String, override val typeId: Byte, val raw: Vector
    ) : VectorWriter.LegWriter {
        override val vector: VectorWriter get() = LegVector(typeId, raw)

        /**
         * Appends [count] slots pointing at this leg's next [count] rows not yet pointed at, in order.
         *
         * Throws if [raw] holds fewer than [count] such rows.
         */
        @JvmOverloads
        fun endLeg(count: Int = 1) = this@DenseUnionVector.endLeg(typeId.toInt(), count)
    }

    private val legs = legNames.zip(legVectors).mapIndexedTo(mutableListOf()) { typeId, (name, vector) ->
        Leg(name, typeId.toByte(), vector)
    }

    private val nextOffsets = IntArrayList().apply { legs.forEach { add(it.raw.valueCount) } }

    private fun reseedNextOffsets() {
        legs.forEach { nextOffsets[it.typeId.toInt()] = it.raw.valueCount }
    }

    override val vectors: Iterable<Vector> get() = legs.asSequence().map { it.raw }.asIterable()
    override val childFields get() = legs.map { it.raw.toField(it.name) }

    internal class LegReader(
        override val valueCount: Int,
        private val typeBuffer: ExtensibleBuffer, private val offsetBuffer: ExtensibleBuffer,
        private val closeBuffers: Boolean,
        val typeId: Byte, val inner: VectorReader, val nested: Boolean = false
    ) : VectorReader {
        override val nullable get() = inner.nullable
        override val arrowType: ArrowType get() = inner.arrowType
        override fun toField(name: String) = inner.toField(name)
        override val childFields get() = inner.childFields
        override val type: VectorType get() = inner.type

        private fun unionTypeId(idx: Int) = typeBuffer.getByte(idx)
        fun getOffset(idx: Int) = offsetBuffer.getInt(idx)

        override fun isNull(idx: Int) = unionTypeId(idx) != typeId || inner.isNull(getOffset(idx))
        override fun getBoolean(idx: Int) = inner.getBoolean(getOffset(idx))
        override fun getByte(idx: Int) = inner.getByte(getOffset(idx))
        override fun getShort(idx: Int) = inner.getShort(getOffset(idx))
        override fun getInt(idx: Int) = inner.getInt(getOffset(idx))
        override fun getLong(idx: Int) = inner.getLong(getOffset(idx))
        override fun getFloat(idx: Int) = inner.getFloat(getOffset(idx))
        override fun getDouble(idx: Int) = inner.getDouble(getOffset(idx))
        override fun getAsLong(idx: Int) = inner.getAsLong(getOffset(idx))
        override fun getAsDouble(idx: Int) = inner.getAsDouble(getOffset(idx))
        override fun getBytes(idx: Int): ByteBuffer = inner.getBytes(getOffset(idx))
        override fun getObject(idx: Int, keyFn: IKeyFn<*>) = inner.getObject(getOffset(idx), keyFn)

        override fun hashCode(idx: Int, hasher: Hasher) = inner.hashCode(getOffset(idx), hasher)

        override val listElements get() = inner.listElements

        override fun getListCount(idx: Int) = inner.getListCount(getOffset(idx))
        override fun getListStartIndex(idx: Int) = inner.getListStartIndex(getOffset(idx))

        override val fieldNames: Set<String>? get() = inner.fieldNames
        override val legNames get() = inner.legNames

        override val mapKeys get() = inner.mapKeys
        override val mapValues get() = inner.mapValues

        override fun getLeg(idx: Int) = inner.getLeg(getOffset(idx))

        override fun rowCopier(dest: VectorWriter): RowCopier {
            val innerCopier = inner.rowCopier(dest)
            return RowCopier { srcIdx -> innerCopier.copyRow(getOffset(srcIdx)) }
        }

        override fun valueReader(): RowValueReader {
            val inner = inner.valueReader()
            val offLegReader = ValueReader.ForVector(this)

            return object : RowValueReader {
                lateinit var rdr: ValueReader

                private val rowCount = valueCount
                override fun hasNext() = pos + 1 < rowCount

                override var pos: Int = -1
                    set(value) {
                        field = value
                        rdr =
                            if (unionTypeId(value) == typeId) inner.also { it.pos = getOffset(value) }
                            else offLegReader.also { it.pos = value }
                    }

                override val leg get() = rdr.leg
                override val isNull get() = rdr.isNull
                override fun readBoolean() = rdr.readBoolean()
                override fun readByte() = rdr.readByte()
                override fun readShort() = rdr.readShort()
                override fun readInt() = rdr.readInt()
                override fun readLong() = rdr.readLong()
                override fun readFloat() = rdr.readFloat()
                override fun readDouble() = rdr.readDouble()
                override fun readAsLong() = rdr.readAsLong()
                override fun readAsDouble() = rdr.readAsDouble()
                override fun readBytes() = rdr.readBytes()
                override fun readObject(keyFn: IKeyFn<*>) = rdr.readObject(keyFn)
                override fun readList() = rdr.readList()
                override fun readStruct() = rdr.readStruct()
            }
        }

        override fun select(idxs: IntArray): VectorReader =
            inner.select(IntArray(idxs.size) { selIdx -> getOffset(idxs[selIdx]) })

        override fun openSlice(al: BufferAllocator): VectorReader = safelyOpening {
            val typeSlice = open { typeBuffer.openSlice(al) }
            val offsetSlice = open { offsetBuffer.openSlice(al) }
            val innerSlice = open { inner.openSlice(al) }
            LegReader(valueCount, typeSlice, offsetSlice, true, typeId, innerSlice, nested)
        }

        /**
         * The leg's flavours read the leg's rows, while this reader's rows are the union's,
         * so a mask or selection over the union's rows reaches them as the leg rows it selects.
         */
        override val metadataFlavours: Collection<MetadataFlavour>
            get() = inner.metadataFlavours.map { it.translatingRows(::legMask, ::legSel) }

        private fun legSel(sel: IntArray): IntArray {
            val legRows = IntArray(sel.size)
            var n = 0
            for (idx in sel) if (unionTypeId(idx) == typeId) legRows[n++] = getOffset(idx)
            return legRows.copyOf(n)
        }

        private fun legMask(mask: Mask): Mask {
            val legRowCount = inner.valueCount
            if (mask.cardinality == mask.rowCount) return Mask.all(legRowCount)

            val legRows = BitSet()
            repeat(mask.rowCount) { idx ->
                if (mask.isSet(idx) && unionTypeId(idx) == typeId) legRows.set(getOffset(idx))
            }

            // `toLongArray` drops trailing zero words, so pad back out to the one word per 64 leg rows that `ofWords` requires
            return Mask.ofWords(legRows.toLongArray().copyOf((legRowCount + 63) ushr 6), legRowCount)
        }

        override fun close() {
            if (closeBuffers) {
                typeBuffer.close()
                offsetBuffer.close()
                inner.close()
            }
        }

        override val asList get() = inner.asList
    }

    internal inner class LegVector(
        internal val typeId: Byte, internal val inner: VectorWriter, private val nested: Boolean = false,
        internal val reader: LegReader = LegReader(valueCount, typeBuffer, offsetBuffer, false, typeId, inner, nested)
    ) : VectorReader by reader, VectorWriter {

        override val listElements get() = inner.listElements

        override fun fieldVectorOrNull(name: String) =
            inner.fieldVectorOrNull(name)?.let { LegVector(typeId, it, true) }

        override fun fieldVector(name: String) = fieldVectorOrNull(name) ?: error("missing vector: $name")

        override fun fieldVector(name: String, arrowType: ArrowType, nullable: Boolean) =
            LegVector(typeId, inner.fieldVector(name, arrowType, nullable), true)

        private fun nested(leg: VectorWriter.LegWriter): VectorWriter.LegWriter = object : VectorWriter.LegWriter {
            override val name = leg.name
            override val typeId = leg.typeId
            override val vector = LegVector(this@LegVector.typeId, leg.vector, true)
        }

        override fun legForOrNull(name: String) = inner.legForOrNull(name)?.let(::nested)

        override fun legFor(name: String) = legForOrNull(name) ?: error("missing leg: $name")

        override fun legFor(name: String, arrowType: ArrowType, nullable: Boolean) =
            nested(inner.legFor(name, arrowType, nullable))

        override val mapKeys get() = inner.mapKeys
        override val mapValues get() = inner.mapValues

        private inline fun writeThenEnd(write: VectorWriter.() -> Unit) {
            inner.write()
            if (!nested) endLeg(typeId.toInt(), 1)
        }

        override fun ensureCapacity(valueCount: Int) = inner.ensureCapacity(valueCount)

        override fun writeUndefined() = writeThenEnd { writeUndefined() }
        override fun writeNull() = writeThenEnd { writeNull() }

        override fun writeBoolean(v: Boolean) = writeThenEnd { writeBoolean(v) }
        override fun writeByte(v: Byte) = writeThenEnd { writeByte(v) }
        override fun writeShort(v: Short) = writeThenEnd { writeShort(v) }
        override fun writeInt(v: Int) = writeThenEnd { writeInt(v) }
        override fun writeLong(v: Long) = writeThenEnd { writeLong(v) }
        override fun writeFloat(v: Float) = writeThenEnd { writeFloat(v) }
        override fun writeDouble(v: Double) = writeThenEnd { writeDouble(v) }

        override fun writeBytes(v: ByteBuffer) = writeThenEnd { writeBytes(v) }
        override fun writeObject(obj: Any?) = writeThenEnd { writeObject(obj) }

        override fun writeValue0(v: ValueReader) = writeThenEnd { writeValue0(v) }

        override fun endStruct() = writeThenEnd { endStruct() }

        override fun getListElements(arrowType: ArrowType, nullable: Boolean) = inner.getListElements(arrowType, nullable)
        override fun endList() = writeThenEnd { endList() }

        override fun getMapKeys(arrowType: ArrowType, nullable: Boolean) = inner.getMapKeys(arrowType, nullable)
        override fun getMapValues(arrowType: ArrowType, nullable: Boolean) = inner.getMapValues(arrowType, nullable)

        override fun openSlice(al: BufferAllocator) = reader.openSlice(al)
        override fun valueReader() = reader.valueReader()

        internal fun rowCopierFrom(src: VectorReader): RowCopier {
            val innerCopier = src.rowCopier(inner)
            return RowCopier { srcIdx -> writeThenEnd { innerCopier.copyRow(srcIdx) } }
        }

        override fun clear() = inner.clear()
        override fun close() = reader.close()
    }

    override fun getTypeId(idx: Int) = typeBuffer.getByte(idx)
    internal fun typeIds() = (0 until valueCount).map { typeBuffer.getByte(it) }

    override fun getLegOffset(idx: Int) = offsetBuffer.getInt(idx)
    internal fun offsets() = (0 until valueCount).map { offsetBuffer.getInt(it) }

    internal val legCount get() = legs.size
    internal fun legAt(typeId: Int): Vector = legs[typeId].raw

    private fun leg(idx: Int) = getTypeId(idx).takeIf { it >= 0 }?.let { legs[it.toInt()].raw }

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
        check(legStart + count <= leg.raw.valueCount) {
            "can't end $count more row(s) of leg ${leg.name}: $legStart of its ${leg.raw.valueCount} already ended"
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
        leg.raw.writeNull()
        leg.endLeg()
    }

    override fun getObject(idx: Int, keyFn: IKeyFn<*>): Any? {
        val typeId = getTypeId(idx).toInt()
        check(typeId >= 0) { "no leg for index $idx" }
        val leg = legs[typeId]
        val value = leg.raw.getObject(getLegOffset(idx), keyFn)

        return if (leg.name == leg.raw.arrowType.toLeg()) value else TaggedValue(leg.name.kw, value)
    }

    override fun writeObject(obj: Any?) {
        val leg = if (obj is TaggedValue) {
            val value = obj.value
            legFor(obj.tag.sym.toString(), value.toArrowType(), value == null)
                .also { it.raw.writeObject(value) }
        } else {
            legFor(obj.toArrowType(), false)
                .also { it.raw.writeObject(obj) }
        }

        leg.endLeg()
    }

    // DUV overrides the nullable one because DUVs themselves can't be null.
    override fun writeValue(v: ValueReader) {
        val leg = legFor(v.leg!!)
        leg.raw.writeValue(v)
        leg.endLeg()
    }

    override fun writeValue0(v: ValueReader) = throw UnsupportedOperationException()

    override fun getLeg(idx: Int) = getTypeId(idx).takeIf { it >= 0 }?.let { legs[it.toInt()].name }

    override val legNames: Set<String> get() = legs.mapTo(linkedSetOf()) { it.name }

    override fun legForOrNull(name: String): Leg? = legs.find { it.name == name }

    /**
     * The leg named [name], creating it if there isn't one, without appending a slot: write to its [Leg.raw], then [Leg.endLeg] it.
     *
     * An existing leg keeps its type, and throws if asked for another; it widens to nullable in place if [nullable].
     */
    override fun legFor(name: String, arrowType: ArrowType, nullable: Boolean): Leg {
        legs.find { it.name == name }?.let { leg ->
            if (leg.raw.arrowType != arrowType) throw Unsupported("cannot promote DUV leg")
            leg.raw.nullable = leg.raw.nullable || nullable
            return leg
        }

        return Leg(name, legs.size.toByte(), allocator.openVector(arrowType, nullable))
            .also { legs.add(it); nextOffsets.add(0) }
    }

    operator fun get(name: String) = legFor(name).vector

    fun legFor(arrowType: ArrowType, nullable: Boolean) = legFor(arrowType.toLeg(), arrowType, nullable)

    override fun valueReader(): RowValueReader {
        val legReaders = Array(legs.size) { legs[it].raw.valueReader() }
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

    override val metadataFlavours: Collection<MetadataFlavour>
        get() = legs.flatMap { LegReader(valueCount, typeBuffer, offsetBuffer, false, it.typeId, it.raw).metadataFlavours }

    override fun hashCode(idx: Int, hasher: Hasher) = leg(idx)!!.hashCode(getLegOffset(idx), hasher)

    override fun rowCopier0(src: VectorReader): RowCopier =
        when (src) {
            is DenseUnionVector -> {
                val destTypeIds = IntArray(src.legs.size) { srcTypeId ->
                    val srcLeg = src.legs[srcTypeId]
                    legFor(srcLeg.name, srcLeg.raw.arrowType, srcLeg.raw.nullable).typeId.toInt()
                }
                val legCopiers = Array(destTypeIds.size) { src.legs[it].raw.rowCopier(legs[destTypeIds[it]].raw) }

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
                            val srcLegCount = src.legs[srcTypeId].raw.valueCount
                            legCopier.copyRange(0, srcLegCount)
                            nextOffsets[destTypeIds[srcTypeId]] += srcLegCount
                        }

                        valueCount = destStart + len
                    }
                }
            }

            else -> {
                val leg = legFor(src.arrowType.toLeg(), src.arrowType, src.nullable)
                val legCopier = src.rowCopier(leg.raw)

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
                val copier = legs.first().raw.rowCopier(dest)
                RowCopier { srcIdx -> copier.copyRow(getLegOffset(srcIdx)) }
            }

            legs.size == 2 && legs.filter { it.raw.arrowType == NULL_TYPE }.size == 1 -> {
                val copier = legs.first { it.raw.arrowType != NULL_TYPE }.raw.rowCopier(dest)

                RowCopier { srcIdx ->
                    if (isNull(srcIdx)) dest.writeNull() else copier.copyRow(getLegOffset(srcIdx))
                }
            }

            else -> super.rowCopier(dest)
        }

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        val offsets = IntArray(mask.rowCount)
        val legMasks = Array(legs.size) { Mask.Builder(mask.rowCount) }

        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            offsets[i] = getLegOffset(idx)
            legMasks[getTypeId(idx).toInt()].add(i)
        }

        legs.forEachIndexed { typeId, leg ->
            leg.raw.sumInto(outVec, groupMapping, offsets, legMasks[typeId].build())
        }
    }

    private fun checkLegsEnded() {
        legs.forEach { leg ->
            val nextOffset = nextOffsets[leg.typeId.toInt()]
            check(nextOffset == leg.raw.valueCount) {
                "leg ${leg.name} has ${leg.raw.valueCount - nextOffset} row(s) no slot points at - end them with endLeg"
            }
        }
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        checkLegsEnded()
        nodes.add(ArrowFieldNode(valueCount.toLong(), -1))
        typeBuffer.unloadBuffer(buffers, valueCount.toLong())
        offsetBuffer.unloadBuffer(buffers, valueCount.toLong() * Int.SIZE_BYTES)

        legs.forEach { it.raw.unloadPage(nodes, buffers) }
    }

    override fun unloadPage(target: Field, unloader: ConformingUnloader) {
        if (target.type !is ArrowType.Union) return unloader.copy(this, target)
        checkLegsEnded()

        val targetLegIdxs = legs.map { leg ->
            target.children.indexOfFirst { it.name == leg.name }.also { if (it < 0) unloader.notInTarget(leg.name, leg.raw, target) }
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
            if (legIdx >= 0) unloader.unload(legs[legIdx].raw, leg) else unloader.empty(leg)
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
            legs.forEach { it.raw.write(out) }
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
            leg.raw.write(out, legStarts[typeId].coerceAtLeast(0), legLens[typeId])
        }
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: throw IllegalStateException("missing node")

        typeBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing type buffer"))
        offsetBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing offset buffer"))
        legs.forEach { it.raw.loadPage(nodes, buffers) }
        reseedNextOffsets()

        valueCount = node.length
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowDenseUnionVector)
        val vc = vec.valueCount

        typeBuffer.loadBuffer(vec.typeBuffer)
        offsetBuffer.loadBuffer(vec.offsetBuffer)

        legs.forEach { it.raw.loadFromArrow(vec.getChild(it.name)) }
        reseedNextOffsets()

        valueCount = vc
    }

    override fun openSlice(al: BufferAllocator) = safelyOpening {
        val legSlices = openAll { legs.safeMap { it.raw.openSlice(al) } }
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
        legs.forEach { it.raw.clear() }
        reseedNextOffsets()
        valueCount = 0
    }

    override fun close() {
        typeBuffer.close()
        offsetBuffer.close()
        legs.forEach { it.raw.close() }
        repeat(nextOffsets.size()) { nextOffsets[it] = 0 }
        valueCount = 0
    }

    override fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?) = perRowHashes(this, out, sel, hasher)
}

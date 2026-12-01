package xtdb.arrow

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

    /** A leg is named by the union that holds it: its type id indexes both lists. */
    private val names = legNames.toMutableList()
    private val legVectors = legVectors.toMutableList()

    override val vectors: Iterable<Vector> get() = legVectors
    override val childFields get() = legVectors.mapIndexed { typeId, leg -> leg.toField(names[typeId]) }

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

        override val keyNames: Set<String>? get() = inner.keyNames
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
            get() = inner.metadataFlavours.translatingLegRows(typeBuffer, offsetBuffer, typeId, inner)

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

        override fun vectorForOrNull(name: String) =
            inner.vectorForOrNull(name)?.let { LegVector(typeId, it, true) }

        override fun vectorFor(name: String) = vectorForOrNull(name) ?: error("missing vector: $name")
        override fun get(name: String) = vectorFor(name)

        override fun vectorFor(name: String, arrowType: ArrowType, nullable: Boolean) =
            LegVector(typeId, inner.vectorFor(name, arrowType, nullable), true)

        override val mapKeys get() = inner.mapKeys
        override val mapValues get() = inner.mapValues

        private fun writeValueThen(): VectorWriter {
            if (!nested) appendSlot(typeId, inner.valueCount)

            return inner
        }

        override fun ensureCapacity(valueCount: Int) = inner.ensureCapacity(valueCount)

        override fun writeUndefined() = writeValueThen().writeUndefined()
        override fun writeNull() = writeValueThen().writeNull()

        override fun writeBoolean(v: Boolean) = writeValueThen().writeBoolean(v)
        override fun writeByte(v: Byte) = writeValueThen().writeByte(v)
        override fun writeShort(v: Short) = writeValueThen().writeShort(v)
        override fun writeInt(v: Int) = writeValueThen().writeInt(v)
        override fun writeLong(v: Long) = writeValueThen().writeLong(v)
        override fun writeFloat(v: Float) = writeValueThen().writeFloat(v)
        override fun writeDouble(v: Double) = writeValueThen().writeDouble(v)

        override fun writeBytes(v: ByteBuffer) = writeValueThen().writeBytes(v)
        override fun writeObject(obj: Any?) = writeValueThen().writeObject(obj)

        override fun writeValue0(v: ValueReader) = writeValueThen().writeValue0(v)

        override fun endStruct() = writeValueThen().endStruct()

        override fun getListElements(arrowType: ArrowType, nullable: Boolean) = inner.getListElements(arrowType, nullable)
        override fun endList() = writeValueThen().endList()

        override fun getMapKeys(arrowType: ArrowType, nullable: Boolean) = inner.getMapKeys(arrowType, nullable)
        override fun getMapValues(arrowType: ArrowType, nullable: Boolean) = inner.getMapValues(arrowType, nullable)

        override fun openSlice(al: BufferAllocator) = reader.openSlice(al)
        override fun valueReader() = reader.valueReader()

        fun rowCopierFrom(src: VectorReader): RowCopier {
            val innerCopier = src.rowCopier(inner)
            return RowCopier { srcIdx -> writeValueThen(); innerCopier.copyRow(srcIdx) }
        }

        override fun clear() = inner.clear()
        override fun close() = reader.close()
    }

    override fun getTypeId(idx: Int) = typeBuffer.getByte(idx)
    internal fun typeIds() = (0 until valueCount).map { typeBuffer.getByte(it) }

    internal fun getOffset(idx: Int) = offsetBuffer.getInt(idx)
    internal fun offsets() = (0 until valueCount).map { offsetBuffer.getInt(it) }

    internal val legCount get() = legVectors.size
    internal fun legAt(typeId: Int): Vector = legVectors[typeId]

    private fun leg(idx: Int) = getTypeId(idx).takeIf { it >= 0 }?.let { legVectors[it.toInt()] }

    override fun isNull(idx: Int) = leg(idx)?.isNull(getOffset(idx)) ?: true

    override fun getBoolean(idx: Int): Boolean = leg(idx)!!.getBoolean(getOffset(idx))
    override fun getByte(idx: Int): Byte = leg(idx)!!.getByte(getOffset(idx))
    override fun getShort(idx: Int): Short = leg(idx)!!.getShort(getOffset(idx))
    override fun getInt(idx: Int): Int = leg(idx)!!.getInt(getOffset(idx))
    override fun getLong(idx: Int): Long = leg(idx)!!.getLong(getOffset(idx))
    override fun getFloat(idx: Int): Float = leg(idx)!!.getFloat(getOffset(idx))
    override fun getDouble(idx: Int): Double = leg(idx)!!.getDouble(getOffset(idx))
    override fun getAsLong(idx: Int): Long = leg(idx)!!.getAsLong(getOffset(idx))
    override fun getAsDouble(idx: Int): Double = leg(idx)!!.getAsDouble(getOffset(idx))
    override fun getBytes(idx: Int): ByteBuffer = leg(idx)!!.getBytes(getOffset(idx))

    override fun getListCount(idx: Int) = leg(idx)!!.getListCount(getOffset(idx))
    override fun getListStartIndex(idx: Int) = leg(idx)!!.getListStartIndex(getOffset(idx))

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

    override fun writeUndefined() = appendSlot(-1, 0)

    override fun writeNull() {
        writeLegThen(legTypeId(NULL_TYPE.toLeg(), NULL_TYPE, true)).writeNull()
    }

    override fun getObject(idx: Int, keyFn: IKeyFn<*>): Any? {
        val typeId = getTypeId(idx).toInt()
        check(typeId >= 0) { "no leg for index $idx" }
        val legName = names[typeId]
        val leg = legVectors[typeId]
        val value = leg.getObject(getOffset(idx), keyFn)

        return if (legName == leg.arrowType.toLeg()) value else TaggedValue(legName.kw, value)
    }

    override fun writeObject(obj: Any?) {
        val arrowType = obj.toArrowType()
        writeLegThen(legTypeId(arrowType.toLeg(), arrowType, false)).writeObject(obj)
    }

    // DUV overrides the nullable one because DUVs themselves can't be null.
    override fun writeValue(v: ValueReader) {
        val name = v.leg!!
        val typeId = names.indexOf(name)
        check(typeId >= 0) { "missing vector: $name" }

        val leg = writeLegThen(typeId)
        if (v.isNull) leg.writeNull() else leg.writeValue0(v)
    }

    override fun writeValue0(v: ValueReader) = throw UnsupportedOperationException()

    override fun getLeg(idx: Int) = getTypeId(idx).takeIf { it >= 0 }?.let { names[it.toInt()] }

    override val legNames: Set<String> get() = names.toCollection(linkedSetOf())

    override fun vectorForOrNull(name: String): VectorWriter? {
        val typeId = names.indexOf(name)
        return if (typeId < 0) null else LegVector(typeId.toByte(), legVectors[typeId])
    }

    private fun legTypeId(name: String, arrowType: ArrowType, nullable: Boolean): Int {
        val existing = names.indexOf(name)
        if (existing >= 0) {
            val leg = legVectors[existing]
            if (leg.arrowType != arrowType) throw Unsupported("cannot promote DUV leg")
            leg.nullable = leg.nullable || nullable

            return existing
        }

        val typeId = legVectors.size
        allocator.openVector(arrowType, nullable).also { names.add(name); legVectors.add(it) }
        return typeId
    }

    private fun writeLegThen(typeId: Int): Vector {
        val leg = legVectors[typeId]
        appendSlot(typeId.toByte(), leg.valueCount)
        return leg
    }

    override fun vectorFor(name: String, arrowType: ArrowType, nullable: Boolean): VectorWriter {
        val typeId = legTypeId(name, arrowType, nullable)
        return LegVector(typeId.toByte(), legVectors[typeId])
    }

    fun vectorFor(arrowType: ArrowType, nullable: Boolean) = vectorFor(arrowType.toLeg(), arrowType, nullable)

    override fun valueReader(): RowValueReader {
        val legReaders = Array(legVectors.size) { legVectors[it].valueReader() }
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
                        leg = names[typeId]
                        legReader = legReaders[typeId].also { it.pos = getOffset(value) }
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
        get() = legVectors.flatMapIndexed { typeId, leg ->
            leg.metadataFlavours.translatingLegRows(typeBuffer, offsetBuffer, typeId.toByte(), leg)
        }

    override fun hashCode(idx: Int, hasher: Hasher) = leg(idx)!!.hashCode(getOffset(idx), hasher)

    override fun rowCopier0(src: VectorReader): RowCopier =
        when {
            src is DenseUnionVector -> {
                class LegCopier(val src: VectorReader, val dest: Vector) {
                    val innerCopier = this.src.rowCopier(this.dest)
                }

                object : RowCopier {
                    val pairs = src.legVectors.mapIndexed { typeId, leg ->
                        leg to legTypeId(src.names[typeId], leg.arrowType, leg.nullable)
                    }
                    val destTypeIds = ByteArray(pairs.size) { pairs[it].second.toByte() }
                    val copiers = pairs.map { (srcLeg, destTypeId) -> LegCopier(srcLeg, legVectors[destTypeId]) }

                    override fun copyRow(srcIdx: Int) {
                        val typeId = src.getTypeId(srcIdx).toInt()
                        if (typeId < 0) {
                            writeUndefined()
                        } else {
                            val legCopier = copiers[typeId]
                            appendSlot(destTypeIds[typeId], legCopier.dest.valueCount)
                            legCopier.innerCopier.copyRow(src.getOffset(srcIdx))
                        }
                    }

                    override fun copyRows(sel: IntArray) {
                        val destTypeBuffer = this@DenseUnionVector.typeBuffer
                        val destOffsetBuffer = this@DenseUnionVector.offsetBuffer

                        val legSelSizes = IntArray(copiers.size)
                        for (srcIdx in sel) {
                            val srcTypeId = src.getTypeId(srcIdx).toInt()
                            if (srcTypeId >= 0) legSelSizes[srcTypeId]++
                        }

                        val legSels = Array(copiers.size) { IntArray(legSelSizes[it]) }
                        val legSelIdxs = IntArray(copiers.size)
                        val destOffsets = IntArray(copiers.size) { copiers[it].dest.valueCount }

                        val destStart = this@DenseUnionVector.valueCount
                        ensureCapacity(destStart + sel.size)

                        for ((i, srcIdx) in sel.withIndex()) {
                            val destIdx = destStart + i
                            val srcTypeId = src.getTypeId(srcIdx).toInt()
                            if (srcTypeId < 0) {
                                destTypeBuffer[destIdx] = (-1).toByte()
                                destOffsetBuffer[destIdx] = 0
                            } else {
                                val legSelIdx = legSelIdxs[srcTypeId]++
                                destTypeBuffer[destIdx] = destTypeIds[srcTypeId]
                                destOffsetBuffer[destIdx] = destOffsets[srcTypeId] + legSelIdx
                                legSels[srcTypeId][legSelIdx] = src.getOffset(srcIdx)
                            }
                        }

                        copiers.forEachIndexed { srcTypeId, legCopier -> legCopier.innerCopier.copyRows(legSels[srcTypeId]) }

                        this@DenseUnionVector.valueCount = destStart + sel.size
                    }

                    override fun copyRange(startIdx: Int, len: Int) {
                        if (startIdx == 0 && len == src.valueCount) {
                            val srcTypeBuffer = src.typeBuffer
                            val destTypeBuffer = this@DenseUnionVector.typeBuffer
                            val srcOffsetBuffer = src.offsetBuffer
                            val destOffsetBuffer = this@DenseUnionVector.offsetBuffer
                            val destOffsets = IntArray(copiers.size) { copiers[it].dest.valueCount }

                            val destStart = this@DenseUnionVector.valueCount
                            ensureCapacity(destStart + len)

                            repeat(len) { srcIdx ->
                                val destIdx = destStart + srcIdx
                                val srcTypeId = srcTypeBuffer.getByte(srcIdx).toInt()
                                if (srcTypeId < 0) {
                                    destTypeBuffer[destIdx] = (-1).toByte()
                                    destOffsetBuffer[destIdx] = 0
                                } else {
                                    destTypeBuffer[destIdx] = destTypeIds[srcTypeId]
                                    destOffsetBuffer[destIdx] = srcOffsetBuffer.getInt(srcIdx) + destOffsets[srcTypeId]
                                }
                            }

                            copiers.forEach {
                                it.innerCopier.copyRange(0, it.src.valueCount)
                            }

                            this@DenseUnionVector.valueCount = destStart + len
                        } else {
                            copyRows(IntArray(len) { startIdx + it })
                        }
                    }
                }}
            

            else -> {
                val typeId = legTypeId(src.arrowType.toLeg(), src.arrowType, src.nullable).toByte()
                val leg = legVectors[typeId.toInt()]
                val legCopier = src.rowCopier(leg)

                object : RowCopier {
                    private inline fun copyThenAppendSlots(n: Int, copyToLeg: () -> Unit) {
                        val destStart = valueCount
                        val legStart = leg.valueCount
                        copyToLeg()
                        ensureCapacity(destStart + n)
                        repeat(n) { i ->
                            typeBuffer[destStart + i] = typeId
                            offsetBuffer[destStart + i] = legStart + i
                        }
                        valueCount = destStart + n
                    }

                    override fun copyRow(srcIdx: Int) = copyThenAppendSlots(1) { legCopier.copyRow(srcIdx) }

                    override fun copyRows(sel: IntArray) = copyThenAppendSlots(sel.size) { legCopier.copyRows(sel) }

                    override fun copyRange(startIdx: Int, len: Int) =
                        copyThenAppendSlots(len) { legCopier.copyRange(startIdx, len) }
                }
            }
        }

    override fun rowCopier(dest: VectorWriter) =
        when {
            legVectors.size == 1 -> {
                val copier = legVectors.first().rowCopier(dest)
                RowCopier { srcIdx -> copier.copyRow(getOffset(srcIdx)) }
            }

            legVectors.size == 2 && legVectors.filter { it.arrowType == NULL_TYPE }.size == 1 -> {
                val copier = legVectors.first { it.arrowType != NULL_TYPE }.rowCopier(dest)

                RowCopier { srcIdx ->
                    if (isNull(srcIdx)) dest.writeNull() else copier.copyRow(getOffset(srcIdx))
                }
            }

            else -> super.rowCopier(dest)
        }

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        val offsets = IntArray(mask.rowCount)
        val legMasks = Array(legVectors.size) { Mask.Builder(mask.rowCount) }

        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            offsets[i] = getOffset(idx)
            legMasks[getTypeId(idx).toInt()].add(i)
        }

        legVectors.forEachIndexed { typeId, leg ->
            leg.sumInto(outVec, groupMapping, offsets, legMasks[typeId].build())
        }
    }

    override fun unloadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        nodes.add(ArrowFieldNode(valueCount.toLong(), -1))
        typeBuffer.unloadBuffer(buffers, valueCount.toLong())
        offsetBuffer.unloadBuffer(buffers, valueCount.toLong() * Int.SIZE_BYTES)

        legVectors.forEach { it.unloadPage(nodes, buffers) }
    }

    override fun unloadPage(target: Field, unloader: ConformingUnloader) {
        if (target.type !is ArrowType.Union) return unloader.copy(this, target)

        val targetLegIdxs = legVectors.mapIndexed { typeId, leg ->
            target.children.indexOfFirst { it.name == names[typeId] }.also { if (it < 0) unloader.notInTarget(names[typeId], leg, target) }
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
            if (legIdx >= 0) unloader.unload(legVectors[legIdx], leg) else unloader.empty(leg)
        }
    }

    @InternalApi
    override fun write(out: PageOutput, startIdx: Int, len: Int) {
        out.writeNode(len, -1)

        typeBuffer.writePage(out, startIdx.toLong(), len.toLong())

        // the whole vector is every leg's whole self, so it needs none of the scan below - worth the branch
        // because this is the common case and the scan is per-row where the rest of a page is per-buffer
        if (startIdx == 0 && len == valueCount) {
            offsetBuffer.writePage(out, 0, valueCount.toLong() * Int.SIZE_BYTES)
            legVectors.forEach { it.write(out) }
            return
        }

        // every write to a leg appends to it, so a leg's offsets ascend by one
        // each time it appears, and its rows within a row range are themselves a row range of that leg
        val legStarts = IntArray(legVectors.size) { -1 }
        val legLens = IntArray(legVectors.size)

        for (idx in startIdx until startIdx + len) {
            val typeId = getTypeId(idx).toInt()
            if (typeId < 0) continue

            val offset = getOffset(idx)
            if (legStarts[typeId] < 0) legStarts[typeId] = offset

            check(offset == legStarts[typeId] + legLens[typeId]) {
                "non-contiguous DUV leg offsets: leg ${names[typeId]}, row $idx"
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
                    val rebased = if (typeId < 0) 0 else getOffset(startIdx + i) - legStarts[typeId]
                    dst.setIntLE(i * Int.SIZE_BYTES, rebased)
                }
            }

        legVectors.forEachIndexed { typeId, leg ->
            leg.write(out, legStarts[typeId].coerceAtLeast(0), legLens[typeId])
        }
    }

    override fun loadPage(nodes: MutableList<ArrowFieldNode>, buffers: MutableList<ArrowBuf>) {
        val node = nodes.removeFirstOrNull() ?: throw IllegalStateException("missing node")

        typeBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing type buffer"))
        offsetBuffer.loadBuffer(buffers.removeFirstOrNull() ?: throw IllegalStateException("missing offset buffer"))
        legVectors.forEach { it.loadPage(nodes, buffers) }

        valueCount = node.length
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is ArrowDenseUnionVector)
        val vc = vec.valueCount

        typeBuffer.loadBuffer(vec.typeBuffer)
        offsetBuffer.loadBuffer(vec.offsetBuffer)

        legVectors.forEachIndexed { typeId, leg -> leg.loadFromArrow(vec.getChild(names[typeId])) }

        valueCount = vc
    }

    override fun openSlice(al: BufferAllocator) = safelyOpening {
        val legSlices = openAll { legVectors.safeMap { it.openSlice(al) } }
        val typeSlice = open { typeBuffer.openSlice(al) }
        val offsetSlice = open { offsetBuffer.openSlice(al) }
        DenseUnionVector(al, names, legSlices.toList(), typeSlice, offsetSlice, valueCount)
    }

    override fun maybePromote(al: BufferAllocator, targetType: ArrowType, targetNullable: Boolean) = apply {
        if (targetType != arrowType)
            legTypeId(targetType.toLeg(), targetType, targetNullable)
    }

    override fun clear() {
        typeBuffer.clear()
        offsetBuffer.clear()
        legVectors.forEach { it.clear() }
        valueCount = 0
    }

    override fun close() {
        typeBuffer.close()
        offsetBuffer.close()
        legVectors.forEach { it.close() }
        valueCount = 0
    }

    override fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?) = perRowHashes(this, out, sel, hasher)
}

private fun legSel(typeBuffer: ExtensibleBuffer, offsetBuffer: ExtensibleBuffer, typeId: Byte, sel: IntArray): IntArray {
    val legRows = IntArray(sel.size)
    var n = 0
    for (idx in sel) if (typeBuffer.getByte(idx) == typeId) legRows[n++] = offsetBuffer.getInt(idx)
    return legRows.copyOf(n)
}

private fun legMask(
    typeBuffer: ExtensibleBuffer, offsetBuffer: ExtensibleBuffer, typeId: Byte, legRowCount: Int, mask: Mask
): Mask {
    if (mask.cardinality == mask.rowCount) return Mask.all(legRowCount)

    val legRows = BitSet()
    repeat(mask.rowCount) { idx ->
        if (mask.isSet(idx) && typeBuffer.getByte(idx) == typeId) legRows.set(offsetBuffer.getInt(idx))
    }

    // `toLongArray` drops trailing zero words, so pad back out to the one word per 64 leg rows that `ofWords` requires
    return Mask.ofWords(legRows.toLongArray().copyOf((legRowCount + 63) ushr 6), legRowCount)
}

private fun Collection<MetadataFlavour>.translatingLegRows(
    typeBuffer: ExtensibleBuffer, offsetBuffer: ExtensibleBuffer, typeId: Byte, leg: VectorReader
) = map { flavour ->
    flavour.translatingRows(
        { mask -> legMask(typeBuffer, offsetBuffer, typeId, leg.valueCount, mask) },
        { sel -> legSel(typeBuffer, offsetBuffer, typeId, sel) })
}

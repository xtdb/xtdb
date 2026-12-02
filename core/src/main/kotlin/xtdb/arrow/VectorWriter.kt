package xtdb.arrow

import clojure.lang.IExceptionInfo
import clojure.lang.IPersistentMap
import clojure.lang.PersistentArrayMap
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.kw
import java.nio.ByteBuffer

internal data class InvalidWriteObjectException(
    val vec: VectorWriter, val obj: Any?
) : IllegalStateException("invalid writeObject"), IExceptionInfo {
    override fun getData(): IPersistentMap =
        PersistentArrayMap.create(mapOf("target".kw to vec::class.simpleName, "obj".kw to obj))
}

private val VectorReader.typeAsString get() =
    "${if (nullable) "?" else ""}$arrowType"

internal data class InvalidCopySourceException(
    val src: VectorReader, val dest: VectorWriter
) : IllegalStateException("illegal copy src vector: ${src.typeAsString} -> ${dest.typeAsString}")

interface VectorWriter : VectorReader, AutoCloseable {

    override val nullable: Boolean

    /**
     * Makes rows `0 until valueCount` settable by index: the `set*` and `increment` writes check no capacity, and move no value count.
     * A caller that fills rows by index calls this first, then sets [valueCount] to make the filled rows count.
     *
     * It sizes this vector's own per-row buffers - validity, offsets, type ids, fixed-width data - as well as a struct's children and a run-end-encoded vector's runs.
     * A variable-width vector's data, a list's elements and a union's legs still grow on `write*`.
     * It leaves [valueCount] alone.
     */
    fun ensureCapacity(valueCount: Int)

    fun writeUndefined()
    fun writeNull()

    fun writeBoolean(v: Boolean): Unit = unsupported("writeBoolean")
    fun writeByte(v: Byte): Unit = unsupported("writeByte")
    fun writeShort(v: Short): Unit = unsupported("writeShort")
    fun writeInt(v: Int): Unit = unsupported("writeInt")
    fun writeLong(v: Long): Unit = unsupported("writeLong")
    fun writeFloat(v: Float): Unit = unsupported("writeFloat")
    fun writeDouble(v: Double): Unit = unsupported("writeDouble")
    fun writeBytes(v: ByteBuffer): Unit = unsupported("writeBytes")
    fun writeBytes(v: ByteArray) = writeBytes(ByteBuffer.wrap(v))
    fun writeLongLong(high: Long, low: Long): Unit = unsupported("writeLongLong")
    fun writeObject(obj: Any?)

    fun writeValue(v: ValueReader) = if (v.isNull) writeNull() else writeValue0(v)
    fun writeValue0(v: ValueReader)

    /**
     * A union's leg whose [vector] can be written to: a write appends a row to its union, in this leg.
     */
    interface LegWriter : VectorReader.LegReader {
        override val vector: VectorWriter
    }

    override fun legForOrNull(name: String): LegWriter? = unsupported("legFor")
    override fun legFor(name: String): LegWriter = legForOrNull(name) ?: error("missing leg: $name")

    /**
     * @return for a union, the leg with the given name, creating it if necessary
     */
    fun legFor(name: String, arrowType: ArrowType, nullable: Boolean): LegWriter = unsupported("legFor")

    override fun fieldVectorOrNull(name: String): VectorWriter? = unsupported("fieldVector")

    override fun fieldVector(name: String): VectorWriter = fieldVectorOrNull(name) ?: error("missing vector: $name")

    /**
     * @return a vector with the given name, creating/promoting if necessary
     */
    fun fieldVector(name: String, arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("fieldVector")

    fun endStruct(): Unit = unsupported("endStruct")

    override val listElements: VectorWriter get() = unsupported("listElements")
    fun getListElements(arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("getListElements")
    fun endList(): Unit = unsupported("endList")

    override val mapKeys: VectorWriter get() = unsupported("mapKeys")
    fun getMapKeys(arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("mapKeys")
    override val mapValues: VectorWriter get() = unsupported("mapValues")
    fun getMapValues(arrowType: ArrowType, nullable: Boolean): VectorWriter = unsupported("getMapValues")

    fun clear()

    fun writeAll(vals: Iterable<Any?>) = apply { vals.forEach { writeObject(it) } }

    fun append(r: VectorReader) = appendRange(r, 0, r.valueCount)

    fun appendRows(r: VectorReader, sel: IntArray) = r.rowCopier(this).copyRows(sel)

    fun appendRange(r: VectorReader, startIdx: Int, length: Int) =
        r.rowCopier(this).copyRange(startIdx, length)
}

/** Appends each row of [rel] as one struct row, the columns as its children. */
internal fun VectorWriter.appendStructRows(rel: RelationReader) {
    val copiers = rel.cols.map { (name, v) -> v.rowCopier(fieldVector(name, v.arrowType, v.nullable)) }
    repeat(rel.rowCount) { idx ->
        copiers.forEach { it.copyRow(idx) }
        endStruct()
    }
}

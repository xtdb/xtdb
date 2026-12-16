package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import xtdb.InternalApi
import xtdb.api.error.Incorrect
import xtdb.api.query.IKeyFn
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.util.Hasher
import xtdb.util.closeOnCatch
import java.nio.ByteBuffer
import java.time.ZoneId
import java.util.function.IntBinaryOperator

sealed interface VectorReader : AutoCloseable {
    val valueCount: Int

    val arrowType: ArrowType
    val nullable: Boolean
    /** The fields of this vector's children, each named by this vector. */
    val childFields: List<Field>
    val fieldType: FieldType get() = FieldType(nullable, arrowType, null)
    fun toField(name: String) = Field(name, fieldType, childFields)

    val type: VectorType

    fun isNull(idx: Int): Boolean
    fun getBoolean(idx: Int): Boolean = unsupported("getBoolean")
    fun getByte(idx: Int): Byte = unsupported("getByte")
    fun getShort(idx: Int): Short = unsupported("getShort")
    fun getInt(idx: Int): Int = unsupported("getInt")
    fun getLong(idx: Int): Long = unsupported("getLong")
    fun getFloat(idx: Int): Float = unsupported("getFloat")
    fun getDouble(idx: Int): Double = unsupported("getDouble")
    fun getAsLong(idx: Int): Long = unsupported("getAsLong")
    fun getAsDouble(idx: Int): Double = unsupported("getAsDouble")
    fun getBytes(idx: Int): ByteBuffer = unsupported("getBytes")
    fun getPointer(idx: Int, reuse: ArrowBufPointer = ArrowBufPointer()): ArrowBufPointer = unsupported("getPointer")

    fun getObject(idx: Int): Any? = getObject(idx) { it }
    fun getObject(idx: Int, keyFn: IKeyFn<*>): Any?

    /**
     * Appends to [out] one hash per row of [sel], in order, or else per row of this vector; a null row hashes to `NULL_HASH_CODE`.
     *
     * [mask] is over the slots this call appends, so applies after [sel]: a slot it doesn't set is left undefined, and its row isn't read.
     * [out] must be non-nullable; [al] allocates whatever scratch the hashing needs.
     */
    fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray? = null, mask: Mask? = null)

    val listElements: VectorReader get() = unsupported("listElements")
    fun getListStartIndex(idx: Int): Int = unsupported("getListStartIndex")
    fun getListCount(idx: Int): Int = unsupported("getListCount")

    val mapKeys: VectorReader get() = unsupported("mapKeys")
    val mapValues: VectorReader get() = unsupported("mapValueReader")

    val fieldNames: Set<String>? get() = null

    /** For a union, the names of its legs in type-id order. */
    val legNames: Set<String>? get() = null

    /**
     * The [vector] is in the leg's own rows, not the union's: union row `idx` is the leg's row [getLegOffset]`(idx)`, where [getTypeId]`(idx)` is this leg's [typeId].
     */
    interface LegReader {
        val name: String
        val typeId: Byte
        val vector: VectorReader
    }

    /**
     * @return for a union, the leg with the given name, or null if it has no such leg
     * @throws UnsupportedOperationException if this isn't a union
     */
    fun legForOrNull(name: String): LegReader? = unsupported("legFor")

    /**
     * @return for a union, the leg with the given name
     * @throws IllegalStateException if the leg doesn't exist
     */
    fun legFor(name: String): LegReader = legForOrNull(name) ?: error("missing leg: $name")

    /**
     * @return an existing vector, or null if a vector doesn't exist with the given name
     */
    fun fieldVectorOrNull(name: String): VectorReader? = unsupported("fieldVector")

    /**
     * @return an existing vector
     * @throws IllegalStateException if the vector doesn't exist
     */
    fun fieldVector(name: String) = fieldVectorOrNull(name) ?: error("missing vector: $name")

    /**
     * convenience for `getObject(idx)`
     */
    operator fun get(idx: Int) = getObject(idx)

    fun getLeg(idx: Int): String? = unsupported("getLeg")

    /**
     * For a union, the type id of the leg at [idx] — its position in [legNames], or -1 where the row is unset.
     *
     * Type ids belong to this vector: the same leg can have a different type id in another.
     */
    fun getTypeId(idx: Int): Byte = unsupported("getTypeId")

    /** For a union, the row at [idx] within the rows of the leg [getTypeId] names. */
    fun getLegOffset(idx: Int): Int = unsupported("getLegOffset")

    /**
     * Reads this vector's rows: set [ValueReader.pos] to read a row, or iterate to walk them in order.
     * Starts before row 0.
     */
    fun valueReader(): RowValueReader = ValueReader.ForVector(this)

    /**
     * Writes rows `[startIdx, startIdx + len)` of this vector into [out] as part of one page, [len] defaulting
     * to the rest of the vector — see [RelationReader.toArrowStream].
     *
     * Writes its node, then its own buffers, then its children, which is Arrow's depth-first order.
     * The range applies to the whole subtree, so the tree has to be in step: a child shorter than its parent
     * is an error here.
     *
     * Unsupported on a reader that cannot address a contiguous row range — a selection, or an encoding whose
     * runs span rows.
     *
     * @suppress
     */
    @InternalApi
    fun write(out: PageOutput, startIdx: Int = 0, len: Int = valueCount - startIdx): Unit = unsupported("write")

    fun openSlice(al: BufferAllocator): VectorReader

    fun openDirectSlice(al: BufferAllocator): Vector =
        al.openVector(toField("")).closeOnCatch { outVec -> outVec.also { it.append(this) } }

    fun select(idxs: IntArray): VectorReader

    /**
     * [select], for a caller that already has [idxs]' footprint, so it isn't built from [idxs].
     *
     * @param footprint over this reader's [valueCount] rows. It MUST set every row [idxs] names, and MAY set others.
     * @throws IllegalArgumentException if [footprint] is over some other number of rows.
     */
    fun select(idxs: IntArray, footprint: Mask): VectorReader

    fun select(mask: Mask): VectorReader

    val asList get() = toList { it }
    fun toList(keyFn: IKeyFn<*>) = List(valueCount) { getObject(it, keyFn) }

    fun rowCopier(dest: VectorWriter): RowCopier

    /**
     * The three-valued `=` of row `l` of this vector with row `r` of [other]: 1 where they're equal, -1 where they're not, and 0 where a null leaves it unknown.
     *
     * With [nullsEqual], two nulls are equal and a null is unequal to any value - at the top level only: a null within a struct or a list is still unknown.
     * [zone] gives a timestamp with a time zone its local reading, to compare it with a date or a timestamp without one.
     * Values of types with no `=` between them are unequal.
     *
     * @throws xtdb.api.error.Unsupported where both vectors hold sets.
     */
    fun equiComparator(other: VectorReader, nullsEqual: Boolean, zone: ZoneId): IntBinaryOperator =
        equiRowComparator(this, other, nullsEqual, zone)

    /**
     * Orders row `l` of this vector against row `r` of [other], ascending, with nulls first or last as [nullsFirst] says.
     * [zone] as for [equiComparator].
     *
     * @throws xtdb.api.error.Incorrect where the two vectors hold a pair of types with no order between them,
     *   or, when called, on a month-day interval with months.
     */
    fun orderComparator(other: VectorReader, nullsFirst: Boolean, zone: ZoneId): IntBinaryOperator =
        orderRowComparator(this, other, nullsFirst, zone)

    companion object {
        fun toString(reader: VectorReader): String = reader.run {
            val content = when {
                valueCount == 0 -> ""
                valueCount <= 5 -> asList.joinToString(", ", prefix = " [", postfix = "]")
                else -> listOf(
                    getObject(0).toString(), getObject(1).toString(), getObject(2).toString(),
                    "...",
                    getObject(valueCount - 2).toString(), getObject(valueCount - 1).toString()
                ).joinToString(", ", prefix = " [", postfix = "]")
            }

            return "(${this::class.simpleName}[$valueCount]$content)"
        }
    }

    /**
     * Adds each row of [mask] into [outVec]'s row `groups[i]`.
     * [sel] picks this vector's rows, and [mask] is over the selection's positions: bit `i` of [mask] is row `sel[i]`, or row `i` where [sel] is null.
     * [outVec] MUST already cover every group [groups] names.
     */
    fun sumInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask): Unit = unsupported("sumInto")

    /**
     * Keeps in [outVec]'s row `groups[i]` the least of the rows of [mask] whose value isn't null, or the greatest where [minMax] is [MinMax.MAX], with [sel] and [mask] as for [sumInto].
     * A null row of [outVec] is a group with no value yet.
     * Values compare by primitive `<` and `>`, so a NaN only ever fills a group with no value yet, and `-0.0` and `0.0` never displace each other.
     * [outVec] is the least upper bound of this vector's type, and MUST already cover every group [groups] names.
     */
    fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax): Unit =
        unsupported("minMaxInto")

    /**
     * Folds into [outVec]'s row `groups[i]` each row of [mask] whose value isn't null, by [op], with [sel] and [mask] as for [sumInto].
     * A null row of [outVec] is a group with no value yet.
     * A row that isn't a boolean is refused when it reaches the fold.
     * [outVec] MUST already cover every group [groups] names.
     */
    fun boolAggInto(outVec: BitVector, groups: VectorReader, sel: IntArray?, mask: Mask, op: BoolOp) {
        mask.forEachRow { i ->
            if (!isNull(if (sel == null) i else sel[i]))
                throw Incorrect(
                    "bool_${op.name.lowercase()} over $arrowType, expected a boolean",
                    "xtdb.group-by/non-boolean-bool-agg-input"
                )
        }
    }

    /**
     * Adds one into [outVec]'s row `groups[i]` for each row of [mask] whose value isn't null, with [sel] and [mask] as for [sumInto].
     * [outVec] MUST already cover every group [groups] names.
     */
    fun countInto(outVec: LongVector, groups: VectorReader, sel: IntArray?, mask: Mask) {
        mask.forEachRow { i ->
            if (!isNull(if (sel == null) i else sel[i])) {
                val groupIdx = groups.getInt(i)
                outVec.setLong(groupIdx, outVec.getLong(groupIdx) + 1)
            }
        }
    }
    fun squareInto(outVec: Vector): VectorReader = unsupported("squareInto")
    fun sqrtInto(outVec: Vector): VectorReader = unsupported("sqrtInto")
}

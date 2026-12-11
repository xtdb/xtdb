package xtdb.expression

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.arrow.CmpOp
import xtdb.arrow.IndirectVector
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorIndirection.Masked
import xtdb.arrow.VectorIndirection.Selected
import xtdb.arrow.VectorReader
import xtdb.operator.SelectionSpec
import java.lang.Long.numberOfTrailingZeros
import java.time.LocalDate

/**
 * A filter whose leaves compare a column with a literal or a param, combined by `and` and `or`, with every `not` already pushed down to the leaves.
 *
 * It is two-valued: a row is selected iff the predicate is true for it, so a negated leaf selects the rows that compare false, not those that don't compare true.
 */
sealed interface ScalarPredicate {

    /**
     * Resolves the params against this query's [args].
     * Null where a param's type is one the vectors can't compare with.
     */
    fun bind(args: RelationReader): Bound?

    sealed interface Operand

    sealed interface Literal : Operand {
        data object Null : Literal

        sealed interface Value : Literal {
            fun compare(vec: Vector, op: CmpOp, mask: Mask): Mask?
        }

        data class Int64(val value: Long) : Value {
            override fun compare(vec: Vector, op: CmpOp, mask: Mask) = vec.compare(op, value, null, mask)
        }

        data class Float64(val value: Double) : Value {
            override fun compare(vec: Vector, op: CmpOp, mask: Mask) = vec.compare(op, value, null, mask)
        }

        data class Date(val value: LocalDate) : Value {
            override fun compare(vec: Vector, op: CmpOp, mask: Mask) = vec.compare(op, value, null, mask)
        }

        /** A string, as its UTF-8 encoding, or a byte string: only `==`/`<>` compare with it. */
        class Bytes(val value: ByteArray) : Value {
            override fun compare(vec: Vector, op: CmpOp, mask: Mask) = vec.compare(op, value, null, mask)

            override fun equals(other: Any?) = other is Bytes && value.contentEquals(other.value)
            override fun hashCode() = value.contentHashCode()
        }
    }

    data class Param(val name: String) : Operand {
        fun resolve(args: RelationReader): Literal? {
            val vec = args.vectorForOrNull(name) ?: return null
            if (vec.isNull(0)) return Literal.Null

            return when (vec.arrowType) {
                is ArrowType.Int -> Literal.Int64((vec.getObject(0) as Number).toLong())
                is ArrowType.FloatingPoint -> Literal.Float64((vec.getObject(0) as Number).toDouble())
                ArrowType.Date(DateUnit.DAY) -> Literal.Date(vec.getObject(0) as LocalDate)
                ArrowType.Utf8.INSTANCE, ArrowType.Binary.INSTANCE ->
                    Literal.Bytes(vec.getBytes(0).let { buf -> ByteArray(buf.remaining()).also { buf.duplicate().get(it) } })
                else -> null
            }
        }
    }

    data class Compare(val col: String, val op: CmpOp, val operand: Operand, val negated: Boolean) : ScalarPredicate {
        override fun bind(args: RelationReader): Bound? {
            val literal = when (operand) {
                is Literal -> operand
                is Param -> operand.resolve(args) ?: return null
            }

            return when (literal) {
                Literal.Null -> Bound.Unknown(col)
                is Literal.Bytes if op != CmpOp.EQ && op != CmpOp.NEQ -> null
                is Literal.Value -> Bound.Compare(col, op, literal, negated)
            }
        }
    }

    data class And(val children: List<ScalarPredicate>) : ScalarPredicate {
        override fun bind(args: RelationReader): Bound? = Bound.And(children.map { it.bind(args) ?: return null })
    }

    data class Or(val children: List<ScalarPredicate>) : ScalarPredicate {
        override fun bind(args: RelationReader): Bound? = Bound.Or(children.map { it.bind(args) ?: return null })
    }

    /**
     * A [ScalarPredicate] with its params resolved for one query.
     */
    sealed interface Bound {

        /**
         * The rows of [mask] for which this is true.
         * Null where a column of [rel] can't answer it, or is absent.
         */
        fun select(rel: RelationReader, mask: Mask): Mask?

        data class Compare(val col: String, val op: CmpOp, val value: Literal.Value, val negated: Boolean) : Bound {
            override fun select(rel: RelationReader, mask: Mask): Mask? =
                rel.vectorForOrNull(col)?.onVector(mask) { vec, m ->
                    val cmp = value.compare(vec, op, m) ?: return@onVector null

                    // not `op`'s complement: against NaN, `x < NaN` and `x >= NaN` are both false
                    if (negated) vec.notNull(null, m)?.andNot(cmp) else cmp
                }
        }

        /** A comparison with NULL: unknown on every row, so neither it nor its negation selects any. */
        data class Unknown(val col: String) : Bound {
            override fun select(rel: RelationReader, mask: Mask): Mask? =
                rel.vectorForOrNull(col)?.onVector(mask) { vec, m ->
                    vec.notNull(null, m)?.let { Mask.ofWords(LongArray(m.wordCount), m.rowCount) }
                }
        }

        data class And(val children: List<Bound>) : Bound {
            override fun select(rel: RelationReader, mask: Mask): Mask? {
                var acc = mask
                for (child in children) {
                    if (acc.cardinality == 0) break
                    acc = child.select(rel, acc) ?: return null
                }
                return acc
            }
        }

        data class Or(val children: List<Bound>) : Bound {
            override fun select(rel: RelationReader, mask: Mask): Mask? =
                children.map { it.select(rel, mask) ?: return null }.reduce(Mask::or)
        }
    }
}

/**
 * The rows of [mask] for which [f] holds, where [f] is given a direct vector and a mask over that vector's rows, and answers with the rows of that mask it holds for.
 *
 * Through a selection, [f] runs over every row of the indirection's footprint, which may set rows no slot names, so [f] MUST NOT fail on any row of the mask it's given.
 */
private inline fun VectorReader.onVector(mask: Mask, f: (Vector, Mask) -> Mask?): Mask? {
    if (mask.cardinality == 0) return mask

    return when (this) {
        is Vector -> f(this, mask)

        is IndirectVector -> when (val ind = indirection) {
            is Masked -> f(inner, ind.mask.andThen(mask))?.let(ind.mask::extract)
            is Selected -> f(inner, ind.footprint)?.let { mask.keepingSlots(ind.sel, it) }
        }
    }
}

private fun Mask.keepingSlots(sel: IntArray, innerRows: Mask): Mask {
    val out = LongArray(wordCount)
    for (w in out.indices) {
        var word = word(w)
        val base = w shl 6
        while (word != 0L) {
            val bit = numberOfTrailingZeros(word)
            if (innerRows.isSet(sel[base + bit])) out[w] = out[w] or (1L shl bit)
            word = word and (word - 1)
        }
    }
    return Mask.ofWords(out, rowCount)
}

/**
 * Selects with [predicate] wherever the vectors can answer it, and otherwise with [generated]:
 * for the whole query where a param is of a type they can't compare with, and per batch where a column is.
 */
class ScalarPredicateSelection(
    private val predicate: ScalarPredicate,
    private val generated: SelectionSpec.Factory
) : SelectionSpec.Factory {

    override fun open(al: BufferAllocator, schema: Map<String, Any>, args: RelationReader): SelectionSpec {
        val bound = predicate.bind(args) ?: return generated.open(al, schema, args)

        return object : SelectionSpec {
            private var fallback: SelectionSpec? = null

            override fun select(readRelation: RelationReader, mask: Mask): Mask =
                bound.select(readRelation, mask)
                    ?: (fallback ?: generated.open(al, schema, args).also { fallback = it }).select(readRelation, mask)

            override fun close() {
                fallback?.close()
            }
        }
    }
}

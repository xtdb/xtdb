package xtdb.metadata

import org.apache.arrow.memory.BufferAllocator
import org.roaringbitmap.buffer.ImmutableRoaringBitmap
import xtdb.InternalApi
import xtdb.arrow.CmpOp
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.toLeg
import xtdb.bloom.bloomContains
import xtdb.bloom.bloomPositions
import xtdb.time.Interval
import xtdb.util.Uris
import org.apache.arrow.vector.types.pojo.ArrowType
import clojure.lang.Keyword
import org.apache.arrow.vector.PeriodDuration
import xtdb.arrow.UTF8_TYPE
import xtdb.arrow.VAR_BINARY_TYPE
import xtdb.arrow.asVectorType
import xtdb.arrow.extensions.KeywordType
import xtdb.arrow.extensions.UriType
import xtdb.arrow.extensions.UuidType
import xtdb.asBytes
import java.net.URI
import java.nio.ByteBuffer
import java.time.*
import java.time.ZoneOffset.UTC
import java.util.UUID
import xtdb.bloom.bloomToBitmap
import java.math.BigDecimal
import java.util.Arrays
import java.util.Date

fun interface MetadataPredicate {
    /**
     * The pages of [pages], a mask over [tableMetadata]'s page indices, that may hold a row the predicate selects.
     * Only the pages [pages] sets are tested.
     */
    fun select(tableMetadata: PageMetadata, pages: Mask): Mask

    fun select(tableMetadata: PageMetadata): Mask = select(tableMetadata, Mask.all(tableMetadata.pageCount))

    /**
     * A test of a page's metadata, rewritten from a scan's column predicates.
     *
     * It is conservative: a page it rejects holds no row the column predicates could select.
     */
    sealed interface Expr {

        fun bind(al: BufferAllocator, args: RelationReader): MetadataPredicate

        sealed interface Operand {

            fun resolve(args: RelationReader): Literal

            /**
             * An operand's value, as each test reads it from the page metadata.
             */
            sealed class Literal : Operand {
                final override fun resolve(args: RelationReader) = this
            }

            data object Null : Literal()

            /**
             * An integer kept exact, so a comparison of two constants folds as the expression engine compares them.
             */
            data class IntegerLiteral(val value: Long) : Literal()

            /**
             * [metaDouble] is in the double space [ColumnMetadata] writes [metaCol]'s minimum and maximum in.
             */
            data class Numeric(val metaCol: MetaCol, val metaDouble: Double) : Literal()

            /**
             * [metaBytes] are the bytes a vector of [type] holds, and hashes, for the value.
             */
            class Bytes(val type: ArrowType, val metaBytes: ByteArray) : Literal() {
                override fun equals(other: Any?) =
                    this === other || (other is Bytes && type == other.type && metaBytes.contentEquals(other.metaBytes))

                override fun hashCode() = 31 * type.hashCode() + metaBytes.contentHashCode()

                override fun toString() = "Bytes(type=$type, metaBytes=${metaBytes.contentToString()})"
            }

            /**
             * A value whose type the metadata records only the presence of, in its [leg].
             */
            data class PresenceLeg(val leg: String) : Literal()

            /**
             * A value no test can rule a page out for.
             */
            data object Opaque : Literal()

            data class Param(val name: String) : Operand {
                override fun resolve(args: RelationReader) = from(args.vectorFor(name).getObject(0))
            }

            companion object {
                /**
                 * The exact value, correctly rounded: what a temporal vector writes for it at any unit that holds it exactly, since each divides an exact count by its unit.
                 */
                private fun metaDouble(seconds: Long, nanos: Int) =
                    BigDecimal.valueOf(seconds).add(BigDecimal.valueOf(nanos.toLong(), 9)).toDouble()

                private val Instant.metaDouble get() = metaDouble(epochSecond, nano)
                private val LocalDateTime.metaDouble get() = metaDouble(toEpochSecond(UTC), nano)
                private val LocalDate.metaDouble get() = metaDouble(toEpochDay() * Duration.ofDays(1).seconds, 0)
                private val LocalTime.metaDouble get() = metaDouble(toSecondOfDay().toLong(), nano)
                private val Duration.metaDouble get() = metaDouble(seconds, nano)

                private val String.metaBytes get() = toByteArray(Charsets.UTF_8)
                private val Keyword.metaBytes get() = sym.toString().metaBytes

                @OptIn(InternalApi::class)
                private val URI.metaBytes get() = Uris.normalise(this).toString().metaBytes

                private val ByteBuffer.metaBytes get() = ByteArray(remaining()).also { duplicate().get(it) }

                /**
                 * The literal [value] resolves to, as a one-row vector of [value]'s type would give it.
                 */
                @JvmStatic
                fun from(value: Any?): Literal = when (value) {
                    null -> Null
                    is Long, is Int, is Short, is Byte -> IntegerLiteral((value as Number).toLong())
                    is Double, is Float -> Numeric(MetaCol.NUMBER, (value as Number).toDouble())

                    is ZonedDateTime -> Numeric(MetaCol.DATE_TIME, value.toInstant().metaDouble)
                    is OffsetDateTime -> Numeric(MetaCol.DATE_TIME, value.toInstant().metaDouble)
                    is Instant -> Numeric(MetaCol.DATE_TIME, value.metaDouble)
                    is Date -> Numeric(MetaCol.DATE_TIME, value.toInstant().metaDouble)
                    is LocalDateTime -> Numeric(MetaCol.DATE_TIME, value.metaDouble)
                    is LocalDate -> Numeric(MetaCol.DATE_TIME, value.metaDouble)
                    is LocalTime -> Numeric(MetaCol.TIME_OF_DAY, value.metaDouble)
                    is Duration -> Numeric(MetaCol.DURATION, value.metaDouble)

                    is String -> Bytes(UTF8_TYPE, value.metaBytes)
                    is Keyword -> Bytes(KeywordType, value.metaBytes)
                    is URI -> Bytes(UriType, value.metaBytes)
                    is UUID -> Bytes(UuidType, value.asBytes)
                    is ByteArray -> Bytes(VAR_BINARY_TYPE, value.copyOf())
                    is ByteBuffer -> Bytes(VAR_BINARY_TYPE, value.metaBytes)

                    is Boolean, is Interval, is PeriodDuration -> PresenceLeg(value.asVectorType.arrowType.toLeg())

                    else -> Opaque
                }
            }
        }

        enum class RangeOp(internal val metaField: String, internal val cmp: CmpOp) {
            LT("min", CmpOp.LT), LTE("min", CmpOp.LTE), GT("max", CmpOp.GT), GTE("max", CmpOp.GTE)
        }

        data object True : Expr {
            override fun bind(al: BufferAllocator, args: RelationReader) = MetadataPredicate.True
        }

        /**
         * A comparison of two operands, neither of them a column, folded when it binds.
         *
         * It selects every page where it holds, and none where it doesn't or where either operand is null.
         * Where it can't tell — operands of any type but integers, floats and strings — it selects every page.
         */
        data class Compare(val op: CmpOp, val lhs: Operand, val rhs: Operand) : Expr {

            private val Operand.Literal.real: Double?
                get() = when (this) {
                    is Operand.IntegerLiteral -> value.toDouble()
                    is Operand.Numeric -> metaDouble.takeIf { metaCol == MetaCol.NUMBER }
                    else -> null
                }

            private val Operand.Literal.utf8: ByteArray?
                get() = (this as? Operand.Bytes)?.takeIf { it.type is ArrowType.Utf8 }?.metaBytes

            private fun CmpOp.holds(cmp: Int) = when (this) {
                CmpOp.LT -> cmp < 0
                CmpOp.LTE -> cmp <= 0
                CmpOp.GT -> cmp > 0
                CmpOp.GTE -> cmp >= 0
                CmpOp.EQ -> cmp == 0
                CmpOp.NEQ -> cmp != 0
            }

            private fun CmpOp.holds(x: Double, y: Double) = when (this) {
                CmpOp.LT -> x < y
                CmpOp.LTE -> x <= y
                CmpOp.GT -> x > y
                CmpOp.GTE -> x >= y
                CmpOp.EQ -> x == y
                CmpOp.NEQ -> x != y
            }

            private fun CmpOp.foldOrNull(lhs: Operand.Literal, rhs: Operand.Literal): Boolean? {
                if (lhs is Operand.IntegerLiteral && rhs is Operand.IntegerLiteral) return holds(lhs.value.compareTo(rhs.value))

                val lhsReal = lhs.real
                val rhsReal = rhs.real
                if (lhsReal != null && rhsReal != null) return holds(lhsReal, rhsReal)

                val lhsUtf8 = lhs.utf8
                val rhsUtf8 = rhs.utf8
                if (lhsUtf8 != null && rhsUtf8 != null) return holds(Arrays.compareUnsigned(lhsUtf8, rhsUtf8))

                return null
            }

            override fun bind(al: BufferAllocator, args: RelationReader): MetadataPredicate {
                val lhs = lhs.resolve(args)
                val rhs = rhs.resolve(args)
                if (lhs == Operand.Null || rhs == Operand.Null) return None

                return when (op.foldOrNull(lhs, rhs)) {
                    true, null -> MetadataPredicate.True
                    false -> None
                }
            }
        }

        data class And(val children: List<Expr>) : Expr {
            override fun bind(al: BufferAllocator, args: RelationReader) = and(children.map { it.bind(al, args) })
        }

        data class Or(val children: List<Expr>) : Expr {
            override fun bind(al: BufferAllocator, args: RelationReader) = or(children.map { it.bind(al, args) })
        }

        /**
         * Binds to a test in the double space [ColumnMetadata] writes the operand type's minimum and maximum in.
         */
        data class MinMax(val col: String, val op: RangeOp, val operand: Operand) : Expr {
            private fun minMax(metaCol: MetaCol, value: Double) = MetadataPredicate { tableMetadata, pages ->
                val metaVec =
                    tableMetadata.columns.fieldVectorOrNull(metaCol.colName)?.fieldVectorOrNull(op.metaField)
                        ?: return@MetadataPredicate pages.none()
                val rows = tableMetadata.rowsOf(col) ?: return@MetadataPredicate pages.none()

                val rowWords = LongArray((metaVec.valueCount + 63) ushr 6)
                rows.forEachIn(pages) { _, row ->
                    rowWords[row ushr 6] = rowWords[row ushr 6] or (1L shl (row and 63))
                }

                val selectedRows =
                    (metaVec as? Vector)?.compare(op.cmp, value, Mask.ofWords(rowWords, metaVec.valueCount))
                        ?: return@MetadataPredicate pages

                pages.retainRows(rows) { selectedRows.isSet(it) }
            }

            override fun bind(al: BufferAllocator, args: RelationReader) = when (val value = operand.resolve(args)) {
                is Operand.IntegerLiteral -> minMax(MetaCol.NUMBER, value.value.toDouble())
                is Operand.Numeric -> minMax(value.metaCol, value.metaDouble)
                else -> MetadataPredicate.True
            }
        }

        /**
         * Binds to a test that passes a page with no bloom for the column: none was built, so it can't rule the value out.
         */
        data class Bloom(val col: String, val operand: Operand) : Expr {
            override fun bind(al: BufferAllocator, args: RelationReader) = when (val value = operand.resolve(args)) {
                is Operand.Bytes -> {
                    val positions = bloomPositions(value.metaBytes)
                    MetadataPredicate { tableMetadata, pages ->
                        val bloomVec = tableMetadata.bloomVec
                        pages.retainRows(tableMetadata.rowsOf(col)) { row ->
                            bloomVec == null || bloomVec.isNull(row) || bloomContains(bloomVec, row, positions)
                        }
                    }
                }

                else -> MetadataPredicate.True
            }
        }

        data class Presence(val col: String, val operand: Operand) : Expr {
            private fun presence(leg: String) = MetadataPredicate { tableMetadata, pages ->
                val presenceVec = tableMetadata.columns.fieldVectorOrNull(leg) ?: return@MetadataPredicate pages.none()
                pages.retainRows(tableMetadata.rowsOf(col)) { row -> !presenceVec.isNull(row) && presenceVec.getBoolean(row) }
            }

            override fun bind(al: BufferAllocator, args: RelationReader) = when (val value = operand.resolve(args)) {
                is Operand.PresenceLeg -> presence(value.leg)
                Operand.Null -> presence(ArrowType.Null.INSTANCE.toLeg())
                else -> MetadataPredicate.True
            }
        }

        data class NotNull(val col: String) : Expr {
            override fun bind(al: BufferAllocator, args: RelationReader) = MetadataPredicate { tableMetadata, pages ->
                val countVec = tableMetadata.columns.fieldVectorOrNull("count") ?: return@MetadataPredicate pages.none()
                pages.retainRows(tableMetadata.rowsOf(col)) { row -> !countVec.isNull(row) && countVec.getLong(row) > 0 }
            }
        }
    }

    data object True : MetadataPredicate {
        override fun select(tableMetadata: PageMetadata, pages: Mask) = pages
    }

    data object None : MetadataPredicate {
        override fun select(tableMetadata: PageMetadata, pages: Mask) = pages.none()
    }

    companion object {
        private fun Mask.none() = Mask.range(rowCount, 0, 0)
        private val PageMetadata.columns get() = metadataLeafReader.fieldVector("columns").listElements
        private val PageMetadata.bloomVec
            get() = columns.fieldVectorOrNull(MetaCol.BYTES.colName)?.fieldVectorOrNull("bloom")

        /**
         * The pages of this mask whose metadata row in [rows] passes [test]; a page with no row, or a column no page has ([rows] null), fails.
         */
        private inline fun Mask.retainRows(rows: PageRows?, test: (Int) -> Boolean): Mask {
            if (rows == null) return none()
            val retained = Mask.Builder(rowCount)
            rows.forEachIn(this) { page, row -> if (test(row)) retained.add(page) }
            return retained.build()
        }

        @JvmStatic
        fun and(preds: List<MetadataPredicate>) = MetadataPredicate { tableMetadata, pages ->
            var selected = pages
            for (pred in preds) {
                if (selected.cardinality == 0) break
                selected = pred.select(tableMetadata, selected)
            }
            selected
        }

        @JvmStatic
        fun or(preds: List<MetadataPredicate>) = MetadataPredicate { tableMetadata, pages ->
            var selected = pages.none()
            for (pred in preds) {
                if (selected.cardinality == pages.cardinality) break
                selected = selected or pred.select(tableMetadata, pages)
            }
            selected
        }

        /**
         * A join's bloom filter over [col]'s values on the other side: passes a page whose own bloom for [col] shares a bit with it, or that has none.
         */
        @JvmStatic
        fun pushdownBloom(col: String, bloom: ImmutableRoaringBitmap) = MetadataPredicate { tableMetadata, pages ->
            val bloomVec = tableMetadata.bloomVec
            pages.retainRows(tableMetadata.rowsOf(col)) { row ->
                bloomVec == null || bloomVec.isNull(row) || ImmutableRoaringBitmap.intersects(
                    bloom,
                    bloomToBitmap(bloomVec, row) as ImmutableRoaringBitmap
                )
            }
        }
    }
}

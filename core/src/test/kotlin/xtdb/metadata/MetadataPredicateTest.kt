package xtdb.metadata

import io.kotest.matchers.shouldBe
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.TimeUnit.NANOSECOND
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.arrow.VectorType.Companion.scalar
import io.kotest.matchers.doubles.shouldBeGreaterThan
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.CmpOp
import xtdb.arrow.CmpOp.EQ
import xtdb.arrow.CmpOp.GT
import xtdb.arrow.CmpOp.LT
import xtdb.arrow.RelationReader
import xtdb.arrow.DateDayVector
import xtdb.arrow.DurationVector
import xtdb.arrow.NumericVector
import xtdb.arrow.Time64Vector
import xtdb.arrow.TimestampLocalVector
import xtdb.arrow.TimestampTzVector
import xtdb.arrow.Vector
import xtdb.metadata.MetadataPredicate.Expr.Operand.Companion.from
import xtdb.test.AllocatorResolver
import clojure.lang.Keyword
import xtdb.bloom.bloomPositions
import java.net.URI
import java.time.ZonedDateTime
import java.util.UUID
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime

@ExtendWith(AllocatorResolver::class)
class MetadataPredicateTest {

    private fun BufferAllocator.writtenMetaDouble(value: Any) =
        Vector.fromList(this, listOf(value)).use { vec ->
            when (vec) {
                is NumericVector -> vec.getAsDouble(0)
                is DateDayVector -> vec.getMetaDouble(0)
                is TimestampLocalVector -> vec.getMetaDouble(0)
                is TimestampTzVector -> vec.getMetaDouble(0)
                is Time64Vector -> vec.getMetaDouble(0)
                is DurationVector -> vec.getMetaDouble(0)
                else -> error("no minimum or maximum for ${vec.type}")
            }
        }

    @Test
    fun `a literal's double is the one its vector writes as minimum and maximum`(al: BufferAllocator) {
        listOf(
            1.5, 1.5f,
            Instant.parse("2023-05-17T00:00:01.123456Z"),
            ZonedDateTime.parse("2023-05-17T00:00:01.123456+01:00[Europe/London]"),
            LocalDateTime.parse("2023-05-17T00:00:01.123456"),
            LocalDate.parse("2023-05-17"),
            LocalTime.parse("01:00:00.123456789"),
            Duration.ofNanos(1_500_001_000),
        ).forEach { value ->
            (from(value) as MetadataPredicate.Expr.Operand.Numeric).metaDouble shouldBe al.writtenMetaDouble(value)
        }
    }

    private fun BufferAllocator.fold(op: CmpOp, lhs: Any?, rhs: Any?) =
        MetadataPredicate.Expr.Compare(op, from(lhs), from(rhs)).bind(this, RelationReader.from(emptyMap(), 1))

    @Test
    fun `a comparison of two numbers folds as the expression engine compares them`(al: BufferAllocator) {
        al.fold(LT, 1L, 2L) shouldBe MetadataPredicate.True
        al.fold(GT, 1L, 2L) shouldBe MetadataPredicate.None
        al.fold(EQ, 1, 1L) shouldBe MetadataPredicate.True
        al.fold(EQ, Long.MAX_VALUE, Long.MAX_VALUE - 1) shouldBe MetadataPredicate.None
        al.fold(EQ, 1L, 1.0) shouldBe MetadataPredicate.True
        al.fold(EQ, -0.0, 0.0) shouldBe MetadataPredicate.True
        al.fold(EQ, Double.NaN, Double.NaN) shouldBe MetadataPredicate.None
        al.fold(GT, Double.NaN, 1.0) shouldBe MetadataPredicate.None
    }

    @Test
    fun `a comparison of two strings folds in code-point order`(al: BufferAllocator) {
        al.fold(LT, "\uFFFD", "\uD83D\uDE00") shouldBe MetadataPredicate.True
        al.fold(EQ, "foo", "foo") shouldBe MetadataPredicate.True
        al.fold(GT, "a", "b") shouldBe MetadataPredicate.None
    }

    @Test
    fun `a comparison with a null operand selects no page`(al: BufferAllocator) {
        al.fold(EQ, null, 1L) shouldBe MetadataPredicate.None
        al.fold(LT, "a", null) shouldBe MetadataPredicate.None
    }

    @Test
    fun `a comparison of operands of any other types selects every page`(al: BufferAllocator) {
        al.fold(GT, LocalDate.parse("2023-05-17"), LocalDate.parse("2023-05-18")) shouldBe MetadataPredicate.True
        al.fold(EQ, 1L, "1") shouldBe MetadataPredicate.True
    }

    private fun BufferAllocator.paramLiteral(value: Any?) =
        Vector.fromList(this, listOf(value)).use { vec ->
            MetadataPredicate.Expr.Operand.Param("p").resolve(RelationReader.from(mapOf("p" to vec), 1))
        }

    @Test
    fun `a literal resolves to what a parameter holding it resolves to`(al: BufferAllocator) {
        listOf(
            null, 42L, 42, 1.5, 1.5f,
            "foo", Keyword.intern("foo"), URI("HTTP://example.com/%7efoo"), UUID.randomUUID(), byteArrayOf(1, 2, 3),
            Instant.parse("2023-05-17T00:00:01.123456Z"),
            ZonedDateTime.parse("2023-05-17T00:00:01.5+01:00[Europe/London]"),
            LocalDateTime.parse("2023-05-17T00:00:01.123456"),
            LocalDate.parse("2023-05-17"),
            LocalTime.parse("01:00:00.123456789"),
            Duration.ofNanos(1_500_001_000),
            true,
        ).forEach { value -> from(value) shouldBe al.paramLiteral(value) }
    }

    @Test
    fun `a literal's bloom positions are those its vector writes`(al: BufferAllocator) {
        listOf("foo", Keyword.intern("foo"), URI("HTTP://example.com/%7efoo"), UUID.randomUUID(), byteArrayOf(1, 2, 3))
            .forEach { value ->
                val literal = from(value) as MetadataPredicate.Expr.Operand.Bytes
                Vector.fromList(al, listOf(value)).use { vec ->
                    bloomPositions(literal.metaBytes).toList() shouldBe bloomPositions(vec, al, intArrayOf(0)).toList()
                }
            }
    }

    @Test
    fun `a sub-microsecond param stays above the microsecond below it`(al: BufferAllocator) {
        val param = Instant.parse("2023-05-17T00:00:01.0000015Z")

        val resolved = Vector.fromList(al, scalar(ArrowType.Timestamp(NANOSECOND, "UTC")), listOf(param)).use { vec ->
            MetadataPredicate.Expr.Operand.Param("p").resolve(RelationReader.from(mapOf("p" to vec), 1))
        }

        (resolved as MetadataPredicate.Expr.Operand.Numeric).metaDouble shouldBeGreaterThan
                al.writtenMetaDouble(Instant.parse("2023-05-17T00:00:01.000001Z"))
    }
}

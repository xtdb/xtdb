package xtdb.hash

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer.NULL_HASH_CODE
import org.apache.arrow.memory.util.hash.MurmurHasher.combineHashCode
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.IntervalUnit
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.DoubleVector
import xtdb.arrow.FixedWidthVector
import xtdb.arrow.IndirectVector
import xtdb.arrow.IntVector
import xtdb.arrow.LongVector
import xtdb.arrow.REE_VALUES_NAME
import xtdb.arrow.Relation
import xtdb.arrow.RunEndEncodedVector
import xtdb.arrow.Vector
import xtdb.arrow.VectorIndirection.Companion.selection
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.DATE_DAY
import xtdb.arrow.VectorType.Companion.DURATION_MICRO
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.IID
import xtdb.arrow.VectorType.Companion.INSTANT
import xtdb.arrow.VectorType.Companion.INTERVAL_MDM
import xtdb.arrow.VectorType.Companion.INTERVAL_MDN
import xtdb.arrow.VectorType.Companion.INTERVAL_YEAR
import xtdb.arrow.VectorType.Companion.KEYWORD
import xtdb.arrow.VectorType.Companion.OID
import xtdb.arrow.VectorType.Companion.REG_CLASS
import xtdb.arrow.VectorType.Companion.REG_PROC
import xtdb.arrow.VectorType.Companion.TIMESTAMP_MICRO
import xtdb.arrow.VectorType.Companion.TIME_NANO
import xtdb.arrow.VectorType.Companion.TRANSIT
import xtdb.arrow.VectorType.Companion.TSTZ_RANGE
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.listy
import xtdb.arrow.VectorType.Companion.mapTypeOf
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.setTypeOf
import xtdb.arrow.VectorType.Null
import xtdb.arrow.VectorType.Scalar
import xtdb.arrow.rowMask
import xtdb.expression.map.IndexHasher.Companion.hasher
import xtdb.test.AllocatorResolver
import xtdb.time.Interval
import xtdb.types.Oid
import xtdb.types.RegClass
import xtdb.types.RegProc
import xtdb.types.ZonedDateTimeRange
import xtdb.util.Hasher
import java.math.BigDecimal
import java.net.URI
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZoneId
import java.util.UUID
import kotlin.reflect.KClass

@ExtendWith(AllocatorResolver::class)
class VectorHashesTest {

    private data class HashCase(val label: String, val open: (BufferAllocator) -> Vector) {
        constructor(label: String, type: VectorType, values: List<Any?>) :
                this(label, { al -> Vector.fromList(al, type, values) })
    }

    private val zdt = Instant.parse("2024-03-05T10:15:30.123456Z").atZone(ZoneId.of("UTC"))

    private val cases = listOf(
        HashCase("i64", Null, listOf(1L, null, -5L, Long.MAX_VALUE, 0L)),
        HashCase("i32", Null, listOf(1, 2, null, Int.MIN_VALUE)),
        HashCase("i16", Null, listOf(1.toShort(), null, Short.MIN_VALUE)),
        HashCase("i8", Null, listOf(1.toByte(), null, (-3).toByte())),
        HashCase("f32", Null, listOf(1.5f, null, -0.0f, Float.NaN)),
        HashCase("f64", Null, listOf(1.0, null, -0.0, 0.0, Double.NaN, 2.5)),
        HashCase("utf8", Null, listOf("", "a", null, "a considerably longer string over sixteen bytes", "héllo")),
        HashCase("varbinary", Null, listOf(byteArrayOf(), byteArrayOf(1, 2, 3), null, ByteArray(40) { it.toByte() })),
        HashCase("fixed-size-binary", maybe(IID), listOf(ByteBuffer.wrap(ByteArray(16) { it.toByte() }), null, ByteBuffer.wrap(ByteArray(16)))),
        HashCase("bool", Null, listOf(true, null, false)),
        HashCase("date-day", maybe(DATE_DAY), listOf(LocalDate.of(2020, 1, 1), null, LocalDate.of(1969, 12, 31))),
        HashCase("date-milli", maybe(Scalar(ArrowType.Date(DateUnit.MILLISECOND))), listOf(LocalDate.of(2020, 1, 1), null)),
        HashCase("timestamp-local", maybe(TIMESTAMP_MICRO), listOf(LocalDateTime.of(2020, 1, 1, 12, 30), null)),
        HashCase("timestamp-tz", maybe(INSTANT), listOf(zdt, null, zdt.plusDays(3))),
        HashCase("time32", maybe(Scalar(ArrowType.Time(TimeUnit.MILLISECOND, 32))), listOf(LocalTime.of(10, 15), null)),
        HashCase("time64", maybe(TIME_NANO), listOf(LocalTime.of(10, 15, 30, 123), null)),
        HashCase("duration", maybe(DURATION_MICRO), listOf(Duration.ofSeconds(5), null, Duration.ofNanos(123_000))),
        HashCase("interval-year-month", maybe(INTERVAL_YEAR), listOf(Interval(14, 0, 0), null)),
        HashCase("interval-day-time", maybe(Scalar(ArrowType.Interval(IntervalUnit.DAY_TIME))), listOf(Interval(0, 3, 5_000_000), null)),
        HashCase("interval-mdn", maybe(INTERVAL_MDN), listOf(Interval(1, 2, 3), null)),
        HashCase("decimal", Null, listOf(BigDecimal("1.500"), null, BigDecimal("-22.125"))),
        HashCase("uuid", Null, listOf(UUID.fromString("5a6c1f0e-2b3d-4e8f-9a10-b2c3d4e5f607"), null, UUID.fromString("00000000-0000-0000-0000-000000000001"))),
        HashCase("uri", Null, listOf(URI("http://example.com"), null, URI("foo:bar"))),
        HashCase("keyword", maybe(KEYWORD), listOf(clojure.lang.Keyword.intern("a"), null)),
        HashCase("list", Null, listOf(listOf(1L, 2L), null, listOf("x"))),
        HashCase("struct", Null, listOf(mapOf("a" to 1L), null, mapOf("a" to 2L, "b" to "x"))),
        HashCase("union", Null, listOf(1L, "a", null, 2.5, listOf(1L), true)),
        HashCase("interval-mdm", maybe(INTERVAL_MDM), listOf(Interval(1, 2, 3_000), null)),
        HashCase("map", maybe(mapTypeOf(UTF8, I64)), listOf(mapOf("a" to 1L), null, mapOf("b" to 3L, "c" to 2L))),
        HashCase("fixed-size-list", maybe(listy(ArrowType.FixedSizeList(2), I64)), listOf(listOf(1L, 2L), null, listOf(3L, null))),
        HashCase("set", maybe(setTypeOf(I64)), listOf(setOf(1L, 2L), null, emptySet<Long>())),
        HashCase("oid", maybe(OID), listOf(Oid(23), null)),
        HashCase("regclass", maybe(REG_CLASS), listOf(RegClass(1259), null)),
        HashCase("regproc", maybe(REG_PROC), listOf(RegProc(1242), null)),
        HashCase("tstz-range", maybe(TSTZ_RANGE), listOf(ZonedDateTimeRange(zdt, zdt.plusDays(1)), null, ZonedDateTimeRange(zdt, null))),
        HashCase("transit", maybe(TRANSIT), listOf(clojure.lang.Keyword.intern("a"), null, listOf(1L, "x"))),
        HashCase("run-end-encoded") { al ->
            RunEndEncodedVector(al, LongVector(al, true))
                .also { vec -> listOf(10L to 3, null to 2, 20L to 1).forEach { (value, len) -> vec.writeRun(value, len) } }
        },
        HashCase("list-of-nullables", Null, listOf(listOf(1L, null), emptyList<Long>(), null, listOf(null, null), listOf(3L))),
        HashCase("list-of-lists", Null, listOf(listOf(listOf(1L), emptyList<Long>(), null), null, emptyList<Any>(), listOf(listOf(2L, null)))),
        HashCase("list-of-unions", Null, listOf(listOf(1L, "x", null), null, listOf(mapOf("a" to 1L), listOf(2L)), emptyList<Any>())),
        HashCase(
            "struct-nested", Null,
            listOf(
                mapOf("a" to mapOf("b" to 1L), "c" to listOf(1L, 2L)), null,
                mapOf("a" to null, "c" to emptyList<Long>()), mapOf("a" to mapOf("b" to null), "c" to null),
                mapOf("c" to listOf(3L))
            )
        ),
        HashCase("struct-with-union", Null, listOf(mapOf("a" to 1L), null, mapOf("a" to "x"), mapOf("a" to null), mapOf("a" to listOf(1L)))),
        HashCase(
            "union-nested", Null,
            listOf(
                1L, mapOf("a" to 1L, "b" to listOf("x")), null, listOf(listOf(1L), null),
                mapOf("a" to null), "s", emptyList<Long>(), 2L, mapOf("a" to 2L, "b" to emptyList<String>())
            )
        ),
        HashCase("map-nested", maybe(mapTypeOf(UTF8, maybe(I64))), listOf(mapOf("a" to null), emptyMap<String, Long>(), null, mapOf("b" to 1L, "c" to null))),
        HashCase("fixed-size-list-of-nullables", maybe(listy(ArrowType.FixedSizeList(2), maybe(I64))), listOf(listOf(null, null), null, listOf(1L, 2L))),
        HashCase("set-of-nullables", maybe(setTypeOf(maybe(I64))), listOf(setOf(1L, null), emptySet<Long>(), null, setOf<Long?>(null))),
        HashCase("run-end-encoded-struct") { al ->
            RunEndEncodedVector(al, Vector.fromList(al, Null, listOf(mapOf("a" to 0L))).also { it.clear() })
                .also { vec ->
                    listOf(mapOf("a" to 1L) to 2, null to 1, mapOf("a" to "x") to 3, mapOf("a" to null) to 1)
                        .forEach { (value, len) -> vec.writeRun(value, len) }
                }
        },
        HashCase("all-null", Null, listOf(null, null)),
        HashCase("empty", Null, emptyList()),
    )

    private val hashers = listOf(Hasher.Xx(), Hasher.Murmur3())

    private val regenGolden = false // <<no-commit>>
    private val goldenResource = "xtdb/hash/vector-hashes.txt"

    private fun VectorReader.bulkHashes(al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask? = null) =
        IntVector.open(al, false).use { out ->
            out.writeInt(42)
            hashTo(out, al, hasher, sel, mask)
            assertEquals(42, out.getInt(0), "what out already held")
            List(out.valueCount - 1) { out.getInt(it + 1) }
        }

    private fun <T> List<T>.maskedIn(mask: Mask) = filterIndexed { slot, _ -> mask.isSet(slot) }

    private fun assertHashesEveryRowAs(vec: VectorReader, al: BufferAllocator, label: String, everyRow: (Hasher) -> List<Int>) {
        val rowCount = vec.valueCount

        for (hasher in hashers) {
            val hasherName = hasher::class.simpleName

            val perRow = everyRow(hasher)
            assertEquals(perRow, vec.bulkHashes(al, hasher, null), "$label $hasherName")

            val everyThird = rowMask(rowCount) { it % 3 == 1 }
            val masked = vec.bulkHashes(al, hasher, null, everyThird)
            assertEquals(rowCount, masked.size, "$label $hasherName masked, slot count")
            assertEquals(perRow.maskedIn(everyThird), masked.maskedIn(everyThird), "$label $hasherName masked")

            if (rowCount > 0)
                for (sel in listOf(intArrayOf(), intArrayOf(rowCount - 1), IntArray(2 * rowCount) { (it * 7) % rowCount })) {
                    val selPerRow = sel.map { perRow[it] }
                    assertEquals(selPerRow, vec.bulkHashes(al, hasher, sel), "$label $hasherName sel=${sel.toList()}")

                    val selMask = rowMask(sel.size) { it % 3 == 1 }
                    val selMasked = vec.bulkHashes(al, hasher, sel, selMask)
                    assertEquals(sel.size, selMasked.size, "$label $hasherName sel=${sel.toList()} masked, slot count")
                    assertEquals(selPerRow.maskedIn(selMask), selMasked.maskedIn(selMask), "$label $hasherName sel=${sel.toList()} masked")
                }
        }
    }

    private fun KClass<out Vector>.concreteSubclasses(): List<KClass<out Vector>> =
        when {
            isSealed -> sealedSubclasses.flatMap { it.concreteSubclasses() }
            isAbstract -> error("$simpleName isn't sealed, so its subclasses can't be listed")
            else -> listOf(this)
        }

    @Test
    fun `bulk hashes append to what out already holds, and a later write appends after them`(al: BufferAllocator) {
        val xx = Hasher.Xx()

        LongVector(al, false).use { vec ->
            repeat(50) { vec.writeLong(it.toLong()) }
            val perRow = IntVector.open(al, false).use { out ->
                vec.hashTo(out, al, xx)
                List(out.valueCount) { out.getInt(it) }
            }

            IntVector.open(al, false).use { out ->
                out.writeInt(42)
                vec.hashTo(out, al, xx)
                vec.hashTo(out, al, xx, intArrayOf(3, 1))
                out.writeInt(7)

                assertEquals(listOf(42) + perRow + listOf(perRow[3], perRow[1]) + listOf(7), List(out.valueCount) { out.getInt(it) })
            }
        }
    }

    @Test
    fun `hash doubles append a slot per selected row in order, null for a null row or a masked-out slot`(al: BufferAllocator) {
        LongVector(al, true).use { vec ->
            vec.writeLong(1)
            vec.writeNull()
            vec.writeLong(-5)

            DoubleVector(al, false).use { out ->
                out.writeDouble(42.0)
                vec.hashDoublesTo(out, al, null, null)
                vec.hashDoublesTo(out, al, intArrayOf(2, 0, 1, -1), rowMask(4) { it != 3 })

                assertEquals(
                    listOf(42.0, 1.0, null, -5.0, -5.0, 1.0, null, null),
                    List(out.valueCount) { if (out.isNull(it)) null else out.getDouble(it) }
                )
            }
        }
    }

    @Test
    fun `hash doubles of a whole column land after what out holds, across 64-row words`(al: BufferAllocator) {
        val n = 150
        val doubles = List(n) { if (it % 7 == 3) null else it.toDouble() }
        val mask = rowMask(n) { it % 5 != 1 }
        val shortMask = rowMask(100) { it % 5 != 1 }

        fun expected(mask: Mask) = doubles.mapIndexed { idx, v -> if (idx < mask.rowCount && mask.isSet(idx)) v else null }

        for (values in listOf(doubles.map { it?.toLong() }, doubles)) {
            Vector.fromList(al, Null, values).use { vec ->
                DoubleVector(al, true).use { out ->
                    repeat(3) { out.writeDouble(-1.0) }
                    (vec as FixedWidthVector).hashDoublesTo(out, al, null, mask)
                    vec.hashDoublesTo(out, al, null, null)
                    vec.hashDoublesTo(out, al, null, shortMask)

                    assertEquals(
                        List(3) { -1.0 } + expected(mask) + doubles + expected(shortMask),
                        List(out.valueCount) { if (out.isNull(it)) null else out.getDouble(it) },
                        "${vec::class.simpleName}"
                    )
                }
            }
        }
    }

    @Test
    fun `the fixed-width vectors that hash their raw bytes have no hash doubles`(al: BufferAllocator) {
        val unsupported = cases.filter { (_, open) ->
            open(al).use { vec ->
                vec is FixedWidthVector && DoubleVector(al, true).use { out ->
                    runCatching { vec.hashDoublesTo(out, al, null, null) }.exceptionOrNull() is UnsupportedOperationException
                }
            }
        }

        assertEquals(
            listOf("fixed-size-binary", "time32", "time64", "interval-year-month", "interval-day-time", "interval-mdn"),
            unsupported.map { it.label }
        )
    }

    @Test
    fun `a whole column hashes across 64-row words as its identity selection does`(al: BufferAllocator) {
        val n = 200
        fun live(i: Int) = i / 64 != 1 || i % 5 != 0

        val columns = listOf(
            "i64" to List(n) { if (live(it)) it.toLong() else null },
            "f64" to List(n) { if (live(it)) it * 1.5 else null },
            "utf8" to List(n) { if (live(it)) "s$it" else null },
            "list" to List(n) { if (live(it)) listOf(it.toLong(), null) else null },
            "struct" to List(n) { if (live(it)) mapOf("a" to it.toLong(), "b" to "s$it") else null },
        )
        val identity = IntArray(n) { it }
        val masks = listOf(null, rowMask(n) { it / 64 != 1 || it % 3 == 0 }, rowMask(n) { it < 192 })

        for ((label, values) in columns) {
            Vector.fromList(al, Null, values).use { vec ->
                for (hasher in hashers) for (mask in masks) {
                    val expected = vec.bulkHashes(al, hasher, identity, mask)
                    val actual = vec.bulkHashes(al, hasher, null, mask)
                    if (mask == null) assertEquals(expected, actual, "$label")
                    else assertEquals(expected.maskedIn(mask), actual.maskedIn(mask), "$label masked")
                }
            }
        }
    }

    @Test
    fun `a union slot with no leg hashes as null, alone or under a null struct row`(al: BufferAllocator) {
        val xx = Hasher.Xx()

        DenseUnionVector(al).use { union ->
            union.writeObject(1L)
            union.writeUndefined()
            union.writeObject("a")

            val (long, string) = union.bulkHashes(al, xx, intArrayOf(0, 2))
            assertEquals(listOf(long, NULL_HASH_CODE, string), union.bulkHashes(al, xx, null))
            assertEquals(listOf(string), union.bulkHashes(al, xx, null, rowMask(3) { it == 2 }).maskedIn(rowMask(3) { it == 2 }))
        }

        Vector.fromList(al, Null, listOf(mapOf("a" to 1L), null, mapOf("a" to "x"))).use { struct ->
            struct.writeUndefined()
            struct.writeObject(mapOf("a" to 2L))

            val (a1, ax, a2) = struct.bulkHashes(al, xx, intArrayOf(0, 2, 4))
            assertEquals(listOf(a1, NULL_HASH_CODE, ax, NULL_HASH_CODE, a2), struct.bulkHashes(al, xx, null))
        }
    }

    @Test
    fun `every concrete vector type has a hash case`(al: BufferAllocator) {
        val covered = cases.mapTo(mutableSetOf()) { case -> case.open(al).use { it::class } }

        assertEquals(emptySet<KClass<out Vector>>(), Vector::class.concreteSubclasses().toSet() - covered)
    }

    @Test
    fun `a vector hashes each row the same whole, selected, masked or through indirection`(al: BufferAllocator) {
        for ((label, open) in cases) {
            open(al).use { vec ->
                val everyRow = hashers.associateWith { vec.bulkHashes(al, it, null) }
                assertHashesEveryRowAs(vec, al, label) { everyRow.getValue(it) }

                val n = vec.valueCount
                if (n > 0) {
                    val idxs = IntArray(n + 1) { (n - it).coerceAtMost(n - 1) }
                    assertHashesEveryRowAs(IndirectVector(vec, selection(idxs)), al, "$label selection") { hasher ->
                        idxs.map { everyRow.getValue(hasher)[it] }
                    }
                }
            }
        }
    }

    @Test
    fun `IndexHasher's key hashes fold each key column's hashes`(al: BufferAllocator) {
        val rows = List(7) { mapOf("a" to (it % 3).toLong(), "b" to if (it % 2 == 0) "s$it" else null, "c" to it * 0.5) }
        val xx = Hasher.Xx()

        Relation.openFromRows(al, rows).use { rel ->
            IntVector.open(al, false).use { scratch ->
                for (cols in listOf(emptyList(), listOf("a"), listOf("a", "b"), listOf("b", "c", "a"), listOf("c", "b"))) {
                    val colHashes = cols.map { rel[it].bulkHashes(al, xx, null) }
                    val expected = List(rel.rowCount) { idx -> colHashes.fold(0) { acc, hashes -> combineHashCode(acc, hashes[idx]) } }

                    IntVector.open(al, false).use { out ->
                        out.writeInt(42)
                        rel.hasher(cols).hashTo(out, scratch, al)
                        assertEquals(expected, List(out.valueCount) { out.getInt(it) }, "$cols")
                    }
                }
            }
        }
    }

    @Test
    fun `every case hashes to its recorded golden values`(al: BufferAllocator) {
        val hashes =
            cases.flatMap { (label, open) ->
                open(al).use { vec ->
                    hashers.map { hasher -> "$label ${hasher::class.simpleName} ${vec.bulkHashes(al, hasher, null).joinToString(" ")}".trimEnd() }
                }
            }.joinToString("\n", postfix = "\n")

        if (regenGolden) {
            Files.writeString(Path.of("src/test/resources", goldenResource), hashes)
            fail<Unit>("regenerated $goldenResource - turn regenGolden off and re-run")
        }

        assertEquals(javaClass.classLoader.getResource(goldenResource)!!.readText(), hashes)
    }
}

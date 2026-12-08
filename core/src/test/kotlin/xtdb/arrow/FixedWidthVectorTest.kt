package xtdb.arrow

import io.kotest.matchers.shouldBe
import io.kotest.property.Arb
import io.kotest.property.arbitrary.arbitrary
import io.kotest.property.arbitrary.int
import io.kotest.property.arbitrary.list
import io.kotest.property.arbitrary.nonNegativeInt
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BoundsChecking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.DATE_DAY
import xtdb.arrow.VectorType.Companion.F32
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.IID
import xtdb.arrow.VectorType.Companion.INTERVAL_MDN
import xtdb.arrow.VectorType.Companion.INTERVAL_YEAR
import xtdb.arrow.VectorType.Companion.TIME_NANO
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Scalar
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.test.AllocatorResolver
import xtdb.time.Interval
import xtdb.arrow.VectorType.Companion.ofType
import kotlin.collections.map
import java.nio.ByteBuffer
import java.time.LocalDate
import java.time.LocalTime
import kotlin.random.Random
import kotlin.use

@ExtendWith(AllocatorResolver::class)
class FixedWidthVectorTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    @Test
    fun testIntVector() {
        IntVector.open(allocator, false).use { vector ->
            vector.writeInt(42)
            vector.writeInt(43)
            vector.writeInt(44)

            assertEquals(3, vector.valueCount)

            assertEquals(42, vector.getInt(0))
            assertEquals(43, vector.getInt(1))
            assertEquals(44, vector.getInt(2))
        }
    }

    @Test
    fun `a narrower vector's wider getX is unsupported, its getAsX converts`(al: BufferAllocator) {
        ShortVector(al, false).use { vec ->
            vec.writeShort(42)
            assertThrows<UnsupportedOperationException> { vec.getInt(0) }
            assertThrows<UnsupportedOperationException> { vec.getLong(0) }
            vec.getAsInt(0) shouldBe 42
            vec.getAsLong(0) shouldBe 42L
        }

        IntVector.open(al, false).use { vec ->
            vec.writeInt(42)
            assertThrows<UnsupportedOperationException> { vec.getLong(0) }
            vec.getAsLong(0) shouldBe 42L
        }

        FloatVector(al, false).use { vec ->
            vec.writeFloat(4.5f)
            assertThrows<UnsupportedOperationException> { vec.getDouble(0) }
            vec.getAsDouble(0) shouldBe 4.5
        }
    }

    @Test
    fun `a vector's setX is supported only for its own storage type`(al: BufferAllocator) {
        IntVector.open(al, false).use { vec ->
            vec.ensureCapacity(2)
            vec.setInt(0, 42)
            vec[1] = 43
            vec.valueCount = 2
            vec.asList shouldBe listOf(42, 43)
            assertThrows<UnsupportedOperationException> { vec.setLong(2, 44L) }
            assertThrows<UnsupportedOperationException> { vec.setFloat(2, 4.5f) }
            assertThrows<UnsupportedOperationException> { vec.setDouble(2, 4.5) }
        }

        LongVector(al, false).use { vec ->
            vec.ensureCapacity(1)
            vec.setLong(0, 42L)
            vec.valueCount = 1
            vec.asList shouldBe listOf(42L)
            assertThrows<UnsupportedOperationException> { vec.setInt(1, 43) }
            assertThrows<UnsupportedOperationException> { vec.setDouble(1, 4.5) }
        }

        FloatVector(al, false).use { vec ->
            vec.ensureCapacity(1)
            vec.setFloat(0, 4.5f)
            vec.valueCount = 1
            vec.asList shouldBe listOf(4.5f)
            assertThrows<UnsupportedOperationException> { vec.setDouble(1, 4.5) }
        }

        DoubleVector(al, false).use { vec ->
            vec.ensureCapacity(1)
            vec.setDouble(0, 4.5)
            vec.valueCount = 1
            vec.asList shouldBe listOf(4.5)
            assertThrows<UnsupportedOperationException> { vec.setFloat(1, 4.5f) }
            assertThrows<UnsupportedOperationException> { vec.setLong(1, 42L) }
        }

        ShortVector(al, false).use { vec ->
            vec.ensureCapacity(1)
            vec.setShort(0, 42)
            vec.valueCount = 1
            vec.asList shouldBe listOf<Short>(42)
            assertThrows<UnsupportedOperationException> { vec.setInt(1, 42) }
        }

        ByteVector(al, false).use { vec ->
            vec.ensureCapacity(1)
            vec.setByte(0, 42)
            vec.valueCount = 1
            vec.asList shouldBe listOf<Byte>(42)
            assertThrows<UnsupportedOperationException> { vec.setShort(1, 42) }
        }
    }

    @Test
    fun `writeBytes is supported only on a fixed-size-binary vector, at its byte width`(al: BufferAllocator) {
        FixedSizeBinaryVector(al, false, 4).use { vec ->
            vec.writeBytes(byteArrayOf(1, 2, 3, 4))
            vec.getObject(0) shouldBe byteArrayOf(1, 2, 3, 4)
            assertThrows<AssertionError> { vec.writeBytes(byteArrayOf(1, 2, 3)) }
            assertThrows<AssertionError> { vec.writeBytes(byteArrayOf(1, 2, 3, 4, 5)) }
            vec.valueCount shouldBe 1
        }

        IntVector.open(al, false).use { vec ->
            assertThrows<UnsupportedOperationException> { vec.writeBytes(ByteBuffer.allocate(4)) }
        }

        LongVector(al, false).use { vec ->
            assertThrows<UnsupportedOperationException> { vec.writeBytes(ByteBuffer.allocate(8)) }
        }
    }

    @Test
    fun `long-long reads and writes are supported only on a 16-byte fixed-size-binary vector`(al: BufferAllocator) {
        FixedSizeBinaryVector(al, false, 16).use { vec ->
            vec.writeLongLong(0x0102030405060708L, -1L)
            vec.getLongLongHigh(0) shouldBe 0x0102030405060708L
            vec.getLongLongLow(0) shouldBe -1L
        }

        FixedSizeBinaryVector(al, false, 8).use { vec ->
            vec.writeBytes(ByteArray(8))
            assertThrows<AssertionError> { vec.getLongLongHigh(0) }
            assertThrows<AssertionError> { vec.getLongLongLow(0) }
            assertThrows<AssertionError> { vec.writeLongLong(1, 2) }
            vec.valueCount shouldBe 1
        }
    }

    @Test
    fun `rows set by index count once the value count covers them, and unset rows read null`(al: BufferAllocator) {
        IntVector.open(al, true).use { vector ->
            vector.ensureCapacity(8)
            vector.valueCount shouldBe 0

            vector.setInt(2, 42)
            vector.valueCount shouldBe 0

            vector.valueCount = 3
            vector.asList shouldBe listOf(null, null, 42)

            vector.setNull(2)
            vector.setInt(4, 43)
            vector.valueCount = 5
            vector.asList shouldBe listOf(null, null, null, null, 43)
        }
    }

    @Test
    fun `a setX past the ensured capacity is out of bounds`(al: BufferAllocator) {
        assumeTrue(BoundsChecking.BOUNDS_CHECKING_ENABLED)

        LongVector(al, true).use { vector ->
            vector.ensureCapacity(4)
            assertThrows<IndexOutOfBoundsException> { vector.setLong(1000, 41) }
            vector.valueCount shouldBe 0
        }
    }

    @Test
    fun `rows set by index survive a later append and an unload`(al: BufferAllocator) {
        LongVector(al, true).use { vector ->
            vector.ensureCapacity(2)
            vector.setLong(1, 41)
            vector.valueCount = 2
            vector.writeLong(42)
            vector.asList shouldBe listOf(null, 41L, 42L)

            val buffers = mutableListOf<ArrowBuf>()
            vector.unloadPage(mutableListOf(), buffers)
            buffers.map { it.writerIndex() } shouldBe listOf(1L, 3L * Long.SIZE_BYTES)
        }
    }

    @Test
    fun `from null into Int vector`() {
        NullVector().use { nullVector ->
            nullVector.writeNull()
            nullVector.writeNull()
            nullVector.writeNull()

            IntVector.open(allocator, true).use { copy ->
                val copier = nullVector.rowCopier(copy)
                copier.copyRow(0)
                copier.copyRow(1)
                copier.copyRow(2)

                assertEquals(3, copy.valueCount)
                assertNull(copy.getObject(1))
            }
        }
    }
    
    @Test
    fun `copy rows in batch`(al: BufferAllocator) = runTest {
        val widths: List<Pair<() -> FixedWidthVector, (Random) -> Any>> = listOf(
            { ByteVector(al, true) } to { r -> r.nextInt().toByte() },
            { ShortVector(al, true) } to { r -> r.nextInt().toShort() },
            { IntVector.open(al, true) } to { r -> r.nextInt() },
            { LongVector(al, true) } to { r -> r.nextLong() },
            *listOf(1, 2, 4, 8, 16, 12).map { w ->
                { FixedSizeBinaryVector(al, true, w) } to { r: Random -> r.nextBytes(w) }
            }.toTypedArray()
        )

        for ((open, randomValue) in widths) {
            checkAll(Arb.int(0..24), Arb.int(0..48), Arb.int()) { srcRows, selSize, seed ->
                val rand = Random(seed)

                open().use { src ->
                    repeat(srcRows) {
                        if (rand.nextInt(4) == 0) src.writeNull() else src.writeObject(randomValue(rand))
                    }

                    val sel = if (srcRows == 0) IntArray(0) else IntArray(selSize) { rand.nextInt(srcRows) }

                    open().use { dest ->
                        val copier = src.rowCopier(dest)
                        if (srcRows > 0) copier.copyRow(srcRows - 1)
                        val prefix = dest.asList

                        copier.copyRows(sel)

                        dest.asList shouldBe prefix + sel.map { src[it] }
                    }
                }
            }
        }
    }

    @Test
    fun `copy range`(al: BufferAllocator) = runTest {
        checkAll(arbitrary {
            val ints = Arb.list(Arb.int(), 1..12).bind()
            val offset = Arb.nonNegativeInt(ints.size - 1).bind()
            val len = Arb.nonNegativeInt(ints.size - 1 - offset).bind()
            Triple(ints, offset, len)
        }) { (ints, offset, len) ->
            Vector.fromList(al, I32, ints).use { src ->
                al.openVector(src.type).use { dest ->
                    val copier = src.rowCopier(dest)
                    copier.copyRange(offset, len)

                    dest.asList shouldBe (offset..<(offset + len)).map { src[it] }
                }
            }
        }
    }

    private fun FixedWidthVector.metaMinMax(mask: Mask = Mask.all(valueCount)) =
        DoubleMinMax().also { metaMinMax(mask, it) }.let { it.min to it.max }

    private fun rows(rowCount: Int, vararg rows: Int) =
        Mask.Builder(rowCount).also { b -> rows.forEach(b::add) }.build()

    @Test
    fun `metaMinMax folds each vector's min-max double, skipping null rows`(al: BufferAllocator) {
        val times = listOf(LocalTime.of(10, 15), null, LocalTime.of(0, 0, 1))

        Vector.fromList(al, maybe(Scalar(ArrowType.Time(TimeUnit.MILLISECOND, 32))), times).use { time32 ->
            assertEquals(1.0 to 36900.0, (time32 as FixedWidthVector).metaMinMax())
        }

        Vector.fromList(al, maybe(TIME_NANO), times).use { time64 ->
            assertEquals(1.0 to 36900.0, (time64 as FixedWidthVector).metaMinMax())
        }

        Vector.fromList(al, maybe(DATE_DAY), listOf(null, LocalDate.ofEpochDay(2), LocalDate.ofEpochDay(-1))).use { dates ->
            assertEquals(-86400.0 to 172800.0, (dates as FixedWidthVector).metaMinMax())
        }

        Vector.fromList(al, maybe(I64), listOf(null, 5L, null, -3L, null)).use { longs ->
            assertEquals(-3.0 to 5.0, (longs as FixedWidthVector).metaMinMax())
        }

        Vector.fromList(al, maybe(F32), listOf(1.5f, null, -2.5f)).use { floats ->
            assertEquals(-2.5 to 1.5, (floats as FixedWidthVector).metaMinMax())
        }
    }

    @Test
    fun `metaMinMax folds only the rows the mask sets`(al: BufferAllocator) {
        Vector.fromList(al, I64, (0L until 130L).toList()).use { longs ->
            longs as FixedWidthVector

            assertEquals(0.0 to 129.0, longs.metaMinMax())
            assertEquals(1.0 to 128.0, longs.metaMinMax(rows(130, *(1..128).toList().toIntArray())))
            assertEquals(3.0 to 70.0, longs.metaMinMax(rows(130, 3, 64, 70)))
            assertEquals(Double.POSITIVE_INFINITY to Double.NEGATIVE_INFINITY, longs.metaMinMax(rows(130)))
        }
    }

    @Test
    fun `metaMinMax leaves out the rows past a mask shorter than the vector`(al: BufferAllocator) {
        Vector.fromList(al, I64, (0L until 130L).toList()).use { longs ->
            longs as FixedWidthVector

            assertEquals(0.0 to 9.0, longs.metaMinMax(Mask.all(10)))
            assertEquals(0.0 to 69.0, longs.metaMinMax(Mask.all(70)))
        }
    }

    @Test
    fun `metaMinMax skips NaN, and keeps whichever signed zero comes first`(al: BufferAllocator) {
        Vector.fromList(al, F64, listOf(Double.NaN, 1.0, Double.NaN)).use { doubles ->
            assertEquals(1.0 to 1.0, (doubles as FixedWidthVector).metaMinMax())
        }

        Vector.fromList(al, F64, listOf(0.0, -0.0)).use { doubles ->
            assertEquals(0.0 to 0.0, (doubles as FixedWidthVector).metaMinMax())
        }

        Vector.fromList(al, F64, listOf(-0.0, 0.0)).use { doubles ->
            assertEquals(-0.0 to -0.0, (doubles as FixedWidthVector).metaMinMax())
        }
    }

    @Test
    fun `fixed-size binary and interval vectors have no min-max`(al: BufferAllocator) {
        listOf(
            Vector.fromList(al, maybe(IID), listOf(ByteBuffer.wrap(ByteArray(16)))),
            Vector.fromList(al, maybe(INTERVAL_YEAR), listOf(Interval(14, 0, 0))),
            Vector.fromList(al, maybe(INTERVAL_MDN), listOf(Interval(1, 2, 3))),
        ).forEach { vec ->
            vec.use {
                assertThrows<UnsupportedOperationException> { (vec as FixedWidthVector).metaMinMax() }
            }
        }
    }
}

package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.openjdk.jmh.annotations.*
import xtdb.bloom.bloomPositions
import xtdb.metadata.ColumnMetadata
import xtdb.trie.MetadataFileWriter
import xtdb.util.Hasher
import java.time.LocalDate
import java.util.concurrent.TimeUnit
import kotlin.random.Random

private const val ROWS = 1 shl 16

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@OperationsPerInvocation(ROWS)
// jvmArgsPrepend, as the jmh task's jvmArgsAppend replaces an annotation's rather than adding to it
@Fork(1, jvmArgsPrepend = ["-Darrow.enable_unsafe_memory_access=true"])
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
open class HashBenchmark {
    private lateinit var al: BufferAllocator
    private lateinit var longs: LongVector
    private lateinit var doubles: DoubleVector
    private lateinit var dates: DateDayVector
    private lateinit var out: IntVector
    private val hasher = Hasher.Xx()

    private lateinit var metaRel: Relation
    private lateinit var colsVec: VectorWriter
    private lateinit var colMeta: ColumnMetadata

    private lateinit var randomSel: IntArray

    @Setup
    fun setup() {
        al = RootAllocator()
        val rnd = Random(0)

        longs = LongVector(al, true).apply {
            repeat(ROWS) { if (rnd.nextInt(10) == 0) writeNull() else writeLong(rnd.nextLong()) }
        }
        doubles = DoubleVector(al, true).apply {
            repeat(ROWS) { if (rnd.nextInt(10) == 0) writeNull() else writeDouble(rnd.nextDouble()) }
        }
        dates = DateDayVector(al, true).apply {
            repeat(ROWS) { if (rnd.nextInt(10) == 0) writeNull() else writeObject(LocalDate.ofEpochDay(rnd.nextLong(40_000))) }
        }
        out = IntVector.open(al, false)

        metaRel = Relation(al, MetadataFileWriter.metaRelSchema(recencyBranches = false))
        colsVec = metaRel["nodes"].legFor("leaf").vector.fieldVector("columns").listElements
        colMeta = ColumnMetadata(al, colsVec, calculateBlooms = false)

        randomSel = IntArray(ROWS) { rnd.nextInt(ROWS) }
    }

    @TearDown
    fun tearDown() {
        metaRel.close()
        out.close()
        dates.close()
        doubles.close()
        longs.close()
        al.close()
    }

    private fun hash(col: VectorReader, sel: IntArray?): Int {
        out.valueCount = 0
        col.hashTo(out, al, hasher, sel)
        return out.valueCount
    }

    @Benchmark
    fun hashLongs() = hash(longs, null)

    @Benchmark
    fun hashLongsRandomSelection() = hash(longs, randomSel)

    @Benchmark
    fun hashDoubles() = hash(doubles, null)

    @Benchmark
    fun hashDoublesRandomSelection() = hash(doubles, randomSel)

    @Benchmark
    fun hashDates() = hash(dates, null)

    @Benchmark
    fun hashDatesRandomSelection() = hash(dates, randomSel)

    @Benchmark
    fun bloomPositionsLongs() = bloomPositions(longs, al, null)

    @Benchmark
    fun metadataLongs(): Int {
        colsVec.clear()
        return colMeta.writeMetadata("longs", longs)
    }
}

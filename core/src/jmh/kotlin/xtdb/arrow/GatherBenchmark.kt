package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.openjdk.jmh.annotations.*
import java.util.concurrent.TimeUnit
import kotlin.random.Random

private const val SRC_ROWS = 1 shl 16
private const val GATHER_ROWS = 2048

@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@OperationsPerInvocation(GATHER_ROWS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
open class GatherBenchmark {
    private lateinit var al: BufferAllocator
    private lateinit var src: LongVector
    private lateinit var dest: LongVector
    private lateinit var copier: RowCopier

    private lateinit var randomSel: IntArray
    private lateinit var ascendingSel: IntArray

    @Setup
    fun setup() {
        al = RootAllocator()
        val rnd = Random(0)

        src = LongVector(al, false).apply { repeat(SRC_ROWS) { writeLong(rnd.nextLong()) } }
        dest = LongVector(al, false)
        copier = src.rowCopier(dest)

        randomSel = IntArray(GATHER_ROWS) { rnd.nextInt(SRC_ROWS) }
        ascendingSel = (0 until SRC_ROWS).shuffled(rnd).take(GATHER_ROWS).sorted().toIntArray()
    }

    @TearDown
    fun tearDown() {
        dest.close()
        src.close()
        al.close()
    }

    private fun gather(sel: IntArray): Int {
        dest.valueCount = 0
        copier.copyRows(sel)
        return dest.valueCount
    }

    @Benchmark
    fun randomSelection() = gather(randomSel)

    @Benchmark
    fun ascendingSelection() = gather(ascendingSel)

    // jvmArgsPrepend, as the jmh task's jvmArgsAppend replaces an annotation's rather than adding to it
    @Benchmark
    @Fork(1, jvmArgsPrepend = ["-Darrow.enable_unsafe_memory_access=true"])
    fun randomSelectionNoBoundsChecks() = gather(randomSel)

    @Benchmark
    @Fork(1, jvmArgsPrepend = ["-Darrow.enable_unsafe_memory_access=true"])
    fun ascendingSelectionNoBoundsChecks() = gather(ascendingSel)
}

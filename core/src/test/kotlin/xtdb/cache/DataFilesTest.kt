package xtdb.cache

import io.kotest.assertions.throwables.shouldThrow
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import xtdb.api.error.Busy
import xtdb.api.error.Fault
import xtdb.arrow.ArrowUtil.readArrowFooter
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.Relation
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.storage.DataFile
import xtdb.util.openReadableChannel
import java.io.IOException
import java.lang.foreign.Arena
import java.lang.foreign.MemorySegment
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicInteger
import kotlin.io.path.div
import kotlin.io.path.fileSize

class DataFilesTest {
    private lateinit var al: BufferAllocator

    @TempDir
    lateinit var dir: Path

    @BeforeEach
    fun setUp() {
        al = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        al.close()
    }

    private fun writeFile(name: String): Pair<Path, ArrowFooter> {
        val path = dir / name
        Relation(al, "a" ofType I32).use { rel ->
            rel.startUnload(path).use { unl ->
                for (page in 0..1) {
                    rel["a"].writeInt(page * 10); rel.endRow()
                    rel["a"].writeInt(page * 10 + 1); rel.endRow()
                    unl.writePage()
                    rel.clear()
                }
                unl.end()
            }
        }
        return path to path.openReadableChannel().readArrowFooter()
    }

    private class CountingFetch(private val path: Path) : MemoryCache.Fetch {
        private val fetchCount = AtomicInteger()
        private val unmapCount = AtomicInteger()

        val fetches get() = fetchCount.get()
        val unmaps get() = unmapCount.get()

        override suspend fun invoke(k: Path): Pair<Path, AutoCloseable?> {
            fetchCount.incrementAndGet()
            return path to AutoCloseable { unmapCount.incrementAndGet() }
        }
    }

    private fun openDataFiles(
        maxMappedFiles: Int = MAX_MAPPED_DATA_FILES,
        maxIdleBytes: Long = Long.MAX_VALUE
    ) = DataFiles(al, MemoryCache.PathLoader(), Dispatchers.IO, maxIdleBytes, maxMappedFiles)

    private fun DataFiles.openFile(name: String): Pair<DataFile, CountingFetch> {
        val (path, footer) = writeFile(name)
        val fetch = CountingFetch(path)
        return open(Path.of(name), footer, fetch) to fetch
    }

    private suspend fun DataFile.readPageSuspending(idx: Int): List<Int> =
        getRecordBatch(idx).use { rb ->
            Relation(al, footer.schema).use { rel ->
                rel.load(rb)
                (0 until rel.rowCount).map { rel["a"].getInt(it) }
            }
        }

    private fun DataFile.readPage(idx: Int): List<Int> = runBlocking { readPageSuspending(idx) }

    @Test
    fun `readers of one file share its mapping`() = runBlocking {
        openDataFiles().use { files ->
            val (path, footer) = writeFile("f.arrow")
            val fetch = CountingFetch(path)
            val f1 = files.open(Path.of("f.arrow"), footer, fetch)
            val f2 = files.open(Path.of("f.arrow"), footer, fetch)

            f1.getRecordBatch(0).use { rb0 ->
                f2.getRecordBatch(1).use { rb1 ->
                    assertEquals(2, rb0.length)
                    assertEquals(2, rb1.length)
                    assertEquals(DataFiles.Stats(1, path.fileSize()), files.stats)
                }
            }

            assertEquals(1, fetch.fetches)
        }
    }

    @Test
    fun `a file whose pages are all released stays mapped, and is read again without re-fetching`() {
        openDataFiles().use { files ->
            val (file, fetch) = files.openFile("f.arrow")

            assertEquals(listOf(10, 11), file.readPage(1))
            assertEquals(listOf(0, 1), file.readPage(0))

            assertEquals(1, fetch.fetches)
            assertEquals(0, fetch.unmaps)
            assertEquals(1, files.stats.mappedFiles)
        }
    }

    @Test
    fun `a page loaded into a relation keeps reading after its record batch closes`() {
        openDataFiles().use { files ->
            val (file, _) = files.openFile("f.arrow")

            Relation(al, file.footer.schema).use { rel ->
                runBlocking { file.getRecordBatch(1).use { rel.load(it) } }
                assertEquals(listOf(10, 11), (0 until rel.rowCount).map { rel["a"].getInt(it) })
            }
        }
    }

    @Test
    fun `at the cap, an idle file is unmapped to map a new one`() {
        openDataFiles(maxMappedFiles = 2).use { files ->
            val (f1, fetch1) = files.openFile("f1.arrow")
            val (f2, fetch2) = files.openFile("f2.arrow")
            val (f3, fetch3) = files.openFile("f3.arrow")

            f1.readPage(0)
            f2.readPage(0)

            assertEquals(listOf(0, 1), f3.readPage(0))

            assertEquals(1, fetch1.unmaps + fetch2.unmaps)
            assertEquals(0, fetch3.unmaps)
            assertEquals(2, files.stats.mappedFiles)
        }
    }

    @Test
    fun `idle files over the idle-bytes bound are unmapped, while files in use stay mapped`() = runBlocking {
        val fileSize = writeFile("probe.arrow").first.fileSize()

        openDataFiles(maxIdleBytes = fileSize).use { files ->
            val (f1, fetch1) = files.openFile("f1.arrow")
            val (f2, fetch2) = files.openFile("f2.arrow")
            val (f3, fetch3) = files.openFile("f3.arrow")

            f3.getRecordBatch(0).use {
                f1.readPage(0)
                f2.readPage(0)
                files.awaitUnmaps()

                assertEquals(1, fetch1.unmaps + fetch2.unmaps)
                assertEquals(0, fetch3.unmaps)
                assertEquals(DataFiles.Stats(2, 2 * fileSize), files.stats)
            }
            files.awaitUnmaps()

            assertEquals(2, fetch1.unmaps + fetch2.unmaps + fetch3.unmaps)
            assertEquals(DataFiles.Stats(1, fileSize), files.stats)
        }
    }

    @Test
    fun `a file in use is never unmapped for the idle-bytes bound`() = runBlocking {
        openDataFiles(maxIdleBytes = 0).use { files ->
            val (file, fetch) = files.openFile("f.arrow")

            file.getRecordBatch(0).use {
                files.awaitUnmaps()
                assertEquals(listOf(10, 11), file.readPage(1))
                files.awaitUnmaps()

                assertEquals(0, fetch.unmaps)
                assertEquals(1, fetch.fetches)
            }
            files.awaitUnmaps()

            assertEquals(1, fetch.unmaps)
        }
    }

    @Test
    fun `concurrent readers at the cap each read their page or fail as busy, and every mapping is given back`() = runBlocking {
        openDataFiles(maxMappedFiles = 2).use { files ->
            val opened = (0 until 6).map { files.openFile("f$it.arrow") }

            val reads = (0 until 300).map { i ->
                async(Dispatchers.IO) {
                    val page = i % 2
                    try {
                        assertEquals(listOf(page * 10, page * 10 + 1), opened[i % opened.size].first.readPageSuspending(page))
                        true
                    } catch (_: Busy) {
                        false
                    }
                }
            }.awaitAll()

            assertTrue(reads.any { it })

            files.awaitUnmaps()
            assertTrue(files.stats.mappedFiles <= 2)
            assertEquals(files.stats.mappedFiles, opened.sumOf { (_, fetch) -> fetch.fetches - fetch.unmaps })

            opened.forEach { (file, _) -> assertEquals(listOf(0, 1), file.readPage(0)) }
        }
    }

    @Test
    fun `at the cap with every file in use, mapping another fails rather than waiting`() = runBlocking {
        openDataFiles(maxMappedFiles = 2).use { files ->
            val (f1, _) = files.openFile("f1.arrow")
            val (f2, _) = files.openFile("f2.arrow")
            val (f3, fetch3) = files.openFile("f3.arrow")

            f1.getRecordBatch(0).use {
                f2.getRecordBatch(0).use {
                    shouldThrow<Busy> { f3.getRecordBatch(0) }
                    assertEquals(0, fetch3.fetches)
                }
            }

            assertEquals(listOf(0, 1), f3.readPage(0))
        }
    }

    @Test
    fun `an open data file with no live pages holds no mapping in use`() {
        openDataFiles(maxMappedFiles = 1).use { files ->
            val (f1, fetch1) = files.openFile("f1.arrow")
            val (f2, _) = files.openFile("f2.arrow")

            f1.readPage(0)
            f2.readPage(0)

            assertEquals(1, fetch1.unmaps)
        }
    }

    @Test
    fun `a failed fetch fails the read, and a later read fetches again`() {
        openDataFiles(maxMappedFiles = 1).use { files ->
            val (path, footer) = writeFile("f.arrow")
            var fail = true
            val file = files.open(Path.of("f.arrow"), footer) {
                if (fail) throw IOException("boom")
                path to null
            }

            shouldThrow<IOException> { file.readPage(0) }
            assertEquals(DataFiles.Stats(0, 0), files.stats)

            fail = false
            assertEquals(listOf(0, 1), file.readPage(0))
        }
    }

    @Test
    fun `closing unmaps the idle files`() {
        val (file, fetch) = openDataFiles().use { files ->
            files.openFile("f.arrow").also { (file, _) -> file.readPage(0) }
        }

        assertEquals(1, fetch.unmaps)
        shouldThrow<Exception> { file.readPage(0) }
    }

    @Test
    fun `concurrent readers of one page share its buffer, reserving its bytes once`() = runBlocking {
        openDataFiles().use { files ->
            val (file, _) = files.openFile("f.arrow")

            file.getRecordBatch(0).use { rb1 ->
                val reserved = al.allocatedMemory

                Relation(al, file.footer.schema).use { rel ->
                    rel.load(rb1)

                    file.getRecordBatch(0).use { rb2 ->
                        assertEquals(reserved, al.allocatedMemory)
                        assertEquals(2, rb2.length)
                    }

                    assertEquals(listOf(0, 1), (0 until rel.rowCount).map { rel["a"].getInt(it) })
                }
            }

            assertEquals(0, al.allocatedMemory)
            assertEquals(listOf(0, 1), file.readPage(0))
        }
    }

    @Test
    fun `an out-of-bounds record batch fails as a fault`() {
        openDataFiles().use { files ->
            val (file, fetch) = files.openFile("f.arrow")

            shouldThrow<Fault> { file.readPage(2) }
            assertEquals(0, fetch.fetches)
        }
    }

    @Test
    fun `closing fails a reader waiting on a load as a fault, not a cancellation`() = runBlocking {
        val files = openDataFiles()
        val (path, footer) = writeFile("f.arrow")
        val fetchStarted = CompletableDeferred<Unit>()
        val file = files.open(Path.of("f.arrow"), footer) {
            fetchStarted.complete(Unit)
            CompletableDeferred<Unit>().await()
            path to null
        }

        val read = CoroutineScope(Dispatchers.IO).async { file.getRecordBatch(0) }
        fetchStarted.await()
        files.close()

        shouldThrow<Fault> { read.await() }
        Unit
    }

    @Test
    fun `a reader cancelled while the file loads leaves the file loading and mapped for the others`() = runBlocking {
        openDataFiles(maxIdleBytes = 0).use { files ->
            val (path, footer) = writeFile("f.arrow")
            val fetches = AtomicInteger()
            val unmaps = AtomicInteger()
            val fetched = CompletableDeferred<Unit>()
            val file = files.open(Path.of("f.arrow"), footer) {
                fetches.incrementAndGet()
                fetched.await()
                path to AutoCloseable { unmaps.incrementAndGet() }
            }

            val cancelled = async(start = CoroutineStart.UNDISPATCHED) { file.getRecordBatch(0) }
            val waiting = async(start = CoroutineStart.UNDISPATCHED) { file.getRecordBatch(1) }

            cancelled.cancelAndJoin()
            fetched.complete(Unit)

            waiting.await().use { rb ->
                assertEquals(2, rb.length)
                files.awaitUnmaps()
                assertEquals(0, unmaps.get())

                assertEquals(listOf(0, 1), file.readPage(0))
                assertEquals(1, fetches.get())
            }
            files.awaitUnmaps()

            assertEquals(1, unmaps.get())
        }
    }

    @Test
    fun `a fetch cancelled on its own fails its readers as a fault, not a cancellation`() {
        openDataFiles().use { files ->
            val (_, footer) = writeFile("f.arrow")
            val file = files.open(Path.of("f.arrow"), footer) { throw CancellationException("fetch cancelled") }

            shouldThrow<Fault> { file.readPage(0) }
        }
    }

    @Test
    fun `a file still in use when the files close is unmapped when its last page is released`() = runBlocking {
        val files = openDataFiles()
        val (file, fetch) = files.openFile("f.arrow")

        Relation(al, file.footer.schema).use { rel ->
            file.getRecordBatch(0).use { rel.load(it) }
            files.close()

            assertEquals(0, fetch.unmaps)
            assertEquals(listOf(0, 1), (0 until rel.rowCount).map { rel["a"].getInt(it) })
        }

        files.awaitUnmaps()
        assertEquals(1, fetch.unmaps)
    }

    @Test
    fun `a load that completes as the files close is unmapped by the close`() = runBlocking {
        val loadJob = CompletableDeferred<Job>()
        val mapped = CompletableDeferred<Unit>()

        val pathLoader = object : MemoryCache.PathLoader {
            override fun load(path: Path, arena: Arena): MemorySegment =
                MemoryCache.PathLoader().load(path, arena).also {
                    mapped.complete(Unit)
                    runBlocking { while (!loadJob.await().isCancelled) delay(1) }
                }
        }

        val files = DataFiles(al, pathLoader, Dispatchers.IO, Long.MAX_VALUE)
        val (path, footer) = writeFile("f.arrow")
        val unmaps = AtomicInteger()
        val file = files.open(Path.of("f.arrow"), footer) {
            loadJob.complete(currentCoroutineContext().job)
            path to AutoCloseable { unmaps.incrementAndGet() }
        }

        val read = async(Dispatchers.IO) { file.getRecordBatch(0) }
        mapped.await()
        read.cancelAndJoin()

        files.close()

        assertEquals(1, unmaps.get())
    }
}

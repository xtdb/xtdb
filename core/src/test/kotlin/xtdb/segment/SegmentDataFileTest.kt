package xtdb.segment

import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import org.junit.jupiter.api.io.TempDir
import xtdb.TaggedValue
import xtdb.api.TableRef
import xtdb.api.query.IKeyFn.KeyFn.SNAKE_CASE_STRING
import xtdb.api.storage.InMemoryBucket
import xtdb.api.storage.Storage.remote
import xtdb.arrow.RelationReader
import xtdb.cache.DiskCache
import xtdb.cache.MemoryCache
import xtdb.indexer.LiveTable
import xtdb.kw
import xtdb.metadata.PageMetadata
import xtdb.storage.BufferPool
import xtdb.storage.MemoryStorage
import xtdb.storage.RemoteStorageTest.PrefixingObjectStoreFactory
import xtdb.table.TableSlug
import xtdb.test.AllocatorResolver
import xtdb.trie.MemoryHashTrie
import xtdb.trie.Trie
import xtdb.util.asIid
import java.nio.ByteBuffer
import java.nio.file.Path
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

@ExtendWith(AllocatorResolver::class)
class SegmentDataFileTest {

    private val docs = TableRef("public", "docs")
    private val slug = TableSlug.of(docs)
    private val ids = (0 until 40).map { "doc-$it" }

    private lateinit var al: BufferAllocator

    @BeforeEach
    fun setUp(al: BufferAllocator) {
        this.al = al
    }

    private fun openLiveTable(): LiveTable =
        LiveTable.open(al, docs, 0L) { MemoryHashTrie.builder(it).setLogLimit(2).setPageLimit(4).build() }.use { lt ->
            Trie.openLogDataWriter(al).use { rel ->
                for (id in ids) {
                    rel["_iid"].writeBytes(ByteBuffer.wrap(id.asIid))
                    rel["_system_from"].writeLong(0)
                    rel["_valid_from"].writeLong(0)
                    rel["_valid_to"].writeLong(Long.MAX_VALUE)
                    rel["op"].writeObject(TaggedValue("put".kw, mapOf("_id" to id)))
                    rel.endRow()
                }
                lt.importData(0, rel)
            }
        }

    private val RelationReader.rows
        get() = toMaps(SNAKE_CASE_STRING).map { row -> row.mapValues { (_, v) -> if (v is ByteArray) ByteBuffer.wrap(v) else v } }

    private fun RelationReader.iids() = rows.map { it["_iid"] as ByteBuffer }

    private suspend fun BufferPool.writeL0(): String =
        openLiveTable().use { lt -> lt.finishBlock(this, slug, 0).writtenTrie!!.trieKey }

    private suspend fun Segment.pages() = openMetadata().use { meta -> meta.pages(null, null).flatten() }

    @Test
    fun `a memory segment's data file loads each page's rows`() = runBlocking {
        openLiveTable().use { lt ->
            val rel = lt.relation.openSlice(al)
            MemorySegment(lt.trie.compactLogs().withIidReader(rel["_iid"]), rel).use { seg ->
                val pages = seg.pages()
                assertTrue(pages.size > 1)

                val loadedIids = seg.openDataFile(al).use { dataFile ->
                    pages.flatMap { page -> dataFile.loadPage(page).iids() }
                }

                assertEquals(ids.map { ByteBuffer.wrap(it.asIid) }.sorted(), loadedIids.sorted())
            }
        }
    }

    @Test
    fun `a buffer-pool segment's data file loads each page's rows as the page's own load does`() = runBlocking {
        MemoryStorage(al, epoch = 0).use { bp ->
            val trieKey = bp.writeL0()

            PageMetadata.Factory(al, bp, 1024).use { mm ->
                BufferPoolSegment.open(al, bp, mm, slug, trieKey).use { seg ->
                    val pages = seg.pages()
                    assertTrue(pages.size > 1)

                    val viaDataFile = seg.openDataFile(al).use { dataFile -> pages.map { page -> dataFile.loadPage(page).rows } }
                    val viaPage = pages.map { page -> page.loadDataPage(al).rows.also { page.close() } }

                    assertEquals(viaPage, viaDataFile)
                    assertEquals(ids.size, viaDataFile.sumOf { it.size })
                }
            }
        }
    }

    @Test
    fun `closing a remote segment's data file releases its disk-cache pin`(@TempDir diskCachePath: Path) = runBlocking {
        MemoryCache.Factory().open(al).use { memoryCache ->
            val diskCache = DiskCache.Factory(diskCachePath).build()

            remote(PrefixingObjectStoreFactory(InMemoryBucket())).open(al, memoryCache, diskCache, "xtdb").use { bp ->
                val trieKey = bp.writeL0()

                PageMetadata.Factory(al, bp, 1024).use { mm ->
                    BufferPoolSegment.open(al, bp, mm, slug, trieKey).use { seg ->
                        val pages = seg.pages()
                        fun pinnedBytes() = diskCache.pinningCache.stats0.pinnedBytes

                        // the meta file stays pinned while the memory cache has it mapped
                        val metaFileSize = bp.listAllObjects().single { it.key.endsWith(slug.metaFilePath(trieKey)) }.size

                        suspend fun awaitOnlyMetaFilePinned() =
                            withTimeout(5.seconds) {
                                while (pinnedBytes() != metaFileSize) delay(10.milliseconds)
                            }

                        awaitOnlyMetaFilePinned()

                        seg.openDataFile(al).use { dataFile ->
                            assertTrue(pinnedBytes() > metaFileSize)
                            assertTrue(dataFile.loadPage(pages.first()).rowCount > 0)
                        }

                        awaitOnlyMetaFilePinned()
                    }
                }
            }
        }
    }
}

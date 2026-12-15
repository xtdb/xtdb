package xtdb.compactor

import clojure.lang.Keyword
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import xtdb.TaggedValue
import xtdb.api.TableRef
import xtdb.api.query.IKeyFn.KeyFn.SNAKE_CASE_STRING
import xtdb.arrow.Relation
import xtdb.arrow.RunEndEncodedVector
import xtdb.arrow.VectorType.Companion.INSTANT
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.cache.MemoryCache
import xtdb.compactor.CompactionMerge.RecencyPartitioning
import xtdb.indexer.LiveTable
import xtdb.kw
import xtdb.metadata.PageMetadata
import xtdb.segment.BufferPoolSegment
import xtdb.segment.MemorySegment
import xtdb.storage.LocalStorage
import xtdb.storage.MemoryStorage
import xtdb.table.TableSlug
import xtdb.time.InstantUtil.asMicros
import xtdb.time.microsAsInstant
import xtdb.trie.ArrowHashTrie
import xtdb.trie.PageTrieWriter
import xtdb.trie.RecencyRange
import xtdb.trie.Trie
import xtdb.util.asIid
import xtdb.util.safeMap
import xtdb.util.useAll
import java.lang.foreign.Arena
import java.nio.ByteBuffer
import java.nio.file.Path
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneId
import java.time.ZonedDateTime
import java.util.concurrent.ConcurrentLinkedQueue
import java.lang.foreign.MemorySegment as MappedSegment

class CompactionMergeTest {

    private val foo = TableRef("public", "foo")
    private val utc = ZoneId.of("UTC")

    private lateinit var al: BufferAllocator

    @BeforeEach
    fun setUp() {
        al = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        al.close()
    }

    private fun year(year: Int): ZonedDateTime = ZonedDateTime.of(year, 1, 1, 0, 0, 0, 0, utc)

    private val endOfTime: ZonedDateTime = Long.MAX_VALUE.microsAsInstant.atZone(utc)

    private fun LiveTable.indexTx(systemTime: Instant, vararg docs: Pair<String, Long>): LiveTable = use { base ->
        Trie.openLogDataWriter(al).use { rel ->
            val systemFrom = systemTime.asMicros
            for ((id, v) in docs) {
                rel["_iid"].writeBytes(ByteBuffer.wrap(id.asIid))
                rel["_system_from"].writeLong(systemFrom)
                rel["_valid_from"].writeLong(systemFrom)
                rel["_valid_to"].writeLong(Long.MAX_VALUE)
                rel["op"].writeObject(TaggedValue("put".kw, mapOf("_id" to id, "v" to v)))
                rel.endRow()
            }
            base.importData(systemFrom, rel)
        }
    }

    private fun LiveTable.indexTxEvents(systemTime: Instant, vararg events: Triple<Long, Int, Int>): LiveTable = use { base ->
        Trie.openLogDataWriter(al).use { rel ->
            val systemFrom = systemTime.asMicros
            for ((v, validFrom, validTo) in events) {
                rel["_iid"].writeBytes(ByteBuffer.wrap("foo".asIid))
                rel["_system_from"].writeLong(systemFrom)
                rel["_valid_from"].writeLong(year(validFrom).toInstant().asMicros)
                rel["_valid_to"].writeLong(year(validTo).toInstant().asMicros)
                rel["op"].writeObject(TaggedValue("put".kw, mapOf("_id" to "foo", "v" to v)))
                rel.endRow()
            }
            base.importData(systemFrom, rel)
        }
    }

    private fun put(id: String, v: Long, year: Int) = mapOf(
        "_iid" to ByteBuffer.wrap(id.asIid),
        "_system_from" to year(year),
        "_valid_from" to year(year),
        "_valid_to" to endOfTime,
        "op" to TaggedValue(Keyword.intern("put"), mapOf("_id" to id, "v" to v))
    )

    private fun recency(year: Int) = mapOf(Trie.RECENCY_COL to year(year))

    private fun CompactionMerge.rowsOf(result: CompactionMerge.Result) =
        result.openAllAsRelation().use { rel ->
            rel.toMaps(SNAKE_CASE_STRING).map { row ->
                row.mapValues { (k, v) -> if (k == "_iid") ByteBuffer.wrap(v as ByteArray) else v }
            }
        }

    private fun withSegments(recencies: List<Int?> = listOf(null, null), block: suspend (List<MemorySegment>) -> Unit) = runTest {
        LiveTable.open(al, foo, 0L)
            .indexTx(Instant.parse("2020-01-01T00:00:00Z"), "foo" to 0L, "bar" to 0L)
            .indexTx(Instant.parse("2021-01-01T00:00:00Z"), "bar" to 1L)
            .use { lt0 ->
                LiveTable.open(al, foo, 0L)
                    .indexTx(Instant.parse("2022-01-01T00:00:00Z"), "foo" to 1L)
                    .indexTx(Instant.parse("2023-01-01T00:00:00Z"), "foo" to 2L, "bar" to 2L)
                    .use { lt1 ->
                        listOf(lt0, lt1).zip(recencies)
                            .safeMap { (lt, recency) ->
                                val rel =
                                    if (recency == null) lt.relation.openSlice(al)
                                    else Relation(al, Schema(lt.relation.schema.fields + (Trie.RECENCY_COL ofType INSTANT))).apply {
                                        append(lt.relation)
                                        val recencyVec = this[Trie.RECENCY_COL]
                                        repeat(rowCount) { recencyVec.writeObject(year(recency)) }
                                    }
                                MemorySegment(lt.trie.compactLogs().withIidReader(rel["_iid"]), rel)
                            }
                            .useAll { block(it) }
                    }
            }
    }

    @Test
    fun `merging segments yields each iid's events newest first`() = withSegments { segments ->
        CompactionMerge(al, writesRecency = false).use { segMerge ->
            segMerge.mergeSegments(segments, null, RecencyPartitioning.Preserve(null)).use { results ->
                assertEquals(
                    listOf(
                        listOf(
                            put("bar", 2, 2023), put("bar", 1, 2021), put("bar", 0, 2020),
                            put("foo", 2, 2023), put("foo", 1, 2022), put("foo", 0, 2020)
                        )
                    ),
                    results.map { segMerge.rowsOf(it) }
                )
            }
        }
    }

    @Test
    fun `merging buffer-pool segments reads none of their data files through the memory cache`(@TempDir rootPath: Path) = runTest {
        val mappedPaths = ConcurrentLinkedQueue<Path>()
        val pathLoader = object : MemoryCache.PathLoader by MemoryCache.PathLoader() {
            override fun load(path: Path, arena: Arena): MappedSegment =
                MemoryCache.PathLoader().load(path, arena).also { mappedPaths.add(path) }
        }

        MemoryCache(al, 1L shl 24, pathLoader).use { memoryCache ->
            LocalStorage(al, memoryCache.openForDatabase(null), epoch = 0, rootPath = rootPath).use { bp ->
                val slug = TableSlug.of(foo)

                val trieKeys = listOf(
                    LiveTable.open(al, foo, 0L)
                        .indexTx(Instant.parse("2020-01-01T00:00:00Z"), "foo" to 0L, "bar" to 0L)
                        .indexTx(Instant.parse("2021-01-01T00:00:00Z"), "bar" to 1L),
                    LiveTable.open(al, foo, 1L)
                        .indexTx(Instant.parse("2022-01-01T00:00:00Z"), "foo" to 1L)
                        .indexTx(Instant.parse("2023-01-01T00:00:00Z"), "foo" to 2L, "bar" to 2L)
                ).mapIndexed { blockIdx, lt -> lt.use { it.finishBlock(bp, slug, blockIdx.toLong()).writtenTrie!!.trieKey } }

                PageMetadata.Factory(al, bp, 1024).use { mm ->
                    trieKeys.safeMap { BufferPoolSegment.open(al, bp, mm, slug, it) }.useAll { segments ->
                        CompactionMerge(al, writesRecency = false).use { segMerge ->
                            segMerge.mergeSegments(segments, null, RecencyPartitioning.Preserve(null)).use { results ->
                                assertEquals(
                                    listOf(
                                        listOf(
                                            put("bar", 2, 2023), put("bar", 1, 2021), put("bar", 0, 2020),
                                            put("foo", 2, 2023), put("foo", 1, 2022), put("foo", 0, 2020)
                                        )
                                    ),
                                    results.map { segMerge.rowsOf(it) }
                                )
                            }
                        }
                    }
                }

                assertEquals(
                    trieKeys.map { rootPath.resolve(slug.metaFilePath(it)) }.toSet(),
                    mappedPaths.toSet(),
                    "the memory cache maps the segments' meta files and none of their data files"
                )
            }
        }
    }

    @Test
    fun `a merge whose coroutine is cancelled throws rather than running to the end`() = withSegments { segments ->
        var returned = false

        CompactionMerge(al, writesRecency = false).use { segMerge ->
            val res = runCatching {
                coroutineScope {
                    cancel()
                    segMerge.mergeSegments(segments, null, RecencyPartitioning.Preserve(null)).close()
                    returned = true
                }
            }

            assertInstanceOf(CancellationException::class.java, res.exceptionOrNull())
        }

        assertFalse(returned)
    }

    @Test
    fun `a path filter restricts the merge to the iids under that path`() = withSegments { segments ->
        CompactionMerge(al, writesRecency = false).use { segMerge ->
            segMerge.mergeSegments(segments, byteArrayOf(2), RecencyPartitioning.Preserve(null)).use { results ->
                assertEquals(
                    listOf(listOf(put("bar", 2, 2023), put("bar", 1, 2021), put("bar", 0, 2020))),
                    results.map { segMerge.rowsOf(it) }
                )
            }
        }
    }

    // TODO(#6263): goes once recency branching is unconditional
    @Test
    fun `partitioning by recency splits superseded events into weekly files`() = withSegments { segments ->
        CompactionMerge(al, writesRecency = false).use { segMerge ->
            segMerge.mergeSegments(segments, null, RecencyPartitioning.Partition).use { results ->
                assertEquals(
                    mapOf(
                        "r20210104.arrow" to listOf(put("bar", 0, 2020)),
                        "r20220103.arrow" to listOf(put("foo", 0, 2020)),
                        "r20230102.arrow" to listOf(put("bar", 1, 2021), put("foo", 1, 2022)),
                        "rc.arrow" to listOf(put("bar", 2, 2023), put("foo", 2, 2023)),
                    ),
                    results.associate { it.path.fileName.toString() to segMerge.rowsOf(it) }
                )
            }
        }
    }

    private fun CompactionMerge.iidRunEndsOf(result: CompactionMerge.Result) =
        result.openAllAsRelation().use { rel ->
            (rel["_iid"] as? RunEndEncodedVector)?.let { iid -> (0..<iid.runCount).map { iid.runEnd(it) } }
        }

    private val historical = RecencyPartitioning.Preserve(LocalDate.of(2023, 1, 2))

    @Test
    fun `with the iid run-end encoded, a historical merge writes the same rows as one run per entity`() = withSegments { segments ->
        CompactionMerge(al).use { plain ->
            CompactionMerge(al, reeIids = true).use { encoded ->
                plain.mergeSegments(segments, null, historical).use { plainResults ->
                    encoded.mergeSegments(segments, null, historical).use { encodedResults ->
                        assertEquals(plainResults.map { plain.rowsOf(it) }, encodedResults.map { encoded.rowsOf(it) })
                        assertEquals(listOf(listOf(3, 6)), encodedResults.map { encoded.iidRunEndsOf(it) })
                    }
                }
            }
        }
    }

    @Test
    fun `with the iid run-end encoded, a current-tier merge still stores its iids plain`() = withSegments { segments ->
        CompactionMerge(al, reeIids = true).use { encoded ->
            encoded.mergeSegments(segments, null, RecencyPartitioning.Preserve(null)).use { results ->
                assertEquals(listOf(null), results.map { encoded.iidRunEndsOf(it) })
            }
        }
    }

    @Test
    fun `with the iid run-end encoded, each weekly file holds its own runs and the current file stays plain`() = withSegments { segments ->
        CompactionMerge(al).use { plain ->
            CompactionMerge(al, reeIids = true).use { encoded ->
                plain.mergeSegments(segments, null, RecencyPartitioning.Partition).use { plainResults ->
                    encoded.mergeSegments(segments, null, RecencyPartitioning.Partition).use { encodedResults ->
                        assertEquals(
                            plainResults.associate { it.path.fileName.toString() to plain.rowsOf(it) },
                            encodedResults.associate { it.path.fileName.toString() to encoded.rowsOf(it) }
                        )

                        assertEquals(
                            mapOf(
                                "r20210104.arrow" to listOf(1),
                                "r20220103.arrow" to listOf(1),
                                "r20230102.arrow" to listOf(1, 2),
                                "rc.arrow" to null
                            ),
                            encodedResults.associate { it.path.fileName.toString() to encoded.iidRunEndsOf(it) }
                        )
                    }
                }
            }
        }
    }

    @Test
    fun `a trie written with the iid run-end encoded has the same metadata and pages as a plain one`() =
        withSegments { segments ->
            MemoryStorage(al, epoch = 0).use { bp ->
                val slug = TableSlug.of(foo)
                val trieWriter = PageTrieWriter(al, bp, calculateBlooms = true)

                suspend fun writeTrie(reeIids: Boolean, trieKey: String, pageSize: Int) =
                    CompactionMerge(al, reeIids).use { segMerge ->
                        segMerge.mergeSegments(segments, null, historical).use { results ->
                            val result = results.single()
                            Relation.loader(al, result.openForRead()).use { loader ->
                                trieWriter.writePageTree(slug, trieKey, loader, result.leaves, pageSize, part = null)
                            }
                        }
                    }

                fun pagesOf(trieKey: String) =
                    Relation.loader(al, bp.getByteArray(slug.dataFilePath(trieKey))).use { loader ->
                        Relation(al, loader.schema).use { rel ->
                            buildList {
                                while (loader.loadNextPage(rel))
                                    add(rel.toMaps(SNAKE_CASE_STRING).map { row -> row.mapValues { (_, v) -> if (v is ByteArray) ByteBuffer.wrap(v) else v } })
                            }
                        }
                    }

                fun iidRunCountsOf(trieKey: String) =
                    Relation.loader(al, bp.getByteArray(slug.dataFilePath(trieKey))).use { loader ->
                        Relation(al, loader.schema).use { rel ->
                            buildList { while (loader.loadNextPage(rel)) add((rel["_iid"] as RunEndEncodedVector).runCount) }
                        }
                    }

                for ((pageSize, expectedRunCounts) in listOf(1024 to listOf(2), 2 to listOf(1, 1))) {
                    writeTrie(false, "l01-r20230102-b00", pageSize)
                    writeTrie(true, "l01-r20230102-b01", pageSize)

                    assertArrayEquals(
                        bp.getByteArray(slug.metaFilePath("l01-r20230102-b00")),
                        bp.getByteArray(slug.metaFilePath("l01-r20230102-b01")),
                        "meta files, page size $pageSize"
                    )

                    assertEquals(pagesOf("l01-r20230102-b00"), pagesOf("l01-r20230102-b01"), "pages, page size $pageSize")
                    assertEquals(expectedRunCounts, iidRunCountsOf("l01-r20230102-b01"), "runs per page, page size $pageSize")
                }
            }
        }

    @ParameterizedTest(name = "carrying recency: {0}")
    @ValueSource(booleans = [false, true])
    fun `a part file's leaves sit at or below its part, however few its rows`(withRecency: Boolean) =
        withSegments(recencies = if (withRecency) listOf(2024, 2025) else listOf(null, null)) { segments ->
            val part = byteArrayOf(2)

            MemoryStorage(al, epoch = 0).use { bp ->
                val slug = TableSlug.of(foo)
                val trieKey = "l02-r20250106-p2-b00"

                CompactionMerge(al, writesRecency = withRecency).use { segMerge ->
                    segMerge.mergeSegments(segments, part, RecencyPartitioning.Preserve(LocalDate.of(2025, 1, 6))).use { results ->
                        val result = results.single()
                        Relation.loader(al, result.openForRead()).use { loader ->
                            assertEquals(withRecency, loader.schema.fields.any { it.name == Trie.RECENCY_COL })
                            PageTrieWriter(al, bp, calculateBlooms = true).writePageTree(slug, trieKey, loader, result.leaves, 1024, part)
                        }
                    }
                }

                val leafPaths = Relation.loader(al, bp.getByteArray(slug.metaFilePath(trieKey))).use { loader ->
                    Relation(al, loader.schema).use { rel ->
                        loader.loadNextPage(rel)
                        ArrowHashTrie(rel["nodes"]).leaves.map { it.path.toList() }
                    }
                }

                assertEquals(listOf(part.toList()), leafPaths)
            }
        }

    @Test
    fun `writing recency, each superseded event carries its recency into its weekly file`() = withSegments { segments ->
        CompactionMerge(al, writesRecency = true).use { segMerge ->
            segMerge.mergeSegments(segments, null, RecencyPartitioning.Partition).use { results ->
                assertEquals(
                    mapOf(
                        "r20210104.arrow" to listOf(put("bar", 0, 2020) + recency(2021)),
                        "r20220103.arrow" to listOf(put("foo", 0, 2020) + recency(2022)),
                        "r20230102.arrow" to listOf(put("bar", 1, 2021) + recency(2023), put("foo", 1, 2022) + recency(2023)),
                        "rc.arrow" to listOf(put("bar", 2, 2023), put("foo", 2, 2023)),
                    ),
                    results.associate { it.path.fileName.toString() to segMerge.rowsOf(it) }
                )
            }
        }
    }

    @Test
    fun `a same-transaction event overridden by a later one is resolved away before partitioning by recency`() = runTest {
        LiveTable.open(al, foo, 0L).indexTxEvents(
            Instant.parse("2020-01-01T00:00:00Z"),
            Triple(1L, 2023, 2024), Triple(2L, 2022, 2025)
        ).use { lt ->
            val rel = lt.relation.openSlice(al)
            MemorySegment(lt.trie.compactLogs().withIidReader(rel["_iid"]), rel).use { segment ->
                CompactionMerge(al, writesRecency = false).use { segMerge ->
                    segMerge.mergeSegments(listOf(segment), null, RecencyPartitioning.Partition).use { results ->
                        assertEquals(
                            mapOf(
                                "r20250106.arrow" to listOf(
                                    put("foo", 2, 2020) + mapOf("_valid_from" to year(2022), "_valid_to" to year(2025))
                                ),
                                "rc.arrow" to emptyList()
                            ),
                            results.associate { it.path.fileName.toString() to segMerge.rowsOf(it) }
                        )
                    }
                }
            }
        }
    }

    @Test
    fun `a historical merge carries each row's recency when every input carries it`() =
        withSegments(recencies = listOf(2024, 2025)) { segments ->
            CompactionMerge(al, writesRecency = true).use { segMerge ->
                segMerge.mergeSegments(segments, null, RecencyPartitioning.Preserve(LocalDate.of(2025, 1, 6))).use { results ->
                    assertEquals(
                        listOf(
                            listOf(
                                put("bar", 2, 2023) + recency(2025), put("bar", 1, 2021) + recency(2024), put("bar", 0, 2020) + recency(2024),
                                put("foo", 2, 2023) + recency(2025), put("foo", 1, 2022) + recency(2025), put("foo", 0, 2020) + recency(2024)
                            )
                        ),
                        results.map { segMerge.rowsOf(it) }
                    )

                    assertEquals(
                        RecencyRange(year(2024).toInstant().asMicros, year(2025).toInstant().asMicros),
                        results.flatMap { it.leaves }.map { it.recency }.reduce(RecencyRange::plus),
                        "the pages' recency range is that of the recency they carry"
                    )
                }
            }
        }

    // TODO(#6263): goes once recency branching is unconditional
    @Test
    fun `not writing recency, a historical merge drops it even when every input carries it`() =
        withSegments(recencies = listOf(2024, 2025)) { segments ->
            CompactionMerge(al, writesRecency = false).use { segMerge ->
                segMerge.mergeSegments(segments, null, RecencyPartitioning.Preserve(LocalDate.of(2025, 1, 6))).use { results ->
                    assertEquals(
                        listOf(
                            listOf(
                                put("bar", 2, 2023), put("bar", 1, 2021), put("bar", 0, 2020),
                                put("foo", 2, 2023), put("foo", 1, 2022), put("foo", 0, 2020)
                            )
                        ),
                        results.map { segMerge.rowsOf(it) }
                    )
                }
            }
        }

    @Test
    fun `a historical merge drops recency when any input lacks it`() =
        withSegments(recencies = listOf(2024, null)) { segments ->
            CompactionMerge(al, writesRecency = true).use { segMerge ->
                segMerge.mergeSegments(segments, null, RecencyPartitioning.Preserve(LocalDate.of(2025, 1, 6))).use { results ->
                    assertEquals(
                        listOf(
                            listOf(
                                put("bar", 2, 2023), put("bar", 1, 2021), put("bar", 0, 2020),
                                put("foo", 2, 2023), put("foo", 1, 2022), put("foo", 0, 2020)
                            )
                        ),
                        results.map { segMerge.rowsOf(it) }
                    )
                }
            }
        }
}

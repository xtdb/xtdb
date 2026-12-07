package xtdb.arrow

import io.kotest.assertions.throwables.shouldThrow
import xtdb.api.error.Fault
import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.ArrowUnloader.Mode.FILE
import xtdb.arrow.ArrowUnloader.Mode.STREAM
import xtdb.test.AllocatorResolver
import java.nio.channels.Channels
import java.util.UUID

@ExtendWith(AllocatorResolver::class)
class ArrowUnloaderTest {

    private val fixedSizeListField =
        Field(
            "fsl", FieldType.nullable(ArrowType.FixedSizeList(2)),
            listOf(Field("\$data\$", FieldType.notNullable(ArrowType.Int(64, true)), null))
        )

    private fun mixed(al: BufferAllocator, n: Int = 20) =
        Relation(al, fixedSizeListField).apply {
            repeat(n) { idx ->
                writeRow(
                    mapOf(
                        "i64" to idx.toLong(),
                        "utf8" to if (idx % 3 == 0) null else "row-$idx".repeat(idx % 4 + 1),
                        "bool" to (idx % 2 == 0),
                        "nil" to null,
                        "uuid" to UUID(0, idx.toLong()),
                        "s" to if (idx % 5 == 0) null else mapOf("a" to idx.toLong(), "b" to if (idx % 2 == 0) null else "b-$idx"),
                        "l" to if (idx % 7 == 0) null else List(idx % 3) { (idx * 10 + it).toLong() },
                        "ll" to List(idx % 3) { j -> List(j) { k -> "x$idx-$k" } },
                        "duv" to when (idx % 4) {
                            0 -> idx.toLong()
                            1 -> "utf8-$idx"
                            2 -> null
                            else -> idx % 2 == 0
                        },
                        "fsl" to if (idx % 6 == 0) null else listOf(idx.toLong(), -idx.toLong()),
                    )
                )
            }
        }

    private val ranges = listOf(0 to 0, 0 to 1, 3 to 0, 3 to 9, 8 to 8, 11 to 9, 19 to 1, 20 to 0, 0 to 20)

    private fun Relation.rows(startIdx: Int, len: Int) = asMaps.subList(startIdx, startIdx + len)

    @Test
    fun `row ranges written to a file read back as those rows`(al: BufferAllocator) {
        mixed(al).use { rel ->
            val ch = ByteArrayChannel()

            ArrowUnloader.open(ch, rel.schema, FILE).use { unl ->
                for ((startIdx, len) in ranges) unl.writePage(rel, startIdx, len)
                unl.end()
            }

            Relation.loader(al, ch.toByteArray()).use { loader ->
                loader.pageCount shouldBe ranges.size
                for ((i, range) in ranges.withIndex()) {
                    val (startIdx, len) = range
                    withClue("rows [$startIdx, ${startIdx + len})") {
                        loader.loadPage(i, al).use { page ->
                            page.rowCount shouldBe len
                            page.asMaps shouldBe rel.rows(startIdx, len)
                        }
                    }
                }
            }
        }
    }

    @Test
    fun `a range past the relation's rows is refused`(al: BufferAllocator) {
        mixed(al).use { rel ->
            ArrowUnloader.open(ByteArrayChannel(), rel.schema, FILE).use { unl ->
                shouldThrow<Fault> { unl.writePage(rel, rel.rowCount - 2, 3) }
            }
        }
    }

    @Test
    fun `a page of another schema is refused`(al: BufferAllocator) {
        mixed(al).use { rel ->
            ArrowUnloader.open(ByteArrayChannel(), Schema(rel.schema.fields.drop(1)), FILE).use { unl ->
                shouldThrow<Fault> { unl.writePage(rel, 0, 1) }
            }
        }
    }

    @Test
    fun `row ranges written as a stream read back as those rows`(al: BufferAllocator) {
        mixed(al).use { rel ->
            val ch = ByteArrayChannel()

            ArrowUnloader.open(ch, rel.schema, STREAM).use { unl ->
                for ((startIdx, len) in ranges) unl.writePage(rel, startIdx, len)
                unl.end()
            }

            Relation.StreamLoader(al, Channels.newChannel(ch.toByteArray().inputStream())).use { loader ->
                Relation(al, loader.schema).use { page ->
                    for ((startIdx, len) in ranges) {
                        loader.loadNextPage(page) shouldBe true
                        page.asMaps shouldBe rel.rows(startIdx, len)
                    }
                    loader.loadNextPage(page) shouldBe false
                }
            }
        }
    }

    @Test
    fun `a range of a run-end encoded column re-encodes the runs it overlaps`(al: BufferAllocator) {
        val ree = RunEndEncodedVector(al, LongVector(al, true)).also { vec ->
            for ((v, len) in listOf(10L to 3, null to 2, 20L to 1, 30L to 4)) vec.writeRun(v, len)
        }

        Relation(al, linkedMapOf<String, Vector>("r" to ree), ree.valueCount).use { rel ->
            val cases = listOf(
                (0 to 10) to 4, (1 to 5) to 3, (3 to 2) to 1, (7 to 2) to 1, (2 to 8) to 4, (4 to 0) to 0, (10 to 0) to 0
            )

            val ch = ByteArrayChannel()
            ArrowUnloader.open(ch, rel.schema, FILE).use { unl ->
                for ((range, _) in cases) unl.writePage(rel, range.first, range.second)
                unl.end()
            }

            Relation.loader(al, ch.toByteArray()).use { loader ->
                for ((i, case) in cases.withIndex()) {
                    val (range, runCount) = case
                    val (startIdx, len) = range
                    withClue("rows [$startIdx, ${startIdx + len})") {
                        loader.loadPage(i, al).use { page ->
                            page.asMaps shouldBe rel.rows(startIdx, len)
                            (page["r"] as RunEndEncodedVector).runCount shouldBe runCount
                        }
                    }
                }
            }
        }
    }

    @Test
    fun `a range larger than the scratch buffer streams through it`(al: BufferAllocator) {
        Relation(al).use { rel ->
            repeat(5000) { rel.writeRow(mapOf("s" to "x".repeat(it % 97 + 1) + it, "n" to it.toLong())) }

            val ch = ByteArrayChannel()
            ArrowUnloader.open(ch, rel.schema, FILE).use { unl -> unl.writePage(rel, 999, 4000); unl.end() }

            Relation.loader(al, ch.toByteArray()).use { loader ->
                loader.loadPage(0, al).use { it.asMaps shouldBe rel.rows(999, 4000) }
            }
        }
    }
}

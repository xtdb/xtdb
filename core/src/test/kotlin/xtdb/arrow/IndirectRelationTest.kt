package xtdb.arrow

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorIndirection.Masked
import xtdb.arrow.VectorIndirection.Selected
import xtdb.test.AllocatorResolver

private const val ROWS = 200

@ExtendWith(AllocatorResolver::class)
class IndirectRelationTest {

    private fun BufferAllocator.openRel(): RelationReader =
        RelationReader.from(
            mapOf(
                "a" to Vector.fromList(this, List(ROWS) { it.toLong() }),
                "b" to Vector.fromList(this, List(ROWS) { if (it % 7 == 0) null else "s$it" }),
            ),
            ROWS
        )

    @Test
    fun `stacked masks refine to one mask over the unmasked rows`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val once = rel.select(rowMask(ROWS) { it % 3 != 1 })
            val twice = once.select(rowMask(once.rowCount) { it % 2 == 0 || it in 40..45 }) as IndirectRelation
            val expected = (0 until ROWS).filter { it % 3 != 1 }.filterIndexed { k, _ -> k % 2 == 0 || k in 40..45 }

            val mask = (twice.indirection as Masked).mask
            mask.rowCount shouldBe ROWS
            mask.toSelection().toList() shouldBe expected

            twice.rowCount shouldBe expected.size
            twice.cols.values.all { it is IndirectVector && (it.indirection as Masked).mask === mask } shouldBe true
            twice.asMaps shouldBe rel.select(expected.toIntArray()).asMaps
        }
    }

    @Test
    fun `a mask over a selected relation's columns is one selection over each base column`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val idxs = IntArray(ROWS / 2) { ROWS - 1 - 2 * it }
            val mask = rowMask(idxs.size) { it % 3 != 0 }
            val expected = idxs.filterIndexed { k, _ -> k % 3 != 0 }.toIntArray()

            rel.select(idxs).select(mask).let { masked ->
                masked.cols.values.all { it is IndirectVector && it.indirection == Selected(expected, ROWS) } shouldBe true
                masked.asMaps shouldBe rel.select(expected).asMaps
            }
        }
    }

    @Test
    fun `select resolves to the unmasked rows in one gather`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val mask = rowMask(ROWS) { it % 3 == 0 || it in 60..70 }
            val masked = rel.select(mask)
            val expected = rel.select(mask.toSelection())

            val idxs = intArrayOf(masked.rowCount - 1, 0, 21, 21, 22)
            masked.select(idxs).let { sel ->
                sel.asMaps shouldBe expected.select(idxs).asMaps
                sel.cols.values.none { (it as? IndirectVector)?.indirection is Masked } shouldBe true
            }
        }
    }

    @Test
    fun `a selection over a selected relation is one selection over the base relation`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val idxs = IntArray(ROWS / 2) { ROWS - 1 - 2 * it }
            val idxs2 = intArrayOf(idxs.size - 1, 0, 7, 7, 30)
            val expected = IntArray(idxs2.size) { idxs[idxs2[it]] }

            (rel.select(idxs).select(idxs2) as IndirectRelation).let { selected ->
                selected.indirection shouldBe Selected(expected, ROWS)
                selected.cols.values.all { it is IndirectVector && it.indirection == Selected(expected, ROWS) } shouldBe true
                selected.asMaps shouldBe rel.asMaps.let { maps -> expected.map { maps[it] } }
            }
        }
    }

    @Test
    fun `a relation selected with a footprint hands every column that footprint`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val perm = IntArray(ROWS) { (it * 37) % ROWS }
            val footprint = Mask.all(ROWS)
            val selected = rel.select(perm, footprint)

            selected.cols.values.all { it is IndirectVector && (it.indirection as Selected).footprint === footprint } shouldBe true
            selected.asMaps shouldBe rel.select(perm).asMaps
        }
    }

    @Test
    fun `a footprint over other than the relation's rows is refused`(al: BufferAllocator) {
        al.openRel().use { rel ->
            shouldThrow<IllegalArgumentException> { rel.select(intArrayOf(0, 1), Mask.all(ROWS + 1)) }
        }
    }

    private val RelationReader.indirections get() = cols.values.map { (it as IndirectVector).indirection }

    private fun List<VectorIndirection>.allSame() = all { it === first() }

    @Test
    fun `the columns of a selected relation share one indirection`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val idxs = IntArray(ROWS / 2) { ROWS - 1 - 2 * it }
            val mask = rowMask(ROWS) { it % 3 != 1 }

            val selections = listOf(
                rel.select(idxs), rel.select(mask),
                rel.select(idxs).select(intArrayOf(3, 0, 3)), rel.select(mask).select(rowMask(mask.cardinality) { it % 2 == 0 }),
            )

            for (selected in selections) selected.indirections.allSame() shouldBe true
        }
    }

    @Test
    fun `columns sharing an indirection share the one composed over them`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val idxs = IntArray(ROWS / 2) { ROWS - 1 - 2 * it }
            val other = rel["a"].select(IntArray(ROWS / 2) { it })
            val mixed = RelationReader.from(rel.select(idxs).cols + ("c" to other), idxs.size)
            val idxs2 = intArrayOf(idxs.size - 1, 0, 7, 7, 30)
            val mask = rowMask(idxs.size) { it % 3 == 0 }

            for ((selected, picked) in listOf(mixed.select(idxs2) to idxs2, mixed.select(mask) to mask.toSelection())) {
                val (a, b, c) = selected.indirections
                (a === b) shouldBe true
                (a === c) shouldBe false
                selected.asMaps shouldBe mixed.asMaps.let { maps -> picked.map { maps[it] } }
            }
        }
    }

    @Test
    fun `a slice outlives the relation it was sliced from`(al: BufferAllocator) {
        val mask = rowMask(ROWS) { it % 4 == 1 }
        val rel = al.openRel()
        val expected = rel.select(mask.toSelection()).asMaps

        rel.select(mask).use { masked ->
            masked.openSlice(al)
        }.use { slice ->
            slice.rowCount shouldBe mask.cardinality
            slice.asMaps shouldBe expected
        }
    }

    @Test
    fun `copying rows through a selection or a mask copies the rows they pick`(al: BufferAllocator) {
        al.openRel().use { rel ->
            val baseRows = rel.asMaps
            val idxs = IntArray(ROWS / 2) { ROWS - 1 - 2 * it }
            val mask = rowMask(ROWS) { it % 3 == 0 || it in 60..70 }

            for ((indirected, picked) in listOf(rel.select(idxs) to idxs, rel.select(mask) to mask.toSelection())) {
                Relation(al).use { dest ->
                    val absent = dest.vectorFor("c", ArrowType.Int(64, true), true)
                    val copier = indirected.rowCopier(dest)

                    val rows = intArrayOf(5, picked.size - 1, 0, 5, 21, 21, 3)
                    copier.copyRows(rows)
                    copier.copyRange(10, 15)
                    copier.copyRow(7)

                    val copied = rows.toList() + (10 until 25) + 7

                    dest.rowCount shouldBe copied.size
                    dest.asMaps shouldBe copied.map { baseRows[picked[it]] }
                    absent.valueCount shouldBe copied.size
                    (0 until copied.size).all { absent.isNull(it) } shouldBe true
                }
            }
        }
    }
}

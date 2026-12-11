package xtdb.segment

import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import xtdb.segment.TestSegment.Companion.seg
import xtdb.segment.TestTrie.Companion.b
import xtdb.segment.TestTrie.Companion.l
import java.util.function.Predicate

class MergeWalkTest {

    private class OpenedPage(val page: TestSegment.Page) : AutoCloseable {
        override fun close() = Unit
    }

    private val TestSegment.Page.rendered get() = "$name $pageIdx"

    private fun ByteArray.rendered() = joinToString(prefix = "[", postfix = "]")

    private suspend fun MergePlan<*>.steps(openTask: (ByteArray) -> Boolean = { true }): List<String> =
        walk { page -> OpenedPage(page as TestSegment.Page) }.use { walk ->
            buildList {
                while (true) {
                    when (val step = walk.next() ?: break) {
                        is MergeWalk.Step.Task -> {
                            if (openTask(step.path)) step.pages.forEach { it.open() }
                            add("task ${step.path.rendered()}: ${step.pages.joinToString { (it.page as TestSegment.Page).rendered }}")
                        }

                        is MergeWalk.Step.Release -> step.use {
                            add("release ${it.states.joinToString { state -> state.page.rendered }}")
                        }
                    }
                }
            }
        }

    private suspend fun plan(vararg segments: Segment<*>, pathPred: Predicate<ByteArray>? = null) =
        MergePlan.open(segments.toList(), pathPred)

    private suspend fun MergePlan<*>.tasks() = use { plan -> plan.steps { false } }

    @Test
    fun `test merge plan with null nodes #2700`() = runTest {
        withClue("part 1") {
            val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)))
            val log = seg("log", l(0))
            val log2 = seg("log2", b(null, null, l(0), l(1)))

            plan(t1, log, log2).tasks() shouldBe listOf(
                "task [0, 0]: log 0",
                "task [0, 1]: t1 0, log 0",
                "task [0, 2]: log 0",
                "task [0, 3]: t1 1, log 0",
                "task [1]: t1 2, log 0",
                "task [2]: log 0, log2 0",
                "task [3]: t1 3, log 0, log2 1",
            )
        }

        withClue("part 2") {
            val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)))
            val t2 = seg(
                "t2",
                b(
                    b(l(0), l(1), null, b(null, l(2), null, l(3))),
                    null, null,
                    b(null, l(4), null, l(5))
                )
            )

            plan(t1, t2).tasks() shouldBe listOf(
                "task [0, 0]: t2 0",
                "task [0, 1]: t1 0, t2 1",
                "task [0, 3, 0]: t1 1",
                "task [0, 3, 1]: t1 1, t2 2",
                "task [0, 3, 2]: t1 1",
                "task [0, 3, 3]: t1 1, t2 3",
                "task [1]: t1 2",
                "task [3, 0]: t1 3",
                "task [3, 1]: t1 3, t2 4",
                "task [3, 2]: t1 3",
                "task [3, 3]: t1 3, t2 5",
            )
        }
    }

    @Test
    fun `each opened page is released, then closed, when the walk leaves its leaf's path`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)), closeLog)
        val log = seg("log", l(0), closeLog)

        plan(t1, log).use { it.steps() } shouldBe listOf(
            "task [0, 0]: log 0",
            "task [0, 1]: t1 0, log 0",
            "release t1 0",
            "task [0, 2]: log 0",
            "task [0, 3]: t1 1, log 0",
            "release t1 1",
            "task [1]: t1 2, log 0",
            "release t1 2",
            "task [2]: log 0",
            "task [3]: t1 3, log 0",
            "release t1 3",
            "release log 0",
        )

        closeLog.map { it.rendered } shouldBe listOf("t1 0", "t1 1", "t1 2", "t1 3", "log 0")
    }

    @Test
    fun `a page no task opened is neither released nor closed`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)), closeLog)
        val log = seg("log", l(0), closeLog)

        plan(t1, log).use { plan -> plan.steps { it.contentEquals(byteArrayOf(1)) } }
            .filter { it.startsWith("release") }
            .shouldBe(listOf("release t1 2", "release log 0"))

        closeLog.map { it.rendered } shouldBe listOf("t1 2", "log 0")
    }

    @Test
    fun `a walk closed part-way closes the pages it opened, and the plan its segments' metadata`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)), closeLog)
        val log = seg("log", l(0), closeLog)

        plan(t1, log).use { plan ->
            plan.walk { page -> OpenedPage(page as TestSegment.Page) }.use { walk ->
                repeat(2) { (walk.next() as MergeWalk.Step.Task).pages.forEach { it.open() } }
            }

            closeLog.map { it.rendered } shouldBe listOf("t1 0", "log 0")
        }

        t1.openMetadataCount shouldBe 0
        log.openMetadataCount shouldBe 0
    }

    @Test
    fun `a walk with no paths to visit has no steps`() = runTest {
        plan().use { it.steps() } shouldBe emptyList()
        plan(seg("t1", b(l(0), l(1), null, null)), pathPred = { it.isEmpty() }).use { it.steps() } shouldBe emptyList()
    }
}

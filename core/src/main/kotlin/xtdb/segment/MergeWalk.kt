package xtdb.segment

import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.trie.HashTrie
import xtdb.trie.conjPath
import xtdb.util.closeAll
import java.util.function.Predicate

/**
 * A trie leaf's page, as a [MergeWalk] holds it.
 * Its state [S] is opened at the first task that reads the page, and closed, then the page, when the walk leaves the leaf's path.
 */
class MergePage<S : AutoCloseable> internal constructor(
    pageMeta: () -> Segment.PageMeta<*>,
    private val openState: suspend (Segment.Page<*>) -> S,
) : AutoCloseable {
    internal val pageMeta by lazy(LazyThreadSafetyMode.NONE, pageMeta)

    val page: Segment.Page<*> get() = pageMeta.page

    var state: S? = null
        private set

    /**
     * Pages of one segment share state that isn't thread-safe, so a task's pages may open concurrently only on one thread.
     */
    suspend fun open(): S = state ?: openState(page).also { state = it }

    override fun close() {
        try {
            state?.close()
        } finally {
            state = null
            page.close()
        }
    }
}

/**
 * Walks a [MergePlan]'s tries in lockstep, depth first, in IID-path order, one [next] at a time.
 * A subtree is planned only as the walk reaches it, so a walk closed part-way plans nothing beyond where it got.
 */
class MergeWalk<S : AutoCloseable> internal constructor(
    segMetas: List<Segment.Metadata<*>>,
    private val pathPred: Predicate<ByteArray>?,
    private val pageSelection: PageSelection?,
    private val openState: suspend (Segment.Page<*>) -> S,
) : AutoCloseable {

    sealed interface Step<S : AutoCloseable> {
        /**
         * The merge of [pages] over the IIDs under [path].
         * [pages] are those the plan's page selection reads, of the pages whose leaves the walk holds at [path]; [skippedPageCount] counts the rest.
         * Empty where it reads none of them.
         */
        class Task<S : AutoCloseable>(val path: ByteArray, val pages: List<MergePage<S>>, val skippedPageCount: Int) : Step<S>

        /**
         * The opened pages whose leaf sits at the path the walk has just left: no later task reads them.
         * Closing this closes them, and it is the caller's to close.
         */
        class Release<S : AutoCloseable>(private val pages: List<MergePage<S>>) : Step<S>, AutoCloseable {
            val states: List<S> get() = pages.mapNotNull { it.state }

            override fun close() = pages.closeAll()
        }
    }

    private sealed interface Input<S : AutoCloseable> {
        class Branch<S : AutoCloseable>(val children: () -> List<List<Input<S>>>) : Input<S>
        class Leaf<S : AutoCloseable>(val page: MergePage<S>) : Input<S>
    }

    private fun <L> inputs(segMeta: Segment.Metadata<L>, node: HashTrie.Node<L>): List<Input<S>> =
        when (node) {
            is HashTrie.IidBranch ->
                listOf(Input.Branch { node.hashChildren.map { child -> child?.let { inputs(segMeta, it) }.orEmpty() } })

            is HashTrie.RecencyBranch -> node.buckets.flatMap { inputs(segMeta, it.node) }

            is HashTrie.Leaf ->
                @Suppress("UNCHECKED_CAST")
                listOf(Input.Leaf(MergePage({ segMeta.page(node as L) }, openState)))
        }

    private fun <L> Segment.Metadata<L>.rootInputs() = trie.rootNode?.let { inputs(this, it) }.orEmpty()

    private inner class Frame(val path: ByteArray, val inputs: List<Input<S>>, val pagesAtPath: List<MergePage<S>>) {
        private val taskPages = inputs.mapNotNull { (it as? Input.Leaf)?.page }.takeIf { it.size == inputs.size }

        private val children by lazy(LazyThreadSafetyMode.NONE) { inputs.map { (it as? Input.Branch)?.children?.invoke() } }

        private var visited = 0

        val isExhausted get() = visited == DEFAULT_LEVEL_WIDTH

        fun task(): Step.Task<S>? {
            val pages = taskPages ?: return null
            visited = DEFAULT_LEVEL_WIDTH
            val selected = pageSelection?.select(pages) { it.pageMeta } ?: pages
            return Step.Task(path, selected, pages.size - selected.size)
        }

        fun nextChild(): Frame? {
            val bucket = visited++
            val childInputs = mutableListOf<Input<S>>()
            val childPages = mutableListOf<MergePage<S>>()

            for ((input, inputChildren) in inputs.zip(children)) {
                if (inputChildren == null) childInputs += input
                else {
                    val bucketInputs = inputChildren[bucket]
                    childInputs += bucketInputs
                    bucketInputs.forEach { if (it is Input.Leaf) childPages += it.page }
                }
            }

            val childPath = conjPath(path, bucket.toByte())

            return if (childInputs.isEmpty() || pathPred?.test(childPath) == false) null
            else Frame(childPath, childInputs, childPages)
        }

        fun openedPages() = pagesAtPath.filter { it.state != null }
    }

    private val stack = ArrayDeque<Frame>()

    init {
        val inputs = segMetas.flatMap { it.rootInputs() }
        val path = ByteArray(0)

        if (inputs.isNotEmpty() && pathPred?.test(path) != false)
            stack.addLast(Frame(path, inputs, inputs.mapNotNull { (it as? Input.Leaf)?.page }))
    }

    /**
     * The next step, or null once the walk has left every path.
     */
    fun next(): Step<S>? {
        while (true) {
            val frame = stack.lastOrNull() ?: return null

            if (frame.isExhausted) {
                stack.removeLast()
                val opened = frame.openedPages()
                if (opened.isNotEmpty()) return Step.Release(opened)
                continue
            }

            frame.task()?.let { return it }
            frame.nextChild()?.let { stack.addLast(it) }
        }
    }

    /**
     * Closes the opened pages of every path the walk is inside - those a [Step.Release] has handed over are its caller's.
     */
    override fun close() {
        stack.asReversed().flatMap { it.openedPages() }.closeAll()
        stack.clear()
    }
}

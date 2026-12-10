package xtdb.segment

/**
 * The merge tasks for a set of segments, as the tree of IID path prefixes the planner split on.
 * Its [MergeTask] leaves MUST be consumed in [tasks] order — the order [MergeTask.lastUsedPages] is computed for.
 */
sealed interface MergePlan {
    class Branch(val children: List<MergePlan>) : MergePlan {
        init {
            require(children.isNotEmpty()) { "a merge-plan branch needs at least one child" }
        }
    }

    /**
     * The [MergeTask] leaves, depth first, children in order.
     */
    fun tasks(): Iterator<MergeTask> = object : AbstractIterator<MergeTask>() {
        private val walk = ArrayDeque<Iterator<MergePlan>>().apply { addLast(listOf(this@MergePlan).iterator()) }

        override fun computeNext() {
            while (true) {
                val siblings = walk.lastOrNull() ?: return done()

                if (!siblings.hasNext()) {
                    walk.removeLast()
                    continue
                }

                when (val node = siblings.next()) {
                    is Branch -> walk.addLast(node.children.iterator())
                    is MergeTask -> return setNext(node)
                }
            }
        }
    }
}

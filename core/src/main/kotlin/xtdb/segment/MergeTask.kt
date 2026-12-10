package xtdb.segment

import xtdb.util.closeAll

class MergeTask(val pages: List<Segment.Page<*>>, val path: ByteArray, val lastUsedPages: List<Segment.Page<*>>) : MergePlan, AutoCloseable {
    /**
     * Closes only the [lastUsedPages], those no later task uses — call once the relations loaded for this task are finished with.
     */
    override fun close() = lastUsedPages.closeAll()
}

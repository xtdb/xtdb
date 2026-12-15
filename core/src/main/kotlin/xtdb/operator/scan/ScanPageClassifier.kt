package xtdb.operator.scan

import xtdb.arrow.VectorIndirection.Mask
import xtdb.metadata.ContentMetadata
import xtdb.metadata.MetadataPredicate
import xtdb.segment.PageClassifier
import xtdb.segment.PageSelection
import xtdb.segment.PageSelection.PageClass
import xtdb.segment.Segment
import xtdb.trie.RecencyMicros

/**
 * A scan's [PageClassifier]: each page's class under [selection], given whether [contentPredicate] may match it.
 * Counts each page it classifies null as pruned in [metrics], and each page the plan passes as pruned or used - see [countPassed].
 */
class ScanPageClassifier(
    private val selection: PageSelection,
    private val contentPredicate: MetadataPredicate,
    private val metrics: ScanMetrics,
) : PageClassifier {
    override fun classify(meta: ContentMetadata, pages: Mask, fileRecency: RecencyMicros): Array<PageClass?> {
        val matchingContent = contentPredicate.select(meta, pages)
        val classes = arrayOfNulls<PageClass>(meta.pageCount)

        for (page in pages) {
            val pageClass = selection.classify(meta.temporalMetadata(page), meta.recency(page, fileRecency), matchingContent.isSet(page))
            if (pageClass == null) metrics.addPages(pruned = 1, used = 0)
            classes[page] = pageClass
        }

        return classes
    }

    /**
     * Which of one merge's [pages] the scan reads, as indices into them - see [PageSelection.select].
     */
    fun selectMerge(pages: List<Segment.Page>): IntArray = selection.select(pages)

    /**
     * Counts a page the scan's plan has passed: as used if any merge kept it, as pruned otherwise.
     */
    fun countPassed(kept: Boolean) =
        if (kept) metrics.addPages(pruned = 0, used = 1) else metrics.addPages(pruned = 1, used = 0)
}

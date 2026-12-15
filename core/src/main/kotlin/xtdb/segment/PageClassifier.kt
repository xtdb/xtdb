package xtdb.segment

import xtdb.arrow.VectorIndirection.Mask
import xtdb.metadata.ContentMetadata
import xtdb.segment.PageSelection.PageClass
import xtdb.trie.RecencyMicros

/**
 * Classifies a segment's pages from its meta file, for [Segment.Metadata.pages].
 */
fun interface PageClassifier {
    /**
     * @param pages the pages to classify, indexed as in [meta]
     * @param fileRecency the recency of the file [meta] describes; see [ContentMetadata.recency]
     * @return one class per page of [meta], by page index; null for a page outside [pages], or one that nothing in the query needs
     */
    fun classify(meta: ContentMetadata, pages: Mask, fileRecency: RecencyMicros): Array<PageClass?>
}

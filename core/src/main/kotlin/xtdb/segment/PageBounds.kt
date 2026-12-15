package xtdb.segment

import xtdb.log.proto.TemporalMetadata
import xtdb.trie.RecencyMicros

/**
 * Where a page, or a whole trie file, sits in time: what [PageSelection] classifies it by, besides its content.
 */
interface PageBounds {
    val temporalMetadata: TemporalMetadata
    val recency: RecencyMicros
}

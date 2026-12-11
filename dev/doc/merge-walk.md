# The merge walk

A scan and a compaction both read a table as the merge of its segments — its trie files plus, for a scan, the live index — entity by entity.
This page states the algorithm they share, the state it needs, and the constraints the storage format puts on it.
The object graph that implements it is derived from this page; anything in the code that isn't here is accidental.

## Prior art

- **K-way merge of sorted runs**, as in an LSM tree's read path and compaction: each segment is a run, sorted by IID.
- **Lockstep traversal of radix tries** (a trie "zip"): the segments' hash tries share one key space, IID path prefixes, so they are walked together, depth first.
- **Scoped lifetimes**, as in region-based memory management (Tofte and Talpin) and RAII: a page is open for at most one subtree of the walk.
- **Pull iteration** (Graefe's Volcano model): the walk's caller pulls one step at a time, so the walk is suspendable and can be abandoned.

## Inputs

- **K segments** (`Segment`).
  Each is a hash trie over IID: a branch at depth *d* splits on the *d*-th 2-bit digit of the IID into four children; a leaf is a page of events, sorted by IID.
  A branch may also split by recency, into buckets that each hold a subtree over the same IID range; for the walk, a recency branch is the list of its buckets' nodes.
- **A path predicate** over IID prefixes, or none: for a scan, from the query's IID selection; for a compaction, from the job's partition.
- **For a scan, a `PageSelection`:** the query's temporal bounds, and whether the query projects temporal columns or clamps valid time.
  Each buffer-pool segment also carries the query's content predicate, which its page metadata can test (min/max, blooms).
- **For a compaction:** nothing more; every page is read.

## The algorithm

1. **Select the files** (scan only; a compaction's job names its files).
   The scan runs its `PageSelection` over the trie catalog's current files as though each were a page, with no content predicate (`filter-tries`).
   Then, for scan and compaction alike, a segment whose partition fails the path predicate is dropped (`MergePlan.open`, `MergePlan.openScan`).
   The live index's segments are never dropped.

1. **Open each segment's metadata.**
   - A buffer-pool segment copies its meta file's trie into Arrow memory of its own (`ArrowHashTrie.openCopy`), then releases the meta file before the open returns.
     The copy keeps every node, so the walk reads it as it would the file's; of each leaf it keeps only the data-page index, not the page's column metadata.
   - For a scan (`Segment.Scannable.openScanMetadata`), it also classifies every page on a path the predicate accepts on its own against the query (`PageClass`):
     `EMIT` (its rows can be output), `SUPERSEDE` (its rows can change an emit row's multiplicity), `CONSTRAIN` (its rows can change an emit row's bounds, or erase it), or `DEAD`.
     It keeps each page's class, temporal bounds and recency (`PageBounds`) in arrays indexed by data-page index; a `DEAD` page is kept too, and dropped at step 4.
   - For a compaction it keeps the trie only, and a page is looked up as the walk reaches its leaf.
   - A live-index segment's trie is already on the heap, and its pages have no metadata: for a scan, each is unbounded, and classified the first time step 4 selects a task it is in.

1. **Walk the K tries in lockstep, depth first, from the empty path** (`MergeWalk`).
   At path *P* the walk holds the *inputs*: for each segment, its nodes at *P* — where a segment's leaf sits above *P*, that leaf is the input at *P* and at every path beneath it.
   - A path the predicate rejects, or with no inputs, is skipped, with everything beneath it.
   - If every input is a leaf, *P* is a **task**: the merge of those pages over the IIDs under *P*.
   - Otherwise the walk visits *P*'s four children in digit order.
   - The walk descends into a subtree only when its caller asks for the next step, so a walk abandoned part-way never plans what it didn't reach.

1. **Select the task's pages** (scan only; compaction reads them all).
   The `EMIT` pages, then each other non-`DEAD` page that may affect one of them (`PageSelection.select`): any page that may hold an erase, and otherwise, by whether the query projects unclamped temporal columns, a page whose system time and valid time overlap an emit page's, or a `SUPERSEDE` page.
   A task with no `EMIT` page reads nothing, but it is still a task.
   The pages a task doesn't read count as pruned in EXPLAIN ANALYZE, which counts per task, so a page beneath several tasks counts in each.
   This step depends on the task's whole page set, which is why it can't fold into step 2.

1. **Merge the task.**
   Each page not yet loaded is loaded, once, at the first task that reads it (`MergePage.open`).
   A task's pages may load concurrently, but only on one thread: a segment's pool of loaded relations isn't thread-safe.
   The task's pages are merged by IID; each entity's events are resolved bitemporally (`ScanCursor`), or written to the output files (`SegmentMerge`, which first resolves the same-system-time events of each page from an L0 file or the live index against each other).
   For a scan, a page's surviving rows accumulate in that page's output as tasks read it.

1. **Release a page when the walk leaves its leaf's path** (`MergeWalk.Step.Release`).
   A page whose leaf sits at *Q* is read only by tasks at or beneath *Q*, and depth first those tasks are contiguous.
   So when the walk leaves *Q*, each page at *Q* that some task loaded is finished: a scan emits its accepted rows once, then it is closed.
   A page no task loaded has nothing to emit or close.

1. **Close.**
   Closing the walk early — a scan under `LIMIT` — closes every loaded page of every path it is inside.
   The segments' metadata is closed separately, by the `MergePlan` that opened it.

## The state it needs

- **The stack of the paths the walk is inside**, each with its inputs and the pages whose leaf sits at that path.
  It is the recursion of step 3, and step 7 has to be able to reach it.
- **Per loaded page:** its loaded relation and, for a scan, its output — a `MergePage`'s state.
  It exists from the page's first task (step 5) to its release (step 6).
- **Per page in the metadata:** for a scan, its class and bounds (step 2), as primitive arrays rather than an object per page.
- **The segments' opened metadata**, from step 2 to the end of the walk.
  It has an owner of its own, the `MergePlan`: the walk reads it, and the scan or compaction closes the plan once its walk is done, which frees each trie's copy.

Nothing else outlives a single task.

## Constraints from the storage format

- **Pages of one [recency cell](recency-cells.md) share one loaded relation** (#6538): a task reads at most one page from a cell, so a page of a cell mustn't load while another of the same cell is still open.
  Step 6's scoping guarantees it, as two pages of a cell sit at different paths.
- **A scan's emitted rows outlive their page**: a page's output is emitted zero-copy, so the scan cursor, not the walk, closes what it emitted, after the page's release.

(ns xtdb.segment.buffer-pool-segment-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.db-catalog :as db]
            [xtdb.node :as xtn]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import (java.time Instant)
           (kotlin.coroutines EmptyCoroutineContext)
           (kotlin.jvm.functions Function2)
           (kotlinx.coroutines BuildersKt)
           (org.apache.arrow.memory BufferAllocator)
           (org.apache.arrow.vector.ipc.message ArrowRecordBatch)
           (xtdb.arrow RelationReader)
           (xtdb.metadata PageMetadata)
           (xtdb.segment BufferPoolSegment PageSelection Segment$Metadata Segment$Page Segment$PageMeta Segment$ScanPage)
           (xtdb.storage BufferPool)
           (xtdb.trie ArrowHashTrie$Leaf)
           (xtdb.table TableSlug)
           (xtdb.util TemporalBounds)))

(defn- load-page ^RelationReader [^Segment$Page page al]
  (BuildersKt/runBlocking EmptyCoroutineContext/INSTANCE
                          (reify Function2
                            (invoke [_ _scope cont] (.loadDataPage page al cont)))))

(defn- rel-iids [^RelationReader rel]
  (mapv (comp vec :xt/iid) (.getAsMaps rel)))

(defn- page-iids [page al]
  (rel-iids (load-page page al)))

(defn- pages [^Segment$Metadata seg-meta]
  (for [leaf (.getLeaves (.getTrie seg-meta))]
    (.getPage ^Segment$PageMeta (.page seg-meta leaf))))

(defn- failing-bp ^BufferPool [^BufferPool bp !fail?]
  (reify BufferPool
    (getFooter [_ k cont] (.getFooter bp k cont))
    (getRecordBatch [_ k idx _cont]
      (let [rb (.getRecordBatchSync bp k idx)]
        (if @!fail?
          (with-open [rb rb]
            (ArrowRecordBatch. (.getLength rb) (.getNodes rb) (vec (butlast (.getBuffers rb)))))
          rb)))))

(t/deftest the-pages-of-one-recency-cell-load-in-turn
  (with-open [node (xtn/start-node {:indexer {:page-limit 16}, :compactor {:threads 0}})]
    (xt/execute-tx node [(into [:put-docs :docs] (for [i (range 100)] {:xt/id i}))])
    (tu/flush-block! node)

    (let [db (db/primary-db node)
          bp (.getBufferPool db)
          meta-mgr (.getMetadataManager db)
          slug (TableSlug/of #xt/table docs)]

      (t/testing "each page's rows replace the last's"
        (util/with-open [al (util/->child-allocator (.getAllocator node) "segment-test")
                         seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00" nil)
                         seg-meta (.openMetadataSync seg)]
          (let [pages (pages seg-meta)
                iids (vec (mapcat (fn [^Segment$Page page]
                                    (try
                                      (page-iids page al)
                                      (finally (.close page))))
                                  pages))]
            (t/is (< 1 (count pages)))
            (t/is (= 100 (count iids) (count (set iids)))))))

      (t/testing "loading the page the cell already holds returns the same relation"
        (util/with-open [al (util/->child-allocator (.getAllocator node) "segment-test")
                         seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00" nil)
                         seg-meta (.openMetadataSync seg)]
          (let [^Segment$Page page (first (pages seg-meta))
                first-rel (load-page page al)
                first-iids (rel-iids first-rel)
                second-rel (load-page page al)]
            (t/is (identical? first-rel second-rel))
            (t/is (= first-iids (rel-iids second-rel)))
            (.close page))))

      (t/testing "a load that fails partway leaves the cell able to load the page again"
        (let [!fail? (atom true)]
          (util/with-open [^BufferAllocator al (util/->child-allocator (.getAllocator node) "segment-test")
                           seg (BufferPoolSegment/openSync al (failing-bp bp !fail?) meta-mgr slug "l00-rc-b00" nil)
                           seg-meta (.openMetadataSync seg)]
            (let [^Segment$Page page (first (pages seg-meta))
                  metadata-bytes (.getAllocatedMemory al)]
              (t/is (thrown? Exception (page-iids page al)))
              (t/is (= metadata-bytes (.getAllocatedMemory al)) "the partly-loaded buffers are released")
              (reset! !fail? false)
              (t/is (seq (page-iids page al)))
              (.close page))))))))

(t/deftest a-scan-page-s-bounds-are-its-meta-file-s-temporal-metadata
  (with-open [node (xtn/start-node {:indexer {:page-limit 16}, :compactor {:threads 0}})]
    (doseq [tx (range 3)]
      (xt/execute-tx node [(into [:put-docs {:into :docs, :valid-from (Instant/ofEpochSecond (+ 1000 tx)), :valid-to (Instant/ofEpochSecond (+ 2000 (* 10 tx)))}]
                                 (for [i (range 100)] {:xt/id i, :tx tx}))]))
    (tu/flush-block! node)

    (let [bp (.getBufferPool (db/primary-db node))
          slug (TableSlug/of #xt/table docs)]
      (util/with-open [^BufferAllocator meta-al (util/->child-allocator (.getAllocator node) "segment-metadata")
                       meta-mgr (PageMetadata/factory meta-al bp 128)
                       ^PageMetadata meta-file (.openPageMetadataSync meta-mgr (.metaFilePath slug "l00-rc-b00"))
                       ^BufferAllocator al (util/->child-allocator (.getAllocator node) "segment-test")
                       seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00" nil)
                       seg-meta (.openScanMetadataSync seg nil (PageSelection. (TemporalBounds.) false false))]
        (let [leaves (.getLeaves (.getTrie seg-meta))]
          (t/is (< 1 (count leaves)))
          (doseq [^ArrowHashTrie$Leaf leaf leaves
                  :let [tm (.temporalMetadata meta-file (.getDataPageIndex leaf))
                        ^Segment$ScanPage page (.page seg-meta leaf)]]
            (t/is (< (.getMinSystemFrom tm) (.getMaxSystemFrom tm)))
            (t/is (< (.getMinValidFrom tm) (.getMaxValidTo tm)))
            (t/is (= [(.getMinValidFrom tm) (.getMaxValidTo tm) (.getMinSystemFrom tm) (.getMaxSystemFrom tm)]
                     [(.getMinValidFrom page) (.getMaxValidTo page) (.getMinSystemFrom page) (.getMaxSystemFrom page)]))))))))

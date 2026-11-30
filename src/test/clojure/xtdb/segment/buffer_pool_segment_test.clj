(ns xtdb.segment.buffer-pool-segment-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.db-catalog :as db]
            [xtdb.node :as xtn]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import (kotlin.coroutines EmptyCoroutineContext)
           (kotlin.jvm.functions Function2)
           (kotlinx.coroutines BuildersKt)
           (org.apache.arrow.memory BufferAllocator)
           (org.apache.arrow.vector.ipc.message ArrowRecordBatch)
           (xtdb.arrow RelationReader)
           (xtdb.segment BufferPoolSegment Segment$Metadata Segment$Page)
           (xtdb.storage BufferPool)
           (xtdb.table TableSlug)))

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
    (.getPage (.page seg-meta leaf))))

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
            (let [^Segment$Page page (first (pages seg-meta))]
              (t/is (thrown? Exception (page-iids page al)))
              (t/is (zero? (.getAllocatedMemory al)) "the partly-loaded buffers are released")
              (reset! !fail? false)
              (t/is (seq (page-iids page al)))
              (.close page))))))))

(ns xtdb.segment.buffer-pool-segment-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.compactor :as c]
            [xtdb.db-catalog :as db]
            [xtdb.node :as xtn]
            [xtdb.operator.scan :as scan]
            [xtdb.test-util :as tu]
            [xtdb.trie-catalog :as cat]
            [xtdb.util :as util])
  (:import (java.util TreeSet)
           (java.util.function Predicate)
           (kotlin.coroutines EmptyCoroutineContext)
           (kotlin.jvm.functions Function2)
           (kotlinx.coroutines BuildersKt)
           (org.apache.arrow.memory BufferAllocator)
           (org.apache.arrow.vector.ipc.message ArrowRecordBatch)
           (xtdb.arrow RelationReader VectorIndirection$Mask)
           (xtdb.api.storage ObjectStore$StoredObject)
           (xtdb.metadata MetadataPredicate MetadataPredicate$None MetadataPredicate$True PageMetadata$Factory)
           (xtdb.operator.scan MergePlanner MergeTask$Merge ScanMetrics ScanPageClassifier)
           (xtdb.segment BufferPoolSegment PageClassifier PageSelection PageSelection$PageClass Segment$Metadata Segment$Page)
           (xtdb.storage BufferPool)
           (xtdb.table TableSlug)
           (xtdb.util Iid TemporalBounds TemporalDimension)))

(defn- load-page ^RelationReader [^Segment$Page page al]
  (BuildersKt/runBlocking EmptyCoroutineContext/INSTANCE
                          (reify Function2
                            (invoke [_ _scope cont] (.loadDataPage page al cont)))))

(defn- rel-iids [^RelationReader rel]
  (mapv (comp vec :xt/iid) (.getAsMaps rel)))

(defn- page-iids [page al]
  (rel-iids (load-page page al)))

(defn- pages
  ([seg-meta] (pages seg-meta nil nil))
  ([^Segment$Metadata seg-meta path-pred classifier]
   (apply concat (.pages seg-meta path-pred classifier))))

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
                         seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00")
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
                         seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00")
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
                           seg (BufferPoolSegment/openSync al (failing-bp bp !fail?) meta-mgr slug "l00-rc-b00")
                           seg-meta (.openMetadataSync seg)]
            (let [^Segment$Page page (first (pages seg-meta))]
              (t/is (thrown? Exception (page-iids page al)))
              (t/is (zero? (.getAllocatedMemory al)) "the partly-loaded buffers are released")
              (reset! !fail? false)
              (t/is (seq (page-iids page al)))
              (.close page))))))))

(defn- page-paths [pages]
  (set (for [^Segment$Page page pages] (vec (.getPath page)))))

(t/deftest under-a-path-predicate-a-segment-hands-out-only-the-pages-under-its-paths
  (with-open [node (xtn/start-node {:indexer {:page-limit 16}, :compactor {:threads 0}})]
    (xt/execute-tx node [(into [:put-docs :docs] (for [i (range 100)] {:xt/id i}))])
    (tu/flush-block! node)

    (let [db (db/primary-db node)
          bp (.getBufferPool db)
          meta-mgr (.getMetadataManager db)
          slug (TableSlug/of #xt/table docs)
          iid (util/->iid 42)
          path-pred (scan/->path-pred (doto (TreeSet. Iid/IID_COMPARATOR) (.add iid)))]

      (util/with-open [al (util/->child-allocator (.getAllocator node) "segment-test")
                       seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00")
                       seg-meta (.openMetadataSync seg)]
        (let [all-pages (pages seg-meta)
              pages-with-iid (filterv (fn [^Segment$Page page]
                                        (try
                                          (some #(= (vec iid) %) (page-iids page al))
                                          (finally (.close page))))
                                      all-pages)]
          (t/is (< 1 (count all-pages)))
          (t/is (= (page-paths pages-with-iid) (page-paths (pages seg-meta path-pred nil)))))))))

(defn- scan-classifier
  (^PageClassifier [^TemporalBounds bounds ^MetadataPredicate content-pred]
   (scan-classifier bounds content-pred (ScanMetrics. "xtdb" "public.docs")))
  (^PageClassifier [^TemporalBounds bounds ^MetadataPredicate content-pred ^ScanMetrics metrics]
   (ScanPageClassifier. (PageSelection. bounds false false) content-pred metrics)))

(t/deftest a-segment-classifies-its-pages-by-the-query
  (with-open [node (xtn/start-node {:indexer {:page-limit 16}, :compactor {:threads 0}})]
    (xt/execute-tx node [(into [:put-docs :docs] (for [i (range 100)] {:xt/id i}))])
    (tu/flush-block! node)

    (let [db (db/primary-db node)
          bp (.getBufferPool db)
          meta-mgr (.getMetadataManager db)
          slug (TableSlug/of #xt/table docs)]

      (util/with-open [al (util/->child-allocator (.getAllocator node) "segment-test")
                       seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00")
                       seg-meta (.openMetadataSync seg)]
        (let [page-count (count (pages seg-meta))
              classes (fn [classifier] (mapv #(.getClassification ^Segment$Page %) (pages seg-meta nil classifier)))]
          (t/is (= (repeat page-count PageSelection$PageClass/EMIT) (classes nil))
                "with no classifier, every page is emitted")

          (t/is (= (repeat page-count PageSelection$PageClass/EMIT) (classes (scan-classifier (TemporalBounds.) MetadataPredicate$True/INSTANCE)))
                "every page matches an unbounded query with no content predicate")

          (t/is (= (repeat page-count PageSelection$PageClass/MAY_AFFECT) (classes (scan-classifier (TemporalBounds.) MetadataPredicate$None/INSTANCE)))
                "a page whose content the predicate rules out may still affect an emitted row")

          (let [metrics (ScanMetrics. "xtdb" "public.docs")]
            (t/is (= [] (classes (scan-classifier (TemporalBounds. (TemporalDimension. 0 1) (TemporalDimension. 0 1)) MetadataPredicate$True/INSTANCE metrics)))
                  "a page outside the query's bounds is left out")
            (t/is (= page-count (.getPagesPruned metrics))
                  "and counted as pruned")))))))

(defn- recording-classifier
  ^PageClassifier [!pages]
  (reify PageClassifier
    (classify [_ meta pages _file-recency]
      (reset! !pages pages)
      (into-array PageSelection$PageClass (repeat (.getPageCount meta) PageSelection$PageClass/EMIT)))))

(t/deftest the-classifier-is-given-only-the-pages-under-the-path-predicate
  (with-open [node (xtn/start-node {:indexer {:page-limit 16}, :compactor {:threads 0}})]
    (xt/execute-tx node [(into [:put-docs :docs] (for [i (range 100)] {:xt/id i}))])
    (tu/flush-block! node)

    (let [db (db/primary-db node)
          bp (.getBufferPool db)
          meta-mgr (.getMetadataManager db)
          slug (TableSlug/of #xt/table docs)
          path-pred (scan/->path-pred (doto (TreeSet. Iid/IID_COMPARATOR) (.add (util/->iid 42))))
          !pages (atom nil)
          classifier (recording-classifier !pages)]

      (util/with-open [al (util/->child-allocator (.getAllocator node) "segment-test")
                       seg (BufferPoolSegment/openSync al bp meta-mgr slug "l00-rc-b00")
                       seg-meta (.openMetadataSync seg)]
        (let [page-count (count (pages seg-meta nil classifier))]
          (t/is (= page-count (.getCardinality ^VectorIndirection$Mask @!pages))
                "with no path predicate, it is given every page")

          (let [pages-under-path (count (pages seg-meta path-pred classifier))]
            (t/is (< 0 pages-under-path page-count))
            (t/is (= pages-under-path (.getCardinality ^VectorIndirection$Mask @!pages)))))

        (reset! !pages nil)
        (t/is (= [] (pages seg-meta (reify Predicate (test [_ _] false)) classifier)))
        (t/is (nil? @!pages) "a segment with no pages under the path predicate doesn't call it")))))

(defn- recording-bp ^BufferPool [^BufferPool bp !keys]
  (reify BufferPool
    (getFooter [_ k cont] (.getFooter bp k cont))
    (getRecordBatch [_ k idx cont]
      (swap! !keys conj (str (.getFileName k)))
      (.getRecordBatch bp k idx cont))))

(t/deftest a-scan-plan-opens-a-part-file-s-metadata-only-once-it-reaches-the-part
  (binding [c/*page-size* 8
            cat/*file-size-target* 16
            c/*ignore-signal-block?* true]
    (let [node-dir (util/->path "target/buffer-pool-segment-test/lazy-plan")]
      (util/delete-dir node-dir)
      (util/with-open [node (tu/->local-node {:node-dir node-dir, :rows-per-block 10})]
        (dotimes [i 4]
          (xt/submit-tx node [(into [:put-docs :docs] (for [id (range (* i 10) (* (inc i) 10))] {:xt/id id}))])
          (tu/flush-block! node)
          (c/compact-all! node #xt/duration "PT2S"))

        (let [db (db/primary-db node)
              bp (.getBufferPool db)
              slug (TableSlug/of #xt/table docs)
              part-keys (->> (.listAllObjects bp (.metaFileDir slug))
                             (map #(str (.getFileName (.getKey ^ObjectStore$StoredObject %))))
                             (keep #(second (re-matches #"(l02-rc-p\d-.+)\.arrow" %)))
                             sort)
              !fetched (atom [])]

          (t/is (= 4 (count part-keys)) "the four L1 files compact into one L2 file per part")

          (util/with-open [al (util/->child-allocator (.getAllocator node) "segment-test")
                           mm (PageMetadata$Factory. al (recording-bp bp !fetched) 128)
                           segs (vec (for [trie-key part-keys]
                                       (BufferPoolSegment/openSync al bp mm slug trie-key)))]
            (let [plan (MergePlanner/plan segs nil (scan-classifier (TemporalBounds.) MetadataPredicate$True/INSTANCE))]
              (t/is (= [] @!fetched) "nothing is fetched before the plan is pulled")

              (t/is (= 0 (first (.getPath ^MergeTask$Merge (.next plan)))) "the first merge is in the first part")
              (t/is (= [(str (first part-keys) ".arrow")] @!fetched)
                    "the first merge needs only the first part's metadata")

              (while (.hasNext plan) (.next plan))
              (t/is (= (map #(str % ".arrow") part-keys) @!fetched)
                    "the rest are fetched as the plan reaches their parts"))))))))

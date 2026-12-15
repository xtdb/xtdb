(ns xtdb.operator.scan-test
  (:require [clojure.test :as t :refer [deftest]]
            [xtdb.api :as xt]
            [xtdb.basis :as basis]
            [xtdb.compactor :as c]
            xtdb.error
            [xtdb.expression :as expr]
            [xtdb.logical-plan :as lp]
            [xtdb.node :as xtn]
            [xtdb.operator.scan :as scan]
            [xtdb.test-util :as tu]
            [xtdb.time :as time]
            [xtdb.trie-catalog :as cat]
            [xtdb.types :as types]
            [xtdb.util :as util]
            [xtdb.vector.writer :as vw])
  (:import (java.net URI)
           (java.time Duration InstantSource)
           java.util.Arrays
           java.util.Date
           java.util.SortedSet
           java.util.UUID
           xtdb.arrow.RelationReader
           (xtdb.compactor RecencyPartition)))

(t/use-fixtures :each tu/with-mock-clock tu/with-allocator tu/with-node)

(t/deftest test-simple-scan
  (xt/submit-tx tu/*node* [[:put-docs :xt_docs {:xt/id :foo, :col1 "foo1"}]
                           [:put-docs :xt_docs {:xt/id :bar, :col1 "bar1", :col2 "bar2"}]
                           [:put-docs :xt_docs {:xt/id :foo, :col2 "baz2"}]])

  (t/is (= #{{:xt/id :bar, :col1 "bar1", :col2 "bar2"}
             {:xt/id :foo, :col2 "baz2"}}
           (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id col1 col2]}]
                             {:node tu/*node*})))))

(t/deftest test-simple-scan-with-namespaced-attributes
  (xt/submit-tx tu/*node* [[:put-docs :xt_docs {:xt/id :foo, :the-ns/col1 "foo1"}]
                           [:put-docs :xt_docs {:xt/id :bar, :the-ns/col1 "bar1", :col2 "bar2"}]
                           [:put-docs :xt_docs {:xt/id :foo, :the-ns/col2 "baz2"}]])

  (t/is (= #{{:xt/id :bar, :the-ns/col1 "bar1", :col2 "bar2"}
             {:xt/id :foo}}
           (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id the_ns$col1 col2]}]
                             {:node tu/*node*})))))

(t/deftest test-duplicates-in-scan-1
  (xt/submit-tx tu/*node* [[:put-docs :xt_docs {:xt/id :foo}]])

  (t/is (= [{:xt/id :foo}]
           (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id _id]}]
                        {:node tu/*node*}))))

(t/deftest test-block-boundary
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:rows-per-block 20}}))]
    (doseq [batch (->> (range 110)
                       (partition-all 10))]
      (xt/execute-tx node
                     (for [i batch]
                       [:put-docs :xt_docs {:xt/id i}]))
      (c/compact-all! node #xt/duration "PT1S"))

    (t/is (= (set (for [i (range 110)] {:xt/id i}))
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id]}]
                               {:node node}))))))

(t/deftest test-block-boundary-different-struct-types
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:rows-per-block 20}}))]
    (xt/submit-tx node (for [i (range 20)]
                         [:put-docs :xt_docs {:xt/id i :foo {:bar 42}}]))

    (xt/submit-tx node (for [i (range 20 40)]
                         [:put-docs :xt_docs {:xt/id i :foo {:bar "forty-two"}}]))

    (t/is (= {{:bar 42} 20, {:bar "forty-two"} 20}
             (frequencies (tu/query-ra
                           '[:project {:projections [{bar (. foo :bar)}]}
                             [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [foo]}]]
                           {:node node}))))

    (c/compact-all! node #xt/duration "PT1S")

    (t/is (= {{:bar 42} 20, {:bar "forty-two"} 20}
             (frequencies (tu/query-ra
                           '[:project {:projections [{bar (. foo :bar)}]}
                             [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [foo]}]]
                           {:node node}))))))

(t/deftest test-row-copying-different-struct-types-between-block-boundaries-3338
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:rows-per-block 20}
                                                               :compactor {:threads 0}}))]
    (xt/submit-tx node (for [i (range 20)]
                         [:put-docs :xt_docs {:xt/id i :foo {:bar 42}}]))

    (xt/submit-tx node (for [i (range 20 40)]
                         [:put-docs :xt_docs {:xt/id i :foo {:bar "forty-two"}}]))

    (t/is (= #{{:foo {:bar 42}} {:foo {:bar "forty-two"}}}
             (set (tu/->clj (tu/query-ra
                             ;; the cross-join copies data from the underlying MultiVectorReader
                             '[:apply {:mode :cross-join, :columns {}}
                               [:table {:rows [{}]}]
                               [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [foo]}]]
                             {:node node})))))))

(t/deftest test-smaller-page-limit
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16}}))]
    (xt/submit-tx node (for [i (range 20)] [:put-docs :xt_docs {:xt/id i}]))

    (tu/flush-block! node)

    (t/is (= (into #{} (map #(hash-map :xt/id %)) (range 20))
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id]}]
                               {:node node}))))))

(defn- reversed-uuid [n] (UUID. (Long/reverse n) 0))

(defn- batches-holding [node ids]
  (->> (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :columns [_id]}]
                    {:node node, :preserve-pages? true})
       (map #(into #{} (comp (map :xt/id) (filter ids)) %))
       (remove empty?)))

(t/deftest a-page-spanning-several-merge-tasks-arrives-in-one-batch
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16}, :compactor {:threads 0}}))]
    (let [shallow-ids (set (map reversed-uuid [1 2 3]))]
      (xt/execute-tx node (for [id shallow-ids] [:put-docs :docs {:xt/id id}]))
      (tu/flush-block! node)

      (xt/execute-tx node (for [n (range 4 44)] [:put-docs :docs {:xt/id (reversed-uuid n)}]))
      (tu/flush-block! node)

      (t/is (= [shallow-ids] (batches-holding node shallow-ids))
            "the shallow file's one page sits under every task path the deeper file splits into"))))

(t/deftest a-live-page-spanning-several-merge-tasks-arrives-in-one-batch
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16}, :compactor {:threads 0}}))]
    (let [live-ids (set (map reversed-uuid [1 2 3]))]
      (xt/execute-tx node (for [n (range 4 44)] [:put-docs :docs {:xt/id (reversed-uuid n)}]))
      (tu/flush-block! node)

      (xt/execute-tx node (for [id live-ids] [:put-docs :docs {:xt/id id}]))

      (t/is (= [live-ids] (batches-holding node live-ids))
            "the live index's one page sits under every task path the flushed file splits into"))))

;; n mod 4 picks the root branch of reversed-uuid's iid, so under a page limit of 16 each set is one page, in ascending path order
(def ^:private shrinking-page-ids
  (for [n-range [(range 0 48 4) (range 1 17 4) (range 3 11 4)]]
    (set (map reversed-uuid n-range))))

(t/deftest later-pages-accepting-fewer-rows-arrive-without-earlier-pages-rows
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16}, :compactor {:threads 0}}))]
    (let [all-ids (reduce into #{} shrinking-page-ids)]
      (xt/execute-tx node (for [id all-ids] [:put-docs :docs {:xt/id id}]))
      (tu/flush-block! node)

      (t/is (= shrinking-page-ids (batches-holding node all-ids))))))

(defn- predicate-filtered-pages [flush?]
  ;; the live index splits a leaf only as it compacts the leaf's log, so these 20 rows reach the page split a flushed file has
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16, :log-limit 4}, :compactor {:threads 0}}))]
    (let [page-ns [(range 0 48 4) (range 1 17 4) (range 3 19 4)]
          kept? (fn [n] (case (mod n 4) 0 (< n 24), 1 true, 3 false))
          valid-time (fn [n] (.plus (time/->instant #inst "2020") (Duration/ofDays n)))
          put (fn [n]
                [:put-docs {:into :docs, :valid-from (valid-time n), :valid-to (valid-time (+ n 100))}
                 {:xt/id (reversed-uuid n), :n n, :k (if (kept? n) "keep" "drop")}])
          system-froms (into {}
                             (for [tx-ns ((juxt filter remove) #(even? (quot % 4)) (apply concat page-ns))
                                   :let [system-time (.getSystemTime (xt/execute-tx node (map put tx-ns)))]
                                   n tx-ns]
                               [n system-time]))]
      (when flush? (tu/flush-block! node))

      {:expected (vec (for [ns page-ns
                            :let [rows (set (for [n ns :when (kept? n)]
                                              {:n n, :k "keep"
                                               :xt/valid-from (time/->zdt (valid-time n))
                                               :xt/valid-to (time/->zdt (valid-time (+ n 100)))
                                               :xt/system-from (time/->zdt (system-froms n))}))]
                            :when (seq rows)]
                        rows))
       :actual (->> (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs
                                          :for-valid-time :all-time, :for-system-time :all-time
                                          :columns [n {k (== k "keep")} _valid_from _valid_to _system_from _system_to]}]
                                 {:node node, :preserve-pages? true})
                    (mapv set))})))

(t/deftest predicate-filtered-pages-keep-their-matching-rows-with-their-temporal-coordinates
  (let [{:keys [expected actual]} (predicate-filtered-pages true)]
    (t/is (= expected actual) "flushed: one page partly matching, one wholly, one not at all"))

  (let [{:keys [expected actual]} (predicate-filtered-pages false)]
    (t/is (= expected actual) "live: one page partly matching, one wholly, one not at all")))

(t/deftest test-metadata
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:rows-per-block 20}}))]
    (doseq [batch (->> (for [i (range 100)]
                         [:put-docs :xt_docs {:xt/id i}])
                       (partition-all 20))]
      (xt/execute-tx node batch))

    (tu/flush-block! node)
    (c/compact-all! node #xt/duration "PT1S")

    (t/is (= (set (concat (for [i (range 20)] {:xt/id i}) (for [i (range 80 100)] {:xt/id i})))
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [{_id (or (< _id 20)
                                                                         (>= _id 80))}]}]
                               {:node node})))
          "testing only getting some trie matches"))

  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:rows-per-block 20}}))]
    (xt/execute-tx node (for [i (range 20)] [:put-docs :xt_docs {:xt/id i}]))
    (xt/execute-tx node (for [i (range 20)] [:delete-docs :xt_docs i]))

    (tu/flush-block! node)
    (c/compact-all! node #xt/duration "PT1S")

    (t/is (= []
             (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [{_id (< _id 20)}]}]
                          {:node node}))
          "testing newer blocks relevant even if not matching")

    (t/is (= []
             (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [toto]}]
                          {:node node}))
          "testing nothing matches"))

  (t/testing "testing boolean metadata"
    (xt/submit-tx tu/*node* [[:put-docs :xt_docs {:xt/id 1 :boolean-or-int true}]
                             [:put-docs :xt_docs {:xt/id 2 :boolean-or-int 2}]])
    (tu/flush-block! tu/*node*)

    (t/is (= [{:boolean-or-int true}]
             (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [{boolean_or_int (== boolean_or_int true)}]}]
                          {:node tu/*node*})))))

(t/deftest test-past-point-point-queries
  (xt/execute-tx tu/*node* [[:put-docs {:into :xt_docs, :valid-from #inst "2015"}
                             {:xt/id :doc1 :v 1}]
                            [:put-docs {:into :xt_docs, :valid-from #inst "2015"}
                             {:xt/id :doc2 :v 1}]
                            [:put-docs {:into :xt_docs, :valid-from #inst "2018"}
                             {:xt/id :doc3 :v 1}]])

  (xt/execute-tx tu/*node* [[:put-docs {:into :xt_docs, :valid-from #inst "2020"}
                             {:xt/id :doc1 :v 2}]
                            [:put-docs {:into :xt_docs, :valid-from #inst "2100"}
                             {:xt/id :doc2 :v 2}]
                            [:delete-docs :xt_docs :doc3]])

  ;; valid-time
  (t/is (= {{:v 1, :xt/id :doc1} 1 {:v 1, :xt/id :doc2} 1}
           (frequencies (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2017"], :for-system-time nil, :columns [_id v]}]
                                     {:node tu/*node*}))))

  (t/is (= {{:v 1, :xt/id :doc2} 1 {:v 2, :xt/id :doc1} 1}
           (frequencies (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at :now], :for-system-time nil, :columns [_id v]}]
                                     {:node tu/*node*}))))

  ;; system-time
  (t/is (= {{:v 1, :xt/id :doc1} 1 {:v 1, :xt/id :doc2} 1 {:v 1, :xt/id :doc3} 1}
           (frequencies (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :for-system-time [:at #inst "2020-01-01"], :columns [_id v]}]
                                     {:node tu/*node*}))))

  (t/is (= {{:v 1, :xt/id :doc1} 1 {:v 1, :xt/id :doc2} 1}
           (frequencies (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2017"], :for-system-time [:at #inst "2020-01-01"], :columns [_id v]}]
                                     {:node tu/*node*}))))

  (t/is (= {{:v 2, :xt/id :doc1} 1 {:v 1, :xt/id :doc2} 1}
           (frequencies (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at :now], :for-system-time [:at #inst "2020-01-02"], :columns [_id v]}]
                                     {:node tu/*node*}))))

  (t/is (= {{:v 2, :xt/id :doc1} 1 {:v 2, :xt/id :doc2} 1}
           (frequencies (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs
                                              :for-valid-time [:at #inst "2100"]
                                              :for-system-time [:at #inst "2020-01-02"], :columns [_id v]}]
                                     {:node tu/*node*})))))

(t/deftest test-past-point-point-queries-with-valid-time
  (let [tx1 (xt/execute-tx tu/*node* [[:put-docs {:into :xt_docs, :valid-from #inst "2015"}
                                       {:xt/id :doc1 :v 1}]
                                      [:put-docs {:into :xt_docs, :valid-from #inst "2015"}
                                       {:xt/id :doc2 :v 1}]
                                      [:put-docs {:into :xt_docs, :valid-from #inst "2018"}
                                       {:xt/id :doc3 :v 1}]])

        tx2 (xt/execute-tx tu/*node* [[:put-docs {:into :xt_docs, :valid-from #inst "2020"}
                                       {:xt/id :doc1 :v 2}]
                                      [:put-docs {:into :xt_docs, :valid-from #inst "2100"}
                                       {:xt/id :doc2 :v 2}]
                                      [:delete-docs :xt_docs :doc3]])]

    ;; valid-time
    (t/is (= #{{:v 1, :xt/id :doc1,
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]",
                :xt/valid-to #xt/zoned-date-time "2020-01-01T00:00Z[UTC]"}
               {:v 1, :xt/id :doc2,
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]",
                :xt/valid-to #xt/zoned-date-time "2100-01-01T00:00Z[UTC]"}}
             (set (tu/query-ra '[:scan
                                 {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2017"], :columns [_id v _valid_from _valid_to]}]
                               {:node tu/*node*}))))

    (t/is (= #{{:v 2, :xt/id :doc1
                :xt/valid-from #xt/zoned-date-time "2020-01-01T00:00Z[UTC]",}

               {:v 1, :xt/id :doc2,
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]",
                :xt/valid-to #xt/zoned-date-time "2100-01-01T00:00Z[UTC]"}}
             (set (tu/query-ra '[:scan
                                 {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2023"], :columns [_id v _valid_from _valid_to]}]
                               {:node tu/*node*}))))
    ;; system-time
    (t/is (= #{{:v 1, :xt/id :doc1,
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]"}
               {:v 1, :xt/id :doc2,
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]"}
               {:v 1, :xt/id :doc3,
                :xt/valid-from #xt/zoned-date-time "2018-01-01T00:00Z[UTC]"}}
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2023"], :for-system-time [:at #inst "2020"], :columns [_id v _valid_from _valid_to]}]
                               {:node tu/*node*}))))

    (t/is (= #{{:v 1, :xt/id :doc1,
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]"}
               {:v 1, :xt/id :doc2,
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]"}}
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2017"], :for-system-time [:at #inst "2020"], :columns [_id v _valid_from _valid_to]}]
                               {:node tu/*node*}))))

    (t/is (= #{{:v 2, :xt/id :doc1,
                :xt/valid-from #xt/zoned-date-time "2020-01-01T00:00Z[UTC]"}
               {:v 1, :xt/id :doc2
                :xt/valid-from #xt/zoned-date-time "2015-01-01T00:00Z[UTC]",
                :xt/valid-to #xt/zoned-date-time "2100-01-01T00:00Z[UTC]",}}
             (set (tu/query-ra '[:scan
                                 {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2023"], :for-system-time [:at #inst "2020-01-02"], :columns [_id v _valid_from _valid_to]}]
                               {:node tu/*node*}))))

    #_
    (t/is (= #{{:v 2, :xt/id :doc1,
                :xt/valid-from #xt/zoned-date-time "2020-01-01T00:00Z[UTC]"}
               {:v 2, :xt/id :doc2,
                :xt/valid-from #xt/zoned-date-time "2100-01-01T00:00Z[UTC]"}}
             (set (tu/query-ra '[:scan
                                 {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time [:at #inst "2100"], :for-system-time [:at #inst "2020-01-02"], :columns [_id v _valid_from _valid_to]}]
                               {:node tu/*node*}))))))

(t/deftest test-scanning-temporal-cols
  (xt/submit-tx tu/*node* [[:put-docs {:into :xt_docs, :valid-from #inst "2021", :valid-to #inst "3000"}
                            {:xt/id :doc}]])

  (let [res (first (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id
                                   _valid_from _valid_to
                                   _system_from _system_to]}]
                                {:node tu/*node*}))]
    (t/is (= #{:xt/id :xt/valid-from :xt/valid-to :xt/system-from}
             (-> res keys set)))

    (t/is (= {:xt/id :doc, :xt/valid-from (time/->zdt #inst "2021"), :xt/valid-to (time/->zdt #inst "3000")}
             (dissoc res :xt/system-from :xt/system-to))))

  (t/is (= {:xt/id :doc, :app-time-start (time/->zdt #inst "2021"), :app-time-end (time/->zdt #inst "3000")}
           (-> (first (tu/query-ra '[:project {:projections [_id
                                                             {app_time_start _valid_from}
                                                             {app_time_end _valid_to}]}
                                     [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id _valid_from _valid_to]}]]
                                   {:node tu/*node*}))
               (dissoc :xt/system-from :xt/system-to)))))

(t/deftest test-only-scanning-temporal-cols-45
  (let [tx (xt/execute-tx tu/*node* [[:put-docs :xt_docs {:xt/id :doc}]])
        tt (.getSystemTime tx)]

    (t/is (= #{{:xt/valid-from (time/->zdt tt)
                :xt/system-from (time/->zdt tt)}}
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_valid_from _valid_to
                                  _system_from _system_to]}]
                               {:node tu/*node*}))))))

(t/deftest test-aligns-temporal-columns-correctly-363
  (xt/submit-tx tu/*node* [[:put-docs :foo {:xt/id :my-doc, :last_updated "tx1"}]] {:system-time #inst "3000"})

  (xt/submit-tx tu/*node* [[:put-docs :foo {:xt/id :my-doc, :last_updated "tx2"}]] {:system-time #inst "3001"})

  (tu/flush-block! tu/*node*)

  (t/is (= #{{:last-updated "tx2",
              :xt/valid-from #xt/zoned-date-time "3001-01-01T00:00Z[UTC]",
              :xt/system-from #xt/zoned-date-time "3001-01-01T00:00Z[UTC]"}
             {:last-updated "tx1",
              :xt/valid-from #xt/zoned-date-time "3000-01-01T00:00Z[UTC]",
              :xt/valid-to #xt/zoned-date-time "3001-01-01T00:00Z[UTC]",
              :xt/system-from #xt/zoned-date-time "3000-01-01T00:00Z[UTC]"}
             {:last-updated "tx1",
              :xt/valid-from #xt/zoned-date-time "3001-01-01T00:00Z[UTC]",
              :xt/system-from #xt/zoned-date-time "3000-01-01T00:00Z[UTC]",
              :xt/system-to #xt/zoned-date-time "3001-01-01T00:00Z[UTC]"}}
           (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table foo,
                                      :for-system-time [:between #xt/zoned-date-time "2999-01-01T00:00Z" #xt/zoned-date-time "3002-01-01T00:00Z"]
                                      :for-valid-time :all-time, :columns [_system_from _system_to
                                _valid_from _valid_to
                                last_updated]}]
                             {:node tu/*node*})))))

(t/deftest test-for-valid-time-in-params
  (let [tt1 (time/->zdt #inst "2020-01-01")
        tt2 (time/->zdt #inst "2020-01-02")]
    (xt/submit-tx tu/*node* [[:put-docs {:into :foo, :valid-from tt1}
                              {:xt/id 1, :version "version 1" :last_updated "tx1"}]])

    (xt/submit-tx tu/*node* [[:put-docs {:into :foo, :valid-from tt2}
                              {:xt/id 2, :version "version 2" :last_updated "tx2"}]])
    (t/is (= #{{:xt/id 1, :version "version 1"} {:xt/id 2, :version "version 2"}}
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table foo,
                                        :for-valid-time [:between ?_start ?_end], :columns [_id version]}]
                               {:node tu/*node*
                                :args {:_start (time/->instant tt1), :_end nil}}))))
    (t/is (= #{{:xt/id 1, :version "version 1"} {:xt/id 2, :version "version 2"}}
             (set
              (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table foo,
                                    :for-valid-time :all-time, :columns [_id version]}]
                           {:node tu/*node*}))))))

(t/deftest test-scan-col-types
  (letfn [(->col-type [col]
            (:types
             (tu/query-ra `[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [~col]}]
                          {:node tu/*node*, :with-types? true})))]

    (xt/execute-tx tu/*node* [[:put-docs :xt_docs {:xt/id :doc}]])

    (tu/flush-block! tu/*node*)

    (t/is (= '{_id #xt/type :keyword}
             (->col-type '_id)))

    (xt/submit-tx tu/*node* [[:put-docs :xt_docs {:xt/id "foo"}]])

    (t/is (= '{_id #xt/type #{:keyword :utf8}}
             (->col-type '_id)))))

(t/deftest test-content-pred
  (xt/submit-tx tu/*node* [[:put-docs :xt_docs {:xt/id :ivan, :first-name "Ivan", :last-name "Ivanov"}]
                           [:put-docs :xt_docs {:xt/id :petr, :first-name "Petr", :last-name "Petrov"}]])
  (t/is (= [{:first-name "Ivan", :xt/id :ivan}]
           (tu/query-ra '[:scan
                          {:db-name "xtdb", :table #xt/table xt_docs, :for-valid-time nil, :for-system-time nil, :columns [{first_name (== first_name "Ivan")} _id]}]
                        {:node tu/*node*}))))

(t/deftest column-predicates-all-hold-on-every-row-a-scan-emits
  (let [docs (for [i (range 200)]
               (cond-> {:xt/id i, :s (str (if (even? i) "x" "y") i)}
                 (pos? (mod i 11)) (assoc :a (mod i 7))
                 (pos? (mod i 5)) (assoc :b (mod i 13))))
        scan-ids (fn [col-preds]
                   (->> (tu/query-ra [:scan {:db-name "xtdb", :table #xt/table docs, :columns (into '[_id] col-preds)}]
                                     {:node tu/*node*})
                        (into #{} (map :xt/id))))]
    (xt/execute-tx tu/*node* (for [doc docs] [:put-docs :docs doc]))

    (t/is (= (->> docs
                  (filter (fn [{:keys [a b s]}]
                            (and a (> a 2) b (< (* b 2) 16) (.startsWith ^String s "x"))))
                  (into #{} (map :xt/id)))
             (scan-ids '[{a (> a 2)} {b (< (* b 2) 16)} {s (like s "x%")}])))

    (t/is (= #{} (scan-ids '[{a (> a 100)} {b (< (* b 2) 16)} {s (like s "x%")}])))))

(t/deftest test-absent-columns
  (xt/submit-tx tu/*node* [[:put-docs :xt_docs {:xt/id :foo, :col1 "foo1"}]
                           [:put-docs :xt_docs {:xt/id :bar, :col1 "bar1", :col2 "bar2"}]])


  ;; column not existent in all docs
  (t/is (= [{:col2 "bar2", :xt/id :bar}]
           (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id {col2 (== col2 "bar2")}]}]
                        {:node tu/*node*})))

  #_
  ;; column not existent at all
  (t/is (= []
           (tu/query-ra
            '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id {col-x (== col-x "toto")}]}]
            {:node tu/*node*}))))

(t/deftest test-iid-fast-path
  (let [before-uuid #uuid "00000000-0000-0000-0000-000000000000"
        search-uuid #uuid "80000000-0000-0000-0000-000000000000"
        after-uuid #uuid "f0000000-0000-0000-0000-000000000000"]
    (xt/submit-tx tu/*node* [[:put-docs :xt-docs {:xt/id before-uuid :version 1}]
                             [:put-docs :xt-docs {:xt/id search-uuid :version 1}]
                             [:put-docs :xt-docs {:xt/id after-uuid :version 1}]])
    (xt/submit-tx tu/*node* [[:put-docs :xt-docs {:xt/id search-uuid :version 2}]])

    (t/is (nil? (scan/selects->iid-set {} vw/empty-args)))

    (let [^SortedSet iid-set (scan/selects->iid-set {"_id" (list '== '_id search-uuid)} vw/empty-args)]
      (t/is (= 1 (.size iid-set)))
      (t/is (Arrays/equals (util/uuid->bytes search-uuid) ^bytes (.first iid-set))))

    (t/is (nil? (scan/selects->iid-set {"_id" (list '< '_id search-uuid)} vw/empty-args)))

    (with-open [^RelationReader args-rel (tu/open-args {:search-uuid #uuid "80000000-0000-0000-0000-000000000000"})]
      (let [^SortedSet iid-set (scan/selects->iid-set '{"_id" (== _id ?search_uuid)} args-rel)]
        (t/is (= 1 (.size iid-set)))
        (t/is (Arrays/equals (util/uuid->bytes search-uuid) ^bytes (.first iid-set)))))

    (with-open [^RelationReader args-rel (tu/open-args {:search-uuid [#uuid "00000000-0000-0000-0000-000000000000"
                                                                      #uuid "80000000-0000-0000-0000-000000000000"]})]
      (t/is (nil? (scan/selects->iid-set '{"_id" (== _id ?search_uuid)} args-rel))))

    (let [old-selects->iid-set scan/selects->iid-set]
      (with-redefs [scan/selects->iid-set
                    (fn [& args]
                      (let [iid-set (apply old-selects->iid-set args)]
                        (assert iid-set "iid-set can't be nil")
                        iid-set))]

        (t/is (= [{:version 2, :xt/id search-uuid}]
                 (tu/query-ra [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns ['version {'_id (list '== '_id search-uuid)}]}]
                              {:node tu/*node*})))

        (t/is (= [{:version 2, :xt/id search-uuid}]
                 (tu/query-ra [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns ['version {'_id (list '==  search-uuid '_id)}]}]
                              {:node tu/*node*})))

        (t/is (= [{:version 2, :xt/id search-uuid}]
                 (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [version {_id (== _id ?search_uuid)}]}]
                              {:node tu/*node*, :args {:search-uuid #uuid "80000000-0000-0000-0000-000000000000"}})))

        (t/is (= [{:version 2, :xt/id search-uuid}
                  {:version 1, :xt/id search-uuid}]
                 (tu/query-ra [:scan {:db-name "xtdb", :table #xt/table xt_docs
                                      :for-valid-time :all-time, :columns ['version {'_id (list '== '_id search-uuid)}]}]
                              {:node tu/*node*})))))))

(t/deftest test-iid-fast-path-uri-6601
  (let [iid (util/->iid #xt/uri "https://example.org/alice")]
    (t/is (= [(seq iid)]
             (map seq (scan/selects->iid-set {"_id" (list '== '_id (URI. "HTTPS://Example.org/x/../alice"))} vw/empty-args)))
          "a URI in a non-normal spelling narrows to the normal form's IID")

    (with-open [^RelationReader args-rel (tu/open-args {:id #xt/uri "HTTPS://Example.org/alice"})]
      (t/is (= [(seq iid)]
               (map seq (scan/selects->iid-set '{"_id" (== _id ?id)} args-rel)))
            "a URI param narrows to its IID"))))

(t/deftest test-iid-fast-path-or-chain
  (let [uuid1 #uuid "00000000-0000-0000-0000-000000000001"
        uuid2 #uuid "00000000-0000-0000-0000-000000000002"
        uuid3 #uuid "00000000-0000-0000-0000-000000000003"
        uuid4 #uuid "00000000-0000-0000-0000-000000000004"]
    (xt/submit-tx tu/*node* [[:put-docs :xt-docs {:xt/id uuid1 :v 1}]
                             [:put-docs :xt-docs {:xt/id uuid2 :v 2}]
                             [:put-docs :xt-docs {:xt/id uuid3 :v 3}]
                             [:put-docs :xt-docs {:xt/id uuid4 :v 4}]])

    (t/testing "selects->iid-set with OR chain"
      (let [iid-set (scan/selects->iid-set {"_id" (list 'or
                                                        (list '== '_id uuid1)
                                                        (list '== '_id uuid2))}
                                           vw/empty-args)]
        (t/is (= 2 (.size iid-set)) "Should have 2 IIDs for OR with 2 values")))

    (t/testing "selects->iid-set with nested OR"
      (let [iid-set (scan/selects->iid-set {"_id" (list 'or
                                                        (list 'or
                                                              (list '== '_id uuid1)
                                                              (list '== '_id uuid2))
                                                        (list '== '_id uuid3))}
                                           vw/empty-args)]
        (t/is (= 3 (.size iid-set)) "Should flatten nested ORs")))

    (t/testing "selects->iid-set returns nil for non-equality OR"
      (t/is (nil? (scan/selects->iid-set {"_id" (list 'or
                                                      (list '== '_id uuid1)
                                                      (list '< '_id uuid2))}
                                         vw/empty-args))))

    (t/testing "selects->iid-set returns nil for OR on different columns"
      (t/is (nil? (scan/selects->iid-set {"_id" (list 'or
                                                      (list '== '_id uuid1)
                                                      (list '== 'other uuid2))}
                                         vw/empty-args))))

    (t/testing "query with OR on _id uses MultiIidSelector"
      (let [old-selects->iid-set scan/selects->iid-set]
        (with-redefs [scan/selects->iid-set
                      (fn [& args]
                        (let [^SortedSet iid-set (apply old-selects->iid-set args)]
                          (when iid-set
                            (assert (> (.size iid-set) 1) "Should use MultiIidSelector"))
                          iid-set))]
          (t/is (= #{{:v 1, :xt/id uuid1} {:v 2, :xt/id uuid2}}
                   (set (tu/query-ra [:scan {:db-name "xtdb", :table #xt/table xt_docs
                                             :columns ['v {'_id (list 'or
                                                                      (list '== '_id uuid1)
                                                                      (list '== '_id uuid2))}]}]
                                     {:node tu/*node*})))))))))

(t/deftest test-id-equality-against-an-unresolvable-eid-still-finds-the-row-5987
  (xt/execute-tx tu/*node* ["INSERT INTO docs RECORDS {_id: 7, name: 'seven'}, {_id: 'abc', name: 'abc'}"])

  (t/testing "no IID to narrow to"
    (t/is (nil? (scan/selects->iid-set '{"_id" (== _id (cast 7 #xt/type :i64))} vw/empty-args))
          "an expression we don't evaluate here")

    (t/is (nil? (scan/selects->iid-set {"_id" (list '== '_id 7.0)} vw/empty-args))
          "no ID can be a double, but = can still match the integer 7")

    (t/is (nil? (scan/selects->iid-set {"_id" (list '== '_id 7N)} vw/empty-args))
          "Iid/getAsIid rejects a BigInt, so we must decline rather than throw")

    (t/is (nil? (scan/selects->iid-set '{"_id" (or (== _id 7) (== _id (cast 8 #xt/type :i64)))} vw/empty-args))
          "one unresolvable branch poisons the whole OR chain"))

  (t/testing "the row comes back anyway"
    (doseq [q ["SELECT * FROM docs WHERE _id = 7"
               "SELECT * FROM docs WHERE _id = 7::bigint"
               "SELECT * FROM docs WHERE _id = CAST(7 AS BIGINT)"
               "SELECT * FROM docs WHERE 7::bigint = _id"
               "SELECT * FROM docs WHERE _id = 7.0"
               "SELECT * FROM docs WHERE _id = COALESCE(7::bigint, 0)"]]
      (t/is (= [{:xt/id 7, :name "seven"}] (xt/q tu/*node* q)) q))

    (t/is (= [{:xt/id 7, :name "seven"}] (xt/q tu/*node* ["SELECT * FROM docs WHERE _id = ?::bigint" 7])))

    (t/is (= [{:xt/id "abc", :name "abc"}] (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 'abc'::text")))))

(t/deftest test-iid-fast-path-block-boundary
  (let [before-uuid #uuid "00000000-0000-0000-0000-000000000000"
        search-uuid #uuid "80000000-0000-0000-0000-000000000000"
        after-uuid #uuid "f0000000-0000-0000-0000-000000000000"
        uuids [before-uuid search-uuid after-uuid]
        !search-uuid-versions (atom [])]
    (with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:rows-per-block 20 :page-limit 16}}))]
      (->> (for [i (range 110)]
             (let [uuid (rand-nth uuids)]
               (when (= uuid search-uuid)
                 (swap! !search-uuid-versions conj i))
               [[:put-docs :xt_docs {:xt/id uuid :version i}]]))
           (mapv #(xt/submit-tx node %)))

      (t/is (= [{:version (last @!search-uuid-versions), :xt/id search-uuid}]
               (tu/query-ra [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns ['version {'_id (list '== '_id search-uuid)}]}]
                            {:node node})))

      (t/is (=  (into #{} @!search-uuid-versions)
                (->> (tu/query-ra [:scan {:db-name "xtdb", :table #xt/table xt_docs
                                          :for-valid-time :all-time, :columns ['version {'_id (list '== '_id search-uuid)}]}]
                                  {:node node})
                     (map :version)
                     set))))))

(defn- uuid-seq [n]
  (letfn [(new-uuid [n]
            (java.util.UUID. (Long/reverse n) 0))]
    (map new-uuid (range n))))

(deftest test-iid-fast-path-multiple-pages
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16}}))]
    (let [uuids (uuid-seq 40)
          search-uuid (rand-nth uuids)]
      (xt/execute-tx node (for [uuid (take 20 uuids)]
                            [:put-docs :xt_docs {:xt/id uuid}]))
      (tu/flush-block! node)

      (xt/execute-tx node (for [uuid (drop 20 uuids)]
                            [:put-docs :xt_docs {:xt/id uuid}]))
      (tu/flush-block! node)

      (c/compact-all! node #xt/duration "PT1S")

      (t/is (= [{:xt/id search-uuid}]
               (tu/query-ra (xt/template [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [{~'_id (== ~'_id ~search-uuid)}]}])
                            {:node node}))))))

(deftest an-iid-lookup-with-a-column-predicate-finds-its-rows-across-pages
  (util/with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16}, :compactor {:threads 0}}))]
    (xt/execute-tx node (for [i (range 100)] [:put-docs :docs {:xt/id i, :v i}]))
    (tu/flush-block! node)

    (t/is (= #{{:xt/id 42, :v 42} {:xt/id 97, :v 97}}
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs
                                        :columns [{_id (or (== _id 3) (== _id 42) (== _id 97))}
                                                  {v (> v 40)}]}]
                               {:node node}))))))

(deftest test-live-tries-with-multiple-leaves-are-loaded-correctly-2710
  (with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit 16}}))]
    (xt/execute-tx node (for [i (range 20)] [:put-docs :xt_docs {:xt/id i}]))

    (t/is (= (into #{} (map #(hash-map :xt/id %)) (range 20))
             (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id]}]
                               {:node node}))))))

(deftest test-pushdown-blooms
  (xt/execute-tx tu/*node* [[:put-docs :xt-docs {:xt/id :foo, :col "foo"}]
                            [:put-docs :xt-docs {:xt/id :bar, :col "bar"}]])
  (tu/flush-block! tu/*node*)
  (xt/execute-tx tu/*node* [[:put-docs :xt-docs {:xt/id :toto, :col "toto"}]])
  (tu/flush-block! tu/*node*)

  (c/compact-all! tu/*node* #xt/duration "PT1S")

  (let [ra-query '[:join {:conditions [{col col}]}
                   [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [col {col (== col "toto")}]}]
                   [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [col]}]]]

    (t/testing "results are correct"
      (t/is (= [{:col "toto"}]
               (tu/query-ra ra-query {:node tu/*node*}))))

    (t/testing "bloom filter pushdown reaches probe-side scan"
      (let [ea-results (tu/query-ra ra-query {:node tu/*node* :explain-analyze? true})
            scans (filter #(= :scan (:op %)) ea-results)
            probe-scan (second scans)]
        (t/is (some? probe-scan))
        (t/is (pos-int? (get-in (first (:pushdowns probe-scan)) [:bloom-filter :cardinality])))
        (t/is (= 1 (:page-count probe-scan))
              "bloom filter should reduce probe-side to 1 page")))))

(deftest test-pushdown-blooms-through-project
  (xt/execute-tx tu/*node* [[:put-docs :xt-docs {:xt/id :foo, :col "foo"}]
                            [:put-docs :xt-docs {:xt/id :bar, :col "bar"}]
                            [:put-docs :xt-docs {:xt/id :toto, :col "toto"}]])

  (let [ra-query '[:join {:conditions [{col renamed-col}]}
                   [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [col {col (== col "toto")}]}]
                   [:project {:projections [{renamed-col col}]}
                    [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [col]}]]]]

    (t/testing "results are correct"
      (t/is (= [{:renamed-col "toto", :col "toto"}]
               (tu/query-ra ra-query {:node tu/*node*}))))

    (t/testing "pushdowns reach the probe-side scan with correct column name"
      (let [ea-results (tu/query-ra ra-query {:node tu/*node* :explain-analyze? true})
            scans (filter #(= :scan (:op %)) ea-results)
            probe-scan (second scans)]
        (t/is (= "col" (:column (first (:pushdowns probe-scan))))
              "pushdown should be keyed by scan's column name, not project's")))))

(deftest duplicate-rows-2815
  (let [page-limit 16]
    (with-open [node (xtn/start-node (merge tu/*node-opts* {:indexer {:page-limit page-limit}}))]
      (let [first-page (for [i (range page-limit)] (java.util.UUID. 0 i))
            second-page (for [i (range page-limit)] (java.util.UUID. 1 i))
            uuid (first first-page)]
        (xt/execute-tx node (for [uuid (concat first-page second-page)]
                             [:put-docs :docs {:xt/id uuid}]))
        (tu/flush-block! node)
        (xt/execute-tx node [[:put-docs :docs {:xt/id uuid}]])

        ;; first + second page
        (t/is (= 32
                 (count (tu/query-ra
                         '[:scan {:db-name "xtdb", :table #xt/table docs, :columns [xt/id]}]
                         {:node node}))))

        (t/is (= (into #{} (concat first-page second-page))
                 (into #{} (map :xt/id) (tu/query-ra
                                         '[:scan {:db-name "xtdb", :table #xt/table docs, :columns [_id]}]
                                         {:node node}))))))))

(deftest dont-use-fast-path-on-non-literals-2768
  (xt/submit-tx tu/*node* [[:put-docs :xt-docs {:xt/id "foo-start" :v "foo-start"}]
                           [:put-docs :xt-docs {:xt/id "bar-start" :v "bar-start"}]])

  (t/is (= [#:xt{:id "foo-start"}]
           (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [{_id (== "foo" (substring _id 1 3))}]}]
                        {:node tu/*node*}))))

(t/deftest test-iid-col-type-3016
  (xt/submit-tx tu/*node* [[:put-docs :comments {:xt/id 1}]])

  (t/is (= {'_iid #xt/type [:fixed-size-binary 16]
            '_valid_from #xt/type :instant
            '_valid_to #xt/type [:? :instant]}

           (:types (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table comments, :columns [_iid _valid_from _valid_to]}]
                                    {:node tu/*node*
                                     :with-types? true})))))

(deftest live-hash-trie-branches-get-expanded-3247
  (xt/submit-tx tu/*node* (for [id (range 2000)] ; 2000 to go over the page size
                            [:put-docs :docs {:xt/id id}]))

  (t/is (= 2000 (count (xt/q tu/*node* '(from :docs [{:xt/id id}]))))))

(deftest test-leaves-are-in-system-order
  (binding [c/*page-size* 1]
    (with-open [node (xtn/start-node (assoc tu/*node-opts* :log [:in-memory {:instant-src (tu/->mock-clock (tu/->instants :year))}]))]

      (dotimes [i 2]
        (xt/execute-tx node [[:put-docs :docs {:xt/id 1 :version i}]]))
      (tu/flush-block! node)
      (c/compact-all! node #xt/duration "PT2S")

      (t/is (= [{:xt/id 1,
                 :xt/valid-to #xt/zoned-date-time "2021-01-01T00:00Z[UTC]"}]
               (xt/q node '(from :docs {:bind [xt/id xt/valid-to {:version 0}]
                                        :for-valid-time :all-time})))))))

(deftest test-recency-filtering
  (binding [c/*page-size* 1
            cat/*file-size-target* (* 16 1024)
            c/*ignore-signal-block?* true]
    (with-open [node (xtn/start-node (assoc tu/*node-opts* :log [:in-memory {:instant-src (tu/->mock-clock (tu/->instants :year))}]))]
      ;; 2020 - 2025
      (let [tx-key (last (for [i (range 6)]
                           (xt/execute-tx node [[:put-docs :docs {:xt/id 1 :col i}]])))]


        (tu/flush-block! node)
        ;; compaction happens in 2026
        (c/compact-all! node #xt/duration "PT1S")

        (let [query-opts {:node node
                          :current-time (:system-time tx-key)}]

          ;; no filter, we should still get the latest entry (2025)
          (t/is (= [{:xt/id 1,
                     :xt/valid-from #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}]
                   (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :columns [_id _valid_from]}] query-opts)))

          ;; one day earlier we still get the 2024 entry
          (t/is (= [{:xt/id 1,
                     :xt/valid-from #xt/zoned-date-time "2024-01-01T00:00Z[UTC]",
                     :xt/valid-to #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}]
                   (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :columns [_id _valid_from _valid_to]}]
                                (assoc query-opts :current-time #xt/instant "2024-12-30T00:00:00Z"))))

          ;; two entries 2024 and 2025
          (t/is (= #{{:xt/id 1,
                      :xt/valid-from #xt/zoned-date-time "2024-01-01T00:00Z[UTC]",
                      :xt/valid-to #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}
                     {:xt/id 1,
                      :xt/valid-from #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}}
                   (set (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time [:between #inst "2024" #inst "2026"], :columns [_id _valid_from _valid_to]}]
                                     query-opts))))


          ;; newest entry, basis at 2025
          (t/is (= [{:xt/id 1,
                     :xt/valid-from #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}]
                   (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time [:between #inst "2026" nil], :columns [_id _valid_from _valid_to]}]
                                query-opts)))
          ;; everything
          (t/is (= (repeat 6 {:xt/id 1})
                   (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time :all-time, :columns [_id]}] query-opts)))

          (t/is (= (repeat 11 {:xt/id 1})
                   (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs
                                         :for-valid-time :all-time
                                         :for-system-time :all-time, :columns [_id]}] query-opts))))))))

(deftest test-range-query-earlier-filtering
  (binding [c/*page-size* 1
            cat/*file-size-target* (* 16 1024)
            c/*ignore-signal-block?* true]
    (let [insts (tu/->instants :year)]
      (with-open [node (xtn/start-node (assoc tu/*node-opts* :log [:in-memory {:instant-src (tu/->mock-clock insts)}]))]
        ;; versions 2020 - 2025
        (let [tx-key (last (for [[i [start end]] (->> (partition 2 1 insts)
                                                      (take 6)
                                                      (map-indexed vector))]
                             (xt/execute-tx node [[:put-docs {:into :docs
                                                              :valid-from start
                                                              :valid-to end}

                                                   {:xt/id 1 :version i}]])))]


          (tu/flush-block! node)
          ;; compaction happens in 2026
          (c/compact-all! node #xt/duration "PT2S")

          (let [query-opts {:node node, :current-time (:system-time tx-key)}]

            ;; at the end of 2024 we still get the 2024
            (t/is (= [{:xt/id 1,
                       :xt/valid-from #xt/zoned-date-time "2024-01-01T00:00Z[UTC]",
                       :xt/valid-to #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}]
                     (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :columns [_id _valid_from _valid_to]}]
                                  (assoc query-opts :current-time #xt/instant "2024-12-30T00:00:00Z"))))
            ;; two entries 2024 and 2025
            (t/is (= [{:xt/id 1,
                       :xt/valid-from #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"
                       :xt/valid-to #xt/zoned-date-time "2026-01-01T00:00Z[UTC]"}
                      {:xt/id 1,
                       :xt/valid-from #xt/zoned-date-time "2024-01-01T00:00Z[UTC]",
                       :xt/valid-to #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}]
                     (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time [:between #inst "2024" #inst "2026"], :columns [_id _valid_from _valid_to]}]
                                  query-opts)))


            ;; newest entry, basis at 2025
            (t/is (= [{:xt/id 1,
                       :xt/valid-from #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"
                       :xt/valid-to #xt/zoned-date-time "2026-01-01T00:00Z[UTC]"}]
                     (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time [:between #inst "2025-12-30" nil], :columns [_id _valid_from _valid_to]}]
                                  query-opts)))

            ;; everything
            (t/is (= (repeat 6 {:xt/id 1})
                     (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs
                                           :for-valid-time :all-time
                                           :for-system-time :all-time, :columns [_id]}] query-opts)))

            (t/testing "adding something to the live-index"
              (let [;; versions 2026 and 2027
                    tx-key2 (last (for [[i [start _end]] (->> (partition 2 1 insts)
                                                              (drop 6)
                                                              (take 2)
                                                              (map-indexed vector))]
                                    (xt/execute-tx node [[:put-docs {:into :docs
                                                                     :valid-from start}
                                                          ;; :valid-to end

                                                          {:xt/id 1 :version (+ i 6)}]])))
                    ;; versions 2120 and 2121
                    tx-key3 (last (for [[i [start end]] (->> (partition 2 1 insts)
                                                             (drop 100)
                                                             (take 2)
                                                             (map-indexed vector))]
                                    (xt/execute-tx node [[:put-docs {:into :docs
                                                                     :valid-from start
                                                                     :valid-to end}
                                                          {:xt/id 1 :version (+ i 8)}]])))
                    query-opts {:node node, :snapshot-token (basis/->time-basis-str {"xtdb" [(:system-time tx-key2)]}), :current-time (:system-time tx-key)}]

                (t/testing "temporal bounds from the live-index"
                  (t/is (= [{:xt/id 1,
                             :xt/valid-from #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"
                             :xt/valid-to #xt/zoned-date-time "2026-01-01T00:00Z[UTC]"}
                            {:xt/id 1,
                             :xt/valid-from #xt/zoned-date-time "2024-01-01T00:00Z[UTC]",
                             :xt/valid-to #xt/zoned-date-time "2025-01-01T00:00Z[UTC]"}]
                           (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time [:in #inst "2024" #inst "2026"], :columns [_id _valid_from _valid_to]}]
                                        query-opts))))

                (t/testing "earlier system times get ignored via the basis"
                  (t/is (= [#:xt{:valid-from #xt/zoned-date-time "2027-01-01T00:00Z[UTC]",
                                 :id 1}
                            #:xt{:valid-to #xt/zoned-date-time "2027-01-01T00:00Z[UTC]",
                                 :valid-from #xt/zoned-date-time "2026-01-01T00:00Z[UTC]",
                                 :id 1}]

                           (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time [:between #inst "2026" #inst "3000"], :columns [_id _valid_from _valid_to]}]
                                        query-opts))))

                (t/testing "earlier system times bound the interval even when laying outside"
                  (t/is (= [#:xt{:valid-to #xt/zoned-date-time "2120-01-01T00:00Z[UTC]",
                                 :valid-from #xt/zoned-date-time "2027-01-01T00:00Z[UTC]",
                                 :id 1}
                            #:xt{:valid-to #xt/zoned-date-time "2027-01-01T00:00Z[UTC]",
                                 :valid-from #xt/zoned-date-time "2026-01-01T00:00Z[UTC]",
                                 :id 1}]
                           (tu/query-ra '[:scan {:db-name "xtdb", :table #xt/table docs, :for-valid-time [:between #inst "2026" #inst "2027"], :columns [_id _valid_from _valid_to]}]
                                        (assoc query-opts :snapshot-token (basis/->time-basis-str {"xtdb" [(:system-time tx-key3)]}))))))))))))))

(t/deftest ^:integration test-page-filtering
  (doseq [bucketing  [RecencyPartition/WEEK RecencyPartition/YEAR]
          clock-step [:second :year]]
    (binding [c/*recency-partition* bucketing]
      (util/with-open [n1 (xtn/start-node {:log [:in-memory {:instant-src (tu/->mock-clock (tu/->instants clock-step))}]})
                       n2 (xtn/start-node {:log [:in-memory {:instant-src (tu/->mock-clock (tu/->instants clock-step))}]})]
        (let [intervals (vec (for [dir [:normal :inverse]

                                   ;; could add in some end-of-times here
                                   [interval range1 range2] [["precedes" [#inst "2020" #inst "2021"] [#inst "2022" #inst "2023"]]
                                                             ["meets" [#inst "2020" #inst "2021"], [#inst "2021" #inst "2022"]]
                                                             ["overlaps" [#inst "2020" #inst "2022"], [#inst "2021" #inst "2023"]]
                                                             ["starts" [#inst "2020" #inst "2022"], [#inst "2020" #inst "2023"]]
                                                             ["during" [#inst "2020" #inst "2023"], [#inst "2021" #inst "2022"]]
                                                             ["finishes" [#inst "2020" #inst "2022"], [#inst "2021" #inst "2022"]]
                                                             ["equals" [#inst "2020" #inst "2022"], [#inst "2020" #inst "2022"]]]

                                   :let [[range1 range2] (case dir
                                                           :normal [range1 range2]
                                                           :inverse [range2 range1])]]
                               {:interval interval, :dir dir
                                :range1 range1, :range2 range2}))

              tx1 [(into [:put-docs :foo]
                         (map-indexed (fn [idx {[vf vt] :range1}]
                                        {:xt/id idx, :version 1
                                         :xt/valid-from vf, :xt/valid-to vt}))
                         intervals)]

              tx2 [(into [:put-docs :foo]
                         (map-indexed (fn [idx {[vf vt] :range2}]
                                        {:xt/id idx, :version 2,
                                         :xt/valid-from vf, :xt/valid-to vt}))
                         intervals)]]

          (xt/execute-tx n1 tx1)
          (xt/execute-tx n2 tx1)
          (tu/flush-block! n2)
          (c/compact-all! n2 #xt/duration "PT2S")
          (xt/execute-tx n1 tx2)
          (xt/execute-tx n2 tx2)
          (tu/flush-block! n2)
          (c/compact-all! n2 #xt/duration "PT2S")

          (doseq [[idx {:keys [interval dir range1 range2]}] (map-indexed vector intervals)]
            (when (Thread/interrupted)
              (throw (InterruptedException.)))

            (t/testing (format "%s interval: '%s'" (name dir) interval)
              (let [dates (vec (into #{(Date. (long (/ Long/MIN_VALUE 1000))) (Date. (long (/ Long/MAX_VALUE 1000)))}
                                     (comp cat
                                           (mapcat (fn [^Date date]
                                                     (for [^long delta (range -2 3)]
                                                       (Date. (+ (.getTime date) delta))))))
                                     [range1 range2]))]
                (doseq [date dates]
                  (when (Thread/interrupted)
                    (throw (InterruptedException.)))
                  (t/testing (format "date: '%s'" (pr-str date))
                    (doseq [q ["SELECT * FROM foo FOR VALID_TIME AS OF ? WHERE _id = ?"
                               "SELECT *, _valid_from, _valid_to FROM foo FOR VALID_TIME AS OF ? WHERE _id = ?"
                               "SELECT *, _valid_from, _valid_to, _system_from, _system_to
                                FROM foo FOR VALID_TIME AS OF ? FOR SYSTEM_TIME ALL WHERE _id = ?"]]
                      (t/testing (format "query: '%s'" q)
                        (t/is (= (frequencies
                                  (xt/q n1 [q date idx]
                                        {:default-tz #xt/zone "UTC"}))
                                 (frequencies
                                  (xt/q n2 [q date idx]
                                        {:default-tz #xt/zone "UTC"}))))))))

                (doseq [to-i (range (count dates))
                        from-i (range to-i)
                        :let [from-date (nth dates from-i)
                              to-date (nth dates to-i)]]
                  (when (Thread/interrupted)
                    (throw (InterruptedException.)))

                  (let [q "SELECT *, _valid_from, _valid_to
                           FROM foo FOR VALID_TIME BETWEEN ? AND ? FOR SYSTEM_TIME BETWEEN ? AND ?
                           WHERE _id = ?"]
                    (t/testing (format "query: '%s', from-i %d, to-i %d" q from-i to-i)
                      (t/is (= (frequencies
                                (xt/q n1 [q from-date to-date from-date to-date idx]
                                      {:default-tz #xt/zone "UTC"}))
                               (frequencies
                                (xt/q n2 [q from-date to-date from-date to-date idx]
                                      {:default-tz #xt/zone "UTC"})))))))))))))))

(deftest temporal-bounds-apply-the-basis-to-both-system-time-bounds
  (let [now #xt/instant "2020-01-01T00:00:00Z"
        now-μs (time/instant->micros now)
        bounds (fn [scan-opts basis]
                 (binding [expr/*clock* (InstantSource/fixed now)
                           expr/*default-tz* #xt/zone "Asia/Bangkok"]
                   (scan/->temporal-bounds tu/*allocator* vw/empty-args scan-opts basis)))]

    (let [vt (.getValidTime (bounds {:for-valid-time [:at [:now]]} nil))]
      (t/is (= now-μs (.getLower vt)) ":now resolves against the query's clock")
      (t/is (.isPoint vt) "an `at` is a single chronon"))

    (let [vt (.getValidTime (bounds {:for-valid-time [:at [:literal #xt/date "2019-06-01"]]} nil))]
      (t/is (= (time/instant->micros #xt/instant "2019-05-31T17:00:00Z") (.getLower vt))
            "a date literal resolves at the query's default-tz, not UTC"))

    (t/testing "the system-time basis"
      (let [basis #xt/instant "2019-06-01T00:00:00Z"
            basis-μs (time/instant->micros basis)]

        (let [st (.getSystemTime (bounds {} basis))]
          (t/is (= [basis-μs (inc basis-μs)] [(.getLower st) (.getUpper st)])
                "with no explicit for-system-time it reads as of the basis, both bounds"))

        (let [st (.getSystemTime (bounds {:for-system-time [:all-time]} basis))]
          (t/is (= Long/MIN_VALUE (.getLower st))
                "an explicit for-system-time keeps its own lower bound")
          (t/is (= (inc basis-μs) (.getUpper st))
                "and is still capped by the basis"))))))

(deftest scanning-a-database-that-didnt-resolve-raises-rather-than-npeing
  (t/is (anomalous? [:incorrect :xtdb/unknown-db #"Unknown database: gone"]
                    (scan/scan-vec-types {} [["gone" #xt/table docs '_id]]))
        "the plan names a database the snapshots lack")

  (t/is (anomalous? [:incorrect :xtdb/unknown-db #"Unknown database: gone"]
                    (lp/emit-expr '{:op :scan, :opts {:db-name "gone", :table #xt/table docs, :columns [[:column _id]]}}
                                  {:scan-emitter (:scan-emitter (.getQuerySource (util/node-base tu/*node*)))
                                   :dbs {}}))
        "the plan names a database the resolved set lacks"))

(t/deftest a-page-overlapping-no-emitted-page-in-valid-time-is-pruned
  (with-open [node (xtn/start-node {:compactor {:threads 0}})]
    (doseq [[system-time v valid-from valid-to] [[#inst "2020-01-01" 1 #inst "2020-01-01" #inst "2020-01-02"]
                                                 [#inst "2020-01-02" 2 #inst "2020-01-03" #inst "2020-01-04"]
                                                 [#inst "2020-01-03" 1 #inst "2020-01-05" #inst "2020-01-07"]
                                                 [#inst "2020-01-04" 3 #inst "2020-01-06" #inst "2020-01-08"]]]
      (xt/execute-tx node [[:put-docs {:into :docs, :valid-from valid-from, :valid-to valid-to}
                            {:xt/id :reading, :v v}]]
                     {:system-time system-time})
      (tu/flush-block! node))

    (let [sql "SELECT _valid_from, _valid_to FROM docs FOR ALL VALID_TIME WHERE v = 1 ORDER BY _valid_from"]
      (t/is (= [{:xt/valid-from (time/->zdt #inst "2020-01-01"), :xt/valid-to (time/->zdt #inst "2020-01-02")}
                {:xt/valid-from (time/->zdt #inst "2020-01-05"), :xt/valid-to (time/->zdt #inst "2020-01-06")}]
               (xt/q node sql))
            "the v = 3 version, newer and overlapping, cuts the second v = 1 version short")

      (t/is (= 1 (->> (xt/q node (str "EXPLAIN ANALYZE " sql))
                      (filter #(= :scan (:op %)))
                      first :attributes :scan-pages-pruned))
            "the v = 2 version lies between the v = 1 versions, overlapping neither"))))

(t/deftest a-page-outside-the-query-s-valid-time-counts-as-pruned
  (with-open [node (xtn/start-node {:indexer {:page-limit 16}, :compactor {:threads 0}})]
    (xt/execute-tx node [(into [:put-docs {:into :docs, :valid-from #inst "2020-01-01", :valid-to #inst "2021-01-01"}]
                               (for [i (range 100)] {:xt/id i}))
                         [:put-docs {:into :docs, :valid-from #inst "2030-01-01"} {:xt/id 100}]])
    (tu/flush-block! node)

    (letfn [(scan-attrs [sql]
              (->> (xt/q node (str "EXPLAIN ANALYZE " sql))
                   (filter #(= :scan (:op %)))
                   first :attributes))]
      (let [page-count (:scan-pages-used (scan-attrs "SELECT _id FROM docs FOR ALL VALID_TIME"))]
        (t/is (< 1 page-count))
        (t/is (= {:scan-pages-pruned (dec page-count), :scan-pages-used 1}
                 (-> (scan-attrs "SELECT _id FROM docs FOR VALID_TIME AS OF TIMESTAMP '2030-06-01Z'")
                     (select-keys [:scan-pages-pruned :scan-pages-used])))
              "only the 2030 version's page overlaps the query")))))

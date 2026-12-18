(ns xtdb.operator.join-test
  (:require [clojure.set :as set]
            [clojure.spec.alpha :as s]
            [clojure.test :as t :refer [deftest]]
            [next.jdbc :as jdbc]
            [xtdb.api :as xt]
            [xtdb.compactor :as c]
            [xtdb.logical-plan :as lp]
            [xtdb.node :as xtn]
            [xtdb.operator.join :as join]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import (org.roaringbitmap.buffer MutableRoaringBitmap)
           (xtdb.arrow IntVector Relation VectorReader)
           (xtdb.bloom BloomUtils)
           (xtdb.expression.map IndexHasher)))

(t/use-fixtures :each tu/with-allocator)

(t/deftest test-cross-join
  (t/is (= {:res [{{:a 12, :b 10, :c 1} 2,
                   {:a 12, :b 15, :c 2} 2,
                   {:a 0, :b 10, :c 1} 1,
                   {:a 0, :b 15, :c 2} 1}
                  {{:a 100, :b 10, :c 1} 1, {:a 100, :b 15, :c 2} 1}
                  {{:a 12, :b 83, :c 3} 2, {:a 0, :b 83, :c 3} 1}
                  {{:a 100, :b 83, :c 3} 1}]
            :types '{a #xt/type :i64, b #xt/type :i64, c #xt/type :i64}}
           (-> (tu/query-ra [:cross-join {}
                             [::tu/pages
                              [[{:a 12}, {:a 12}, {:a 0}]
                               [{:a 100}]]]
                             [::tu/pages
                              [[{:b 10 :c 1}, {:b 15 :c 2}]
                               [{:b 83 :c 3}]]]]
                            {:with-types? true, :preserve-pages? true})
               (update :res #(mapv frequencies %)))))

  (t/is (= {:res []
            :types '{a #xt/type :i64, b #xt/type :i64}}
           (tu/query-ra [:cross-join {}
                         [::tu/pages
                          [[{:a 12}, {:a 0}]
                           [{:a 100}]]]
                         [::tu/pages '{b #xt/type :i64} []]]
                        {:with-types? true, :preserve-pages? true}))
        "empty input and output")

  (t/is (= {:res [[{} {} {} {} {} {}]]
            :types {}}
           (tu/query-ra [:cross-join {}
                         [::tu/pages [[{} {} {}]]]
                         [::tu/pages [[{} {}]]]]
                        {:with-types? true, :preserve-pages? true}))
        "tables with no cols"))

(t/deftest test-equi-join
  (t/is (= {:res [#{{:a 12, :b 12}}
                  #{{:a 100, :b 100}
                    {:a 0, :b 0}}]
            :types '{a #xt/type :i64, b #xt/type :i64}}
           (-> (tu/query-ra [:join '{:conditions [{a b}]}
                             [::tu/pages
                              [[{:a 12}, {:a 0}]
                               [{:a 100}]]]
                             [::tu/pages
                              [[{:b 12}, {:b 2}]
                               [{:b 100} {:b 0}]]]]
                            {:with-types? true, :preserve-pages? true})
               (update :res (partial mapv set)))))

  (t/is (= {:res [{{:a 12} 2}
                  {{:a 100} 1, {:a 0} 1}]
            :types '{a #xt/type :i64}}
           (-> (tu/query-ra [:join '{:conditions [{a a}]}
                             [::tu/pages
                              [[{:a 12}, {:a 0}]
                               [{:a 12}, {:a 100}]]]
                             [::tu/pages
                              [[{:a 12}, {:a 2}]
                               [{:a 100} {:a 0}]]]]
                            {:with-types? true, :preserve-pages? true})
               (update :res (partial mapv frequencies))))
        "same column name")

  (t/is (= {:res []
            :types '{a #xt/type :i64, b #xt/type :i64}}
           (tu/query-ra [:join '{:conditions [{a b}]}
                         [::tu/pages
                          [[{:a 12}, {:a 0}]
                           [{:a 100}]]]
                         [::tu/pages '{b #xt/type :i64}
                          []]]
                        {:with-types? true, :preserve-pages? true}))
        "empty input")

  (t/is (= {:res []
            :types '{a #xt/type :i64, b #xt/type :i64, c #xt/type :i64}}
           (tu/query-ra [:join '{:conditions [{a b}]}
                         [::tu/pages
                          [[{:a 12}, {:a 0}]
                           [{:a 100}]]]
                         [::tu/pages
                          [[{:b 10 :c 1}, {:b 15 :c 2}]
                           [{:b 83 :c 3}]]]]
                        {:with-types? true, :preserve-pages? true}))
        "empty output"))

(t/deftest test-equi-join-multi-col
  (->> "multi column"
       (t/is (= [{{:a 12, :b 42, :c 12, :d 42, :e 0} 2}
                 {{:a 12, :b 42, :c 12, :d 42, :e 0} 4
                  {:a 12, :b 42, :c 12, :d 42, :e 1} 2}]
                (->> (tu/query-ra [:join '{:conditions [{a c} {b d}]}
                                   [::tu/pages
                                    [[{:a 12, :b 42}
                                      {:a 12, :b 42}
                                      {:a 11, :b 44}
                                      {:a 10, :b 42}]]]
                                   [::tu/pages
                                    [[{:c 12, :d 42, :e 0}
                                      {:c 12, :d 43, :e 0}
                                      {:c 11, :d 42, :e 0}]
                                     [{:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 1}]]]]
                                  {:preserve-pages? true})
                     (mapv frequencies))))))

(t/deftest test-theta-inner-join
  (t/is (= [{{:a 12, :b 44, :c 12, :d 43} 1}]
           (->> (tu/query-ra [:join '{:conditions [{a c} (> b d)]}
                              [::tu/pages
                               [[{:a 12, :b 42}
                                 {:a 12, :b 44}
                                 {:a 10, :b 42}]]]
                              [::tu/pages
                               [[{:c 12, :d 43}
                                 {:c 11, :d 42}]]]]
                             {:preserve-pages? true})
                (mapv frequencies)))))

(t/deftest test-semi-equi-join
  (t/is (= [{{:a 12} 2} {{:a 100} 1}]
           (->> (tu/query-ra [:semi-join '{:conditions [{a b}]}
                              [::tu/pages
                               [[{:a 12}, {:a 12}, {:a 0}]
                                [{:a 100}]]]
                              [::tu/pages
                               [[{:b 12}, {:b 2}]
                                [{:b 100}]]]]
                             {:preserve-pages? true})
                (mapv frequencies))))

  (t/testing "empty input"
    (t/is (empty? (tu/query-ra [:semi-join '{:conditions [{a b}]}
                                [::tu/pages
                                 [[{:a 12}, {:a 0}]
                                  [{:a 100}]]]
                                [::tu/pages '{b #xt/type :i64} []]])))

    (t/is (empty? (tu/query-ra [:semi-join '{:conditions [{a b}]}
                                [::tu/pages '{a #xt/type :i64} []]
                                [::tu/pages
                                 [[{:b 12}, {:b 2}]
                                  [{:b 100} {:b 0}]]]])))

    (t/is (empty? (tu/query-ra [:semi-join '{:conditions [{a b}]}
                                [::tu/pages
                                 [[{:a 12}, {:a 0}]
                                  [{:a 100}]]]
                                [::tu/pages '{b #xt/type :i64}
                                 [[]]]]))))

  (t/testing "nulls"
    (t/is (= []
             (tu/query-ra [:semi-join '{:conditions [{a b}]}
                           [:table {:rows [{:a nil}]}]
                           [:table {:rows [{:b 12}, {:b 2}]}]])))

    (t/is (= [{:a 12}]
             (tu/query-ra [:semi-join '{:conditions [{a b}]}
                           [:table {:rows [{:a 12}]}]
                           [:table {:rows [{:b 12}, {:b nil}]}]])))

    (t/is (= []
             (tu/query-ra [:semi-join '{:conditions [{a b}]}
                           [:table {:rows [{:a 4}]}]
                           [:table {:rows [{:b 12}, {:b nil}]}]]))))

  (t/is (empty? (tu/query-ra [:semi-join '{:conditions [{a b}]}
                              [::tu/pages
                               [[{:a 12}, {:a 0}]
                                [{:a 100}]]]
                              [::tu/pages
                               [[{:b 10 :c 1}, {:b 15 :c 2}]
                                [{:b 83 :c 3}]]]]))
        "empty output"))

(t/deftest test-semi-equi-join-multi-col
  (->> "multi column semi"
       (t/is (= [{{:a 12, :b 42} 2}]
                (->> (tu/query-ra [:semi-join '{:conditions [{a c} {b d}]}
                                   [::tu/pages
                                    [[{:a 12, :b 42}
                                      {:a 12, :b 42}
                                      {:a 11, :b 44}
                                      {:a 10, :b 42}]]]
                                   [::tu/pages
                                    [[{:c 12, :d 42, :e 0}
                                      {:c 12, :d 43, :e 0}
                                      {:c 11, :d 42, :e 0}]
                                     [{:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 1}]]]]
                                  {:preserve-pages? true})
                     (mapv frequencies))))))

(t/deftest test-theta-semi-join
  (t/is (= [{{:a 12, :b 44} 1}]
           (->> (tu/query-ra [:semi-join '{:conditions [{a c} (> b d)]}
                              [::tu/pages
                               [[{:a 12, :b 42}
                                 {:a 12, :b 44}
                                 {:a 10, :b 42}]]]
                              [::tu/pages
                               [[{:c 12, :d 43}
                                 {:c 12, :d 43}
                                 {:c 11, :d 42}]]]]
                             {:preserve-pages? true})
                (mapv frequencies)))))

(t/deftest test-mark-equi-join
  (t/is (= {:res [{{:a 12, :m true} 2, {:a 0, :m false} 1} {{:a 100, :m true} 1}]
            :types '{a #xt/type :i64, m #xt/type [:? :bool]}}
           (-> (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                             [::tu/pages
                              [[{:a 12}, {:a 12}, {:a 0}]
                               [{:a 100}]]]
                             [::tu/pages
                              [[{:b 12}, {:b 2}]
                               [{:b 100}]]]]
                            {:preserve-pages? true, :with-types? true})
               (update :res (partial mapv frequencies)))))

  (t/testing "empty input"
    (t/is (= [[{:a 12, :m false}, {:a 0, :m false}]
              [{:a 100, :m false}, {:m false}]]
             (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                           [::tu/pages
                            [[{:a 12}, {:a 0}]
                             [{:a 100}, {:a nil}]]]
                           [::tu/pages '{b #xt/type :i64} []]]
                          {:preserve-pages? true})))

    (t/is (empty? (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                                [::tu/pages '{a #xt/type :i64} []]
                                [::tu/pages
                                 [[{:b 12}, {:b 2}]
                                  [{:b 100} {:b 0}]]]]))))

  (t/is (= [[{:a 12, :m false}, {:a 0, :m false}]
            [{:a 100, :m false}]]
           (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                         [::tu/pages
                          [[{:a 12}, {:a 0}]
                           [{:a 100}]]]
                         [::tu/pages
                          [[{:b 10 :c 1}, {:b 15 :c 2}]
                           [{:b 83 :c 3}]]]]
                        {:preserve-pages? true}))
        "no matches"))

(t/deftest test-mark-join-nils
  (t/is (= [{:a 12, :m true}, {:a 14, :m false}, {}]
           (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                         [::tu/pages
                          [[{:a 12}, {:a 14}, {}]]]
                         [::tu/pages
                          [[{:b 12}]]]])))

  (t/is (= [{:a 12, :m true}, {:a 14} {}]
           (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                         [::tu/pages
                          [[{:a 12}, {:a 14}, {:a nil}]]]
                         [::tu/pages
                          [[{:b 12}, {:b nil}]]]]))))

(t/deftest test-mark-join-theta
  (t/is (= [{:a 12, :m true}, {:a 14, :m true}, {}]
           (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(>= a b)]}}
                         [::tu/pages
                          [[{:a 12}, {:a 14}, {:a nil}]]]
                         [::tu/pages
                          [[{:b 12}]]]])))

  (t/is (= [{:a 12}, {:a 14, :m true} {}]
           (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(> a b)]}}
                         [::tu/pages
                          [[{:a 12}, {:a 14}, {:a nil}]]]
                         [::tu/pages
                          [[{:b 12}, {:b nil}]]]]))))

(t/deftest test-mark-join-spilled-build-side
  (binding [join/*disk-join-threshold-rows* 1]
    (t/is (= (frequencies (concat (for [a (range 20)] {:a a, :m true})
                                  [{:a 20, :m false}, {:m false}]))
             (frequencies (tu/query-ra [:mark-join '{:conditions [{a b}], :mark-spec {m [true]}}
                                        [::tu/pages
                                         [(conj (mapv #(hash-map :a %) (range 21)) {:a nil})]]
                                        [::tu/pages
                                         (->> (range 20) (map #(hash-map :b %)) (partition-all 10) (mapv vec))]])))
          "every build key is probed, so an unread partition loses a match")

    (t/is (= (frequencies [{:a 12, :m true}, {:a 14}, {}])
             (frequencies (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                                        [::tu/pages
                                         [[{:a 12}, {:a 14}, {:a nil}]]]
                                        [::tu/pages
                                         [[{:b 12}, {:b 13}]
                                          [{:b nil}]]]])))
          "a NULL `b`, in whichever partition, makes every unmatched mark NULL")

    (t/is (= (frequencies [{:a 5, :m true}, {:a 0}, {}])
             (frequencies (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [(> a b)]}}
                                        [::tu/pages
                                         [[{:a 5}, {:a 0}, {:a nil}]]]
                                        [::tu/pages
                                         [[{:b 1}, {:b 2}]
                                          [{:b nil}]]]])))
          "a keyless mark join reads every spilled build row, a NULL `b` in a later page included")))

(t/deftest test-keyed-mark-join-marks-over-hash-candidates
  (let [plan [:mark-join '{:conditions [{a b}], :mark-spec {m [(> c d)]}}
              [::tu/pages
               [[{:a 1, :c 5} {:a 2, :c 5} {:a 3, :c 5} {:a nil, :c 5}]]]
              [::tu/pages
               [[{:b 1, :d 3} {:b 2, :d 9}]
                [{:b 2, :d nil} {:b 4, :d 1}]]]]
        expected [{:a 1, :c 5, :m true}
                  {:a 2, :c 5}
                  {:a 3, :c 5, :m false}
                  {:c 5, :m false}]]
    (t/is (= expected (tu/query-ra plan))
          "TRUE from a matching candidate, NULL from an unknown one, FALSE for an empty group and for a NULL :conditions key")

    (binding [join/*disk-join-threshold-rows* 1]
      (t/is (= (frequencies expected) (frequencies (tu/query-ra plan)))
            "spilled, every probe row comes out once, with the same mark"))))

(t/deftest test-uncorrelated-in-marks-from-the-whole-build-side
  (let [in-b (fn [probe-pages build-pages]
               (let [plan [:mark-join '{:conditions [], :mark-spec {m [(== a b)]}}
                           [::tu/pages probe-pages]
                           build-pages]
                     res (tu/query-ra plan)]
                 (t/is (= (frequencies res)
                          (binding [join/*disk-join-threshold-rows* 1]
                            (frequencies (tu/query-ra plan))))
                       "spilling the build side changes no mark")
                 res))]
    (t/is (= [{:a 1, :m true} {:a 2, :m false} {}]
             (in-b [[{:a 1} {:a 2} {:a nil}]] [::tu/pages [[{:b 1} {:b 3}]]]))
          "a NULL probe key against a non-empty build side is NULL")

    (t/is (= [{:a 1, :m true} {:a 2}]
             (in-b [[{:a 1} {:a 2}]] [::tu/pages [[{:b 1} {:b nil}]]]))
          "a NULL build key makes every unmatched mark NULL")

    (t/is (= [{:a 1, :m false} {:m false}]
             (in-b [[{:a 1} {:a nil}]] [::tu/pages '{b #xt/type :i64} []]))
          "against an empty build side every mark is FALSE, a NULL probe key's included")

    (t/is (= [{:a [1 nil]} {:a [2 nil], :m false}]
             (in-b [[{:a [1 nil]} {:a [2 nil]}]] [::tu/pages [[{:b [1 2]} {:b [3 3]}]]]))
          "a list key with an inner NULL is unknown against a list that agrees elsewhere, FALSE against one that doesn't")

    (t/is (= [{:a [1 nil]} {:a [100 nil], :m false}]
             (in-b [[{:a [1 nil]} {:a [100 nil]}]]
                   [::tu/pages [(mapv #(hash-map :b [% %]) (range 2 12))
                                (mapv #(hash-map :b [% %]) (range 12 22))
                                [{:b [1 2]}]]]))
          "a list key's partial match in a later page makes its mark NULL")

    (t/is (= [{:a [1 2], :m false} {:a 1, :m true}]
             (in-b [[{:a [1 2]} {:a 1}]] [::tu/pages [[{:b 1}]]]))
          "a list probe value against scalar build keys is FALSE")

    (t/is (= (frequencies (concat (for [a (range 20)] {:a a, :m true})
                                  (for [a (range 20 25)] {:a a})))
             (frequencies (in-b [(mapv #(hash-map :a %) (range 25))]
                                [::tu/pages [(mapv #(hash-map :b %) (range 10))
                                             (mapv #(hash-map :b %) (range 10 20))
                                             [{:b nil}]]])))
          "a NULL build key arriving in a later page makes every unmatched mark NULL")))

(t/deftest test-mark-spec-takes-expressions-not-equi-maps
  (t/is (s/valid? ::lp/logical-plan '[:mark-join {:conditions [], :mark-spec {m [(== a b)]}} [:table {:rows [{:a 1}]}] [:table {:rows [{:b 1}]}]]))
  (t/is (not (s/valid? ::lp/logical-plan '[:mark-join {:conditions [], :mark-spec {m [{a b}]}} [:table {:rows [{:a 1}]}] [:table {:rows [{:b 1}]}]]))
        "an equi map belongs in :conditions; in :mark-spec it would compile as a struct literal"))

(t/deftest test-mark-join-conditions-are-two-valued
  (t/is (= [{:a 12, :m false}, {:a 14, :m true}, {}]
           (tu/query-ra [:mark-join '{:conditions [(== c 1)], :mark-spec {m [(== a b)]}}
                         [::tu/pages
                          [[{:a 12}, {:a 14}, {:a nil}]]]
                         [::tu/pages
                          [[{:b 12, :c nil}, {:b 14, :c 1}]]]]))
        "a build row whose condition is unknown counts towards no mark, where an unknown mark-spec makes the mark NULL"))

(t/deftest test-exists-as-mark-join
  ;;These are arguably not tests of mark-join functionality itself,
  ;;but prove that exist/not-exists can be expressed via mark-join (and a negation)
  (t/testing "exists"
    (t/is (= [{:a 12, :m true}, {:a 14, :m true}, {:m true}]
             (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [true]}}
                           [::tu/pages
                            [[{:a 12}, {:a 14}, {:a nil}]]]
                           [::tu/pages
                            [[{:b 1} {:c 2}]]]])))

    (t/is (= [{:a 12, :m true}, {:a 14, :m true}, {:m true}]
             (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [true]}}
                           [::tu/pages
                            [[{:a 12}, {:a 14}, {:a nil}]]]
                           [::tu/pages
                            [[{:a nil}]]]])))

    (t/is (= [{:a 12, :m false}, {:a 14, :m false}, {:m false}]
             (tu/query-ra [:mark-join '{:conditions [], :mark-spec {m [true]}}
                           [::tu/pages
                            [[{:a 12}, {:a 14}, {:a nil}]]]
                           [::tu/pages
                            [[]]]]))))
  (t/testing "not-exists"
    (t/is (= [{:a 12, :m false}, {:a 14, :m false}, {:m false}]
             (tu/query-ra '[:project {:projections [a {m (not m)}]}
                            [:mark-join {:conditions [], :mark-spec {m [true]}}
                             [::tu/pages
                              [[{:a 12}, {:a 14}, {:a nil}]]]
                             [::tu/pages
                              [[{:b 1} {:c 2}]]]]])))

    (t/is (= [{:a 12, :m false}, {:a 14, :m false}, {:m false}]
             (tu/query-ra '[:project {:projections [a {m (not m)}]}
                            [:mark-join {:conditions [], :mark-spec {m [true]}}
                             [::tu/pages
                              [[{:a 12}, {:a 14}, {:a nil}]]]
                             [::tu/pages
                              [[{:a nil}]]]]])))

    (t/is (= [{:a 12, :m true}, {:a 14, :m true}, {:m true}]
             (tu/query-ra '[:project {:projections [a {m (not m)}]}
                            [:mark-join {:conditions [], :mark-spec {m [true]}}
                             [::tu/pages
                              [[{:a 12}, {:a 14}, {:a nil}]]]
                             [::tu/pages
                              [[]]]]])))))

(t/deftest test-mark-join-no-bloom-pushdown
  ;; Regression test: mark-join must not use bloom pushdown because filtered pages
  ;; would still need to produce rows with m=false, but we don't know the row count
  ;; of skipped pages. This test uses small page sizes to force multiple pages.
  (binding [c/*page-size* 2]
    (with-open [node (xtn/start-node (assoc-in tu/*node-opts* [:indexer :page-limit] 2))]
      ;; Build side: values that will match
      (xt/execute-tx node [[:put-docs :build {:xt/id #uuid "00000000-0000-0000-0000-000000000001" :val "match-a"}]
                           [:put-docs :build {:xt/id #uuid "00000000-0000-0000-0000-000000000002" :val "match-b"}]])
      (tu/flush-block! node)

      ;; Probe side: matching values
      (xt/execute-tx node [[:put-docs :probe {:xt/id #uuid "00000000-0000-0000-0000-000000000003" :val "match-a"}]
                           [:put-docs :probe {:xt/id #uuid "00000000-0000-0000-0000-000000000004" :val "match-b"}]])
      (tu/flush-block! node)

      ;; Probe side: non-matching values (different IID prefix -> different trie segment)
      (xt/execute-tx node [[:put-docs :probe {:xt/id #uuid "ffffffff-ffff-ffff-ffff-ffffffffffff" :val "no-match-x"}]
                           [:put-docs :probe {:xt/id #uuid "ffffffff-ffff-ffff-ffff-fffffffffff0" :val "no-match-y"}]])
      (tu/flush-block! node)

      (c/compact-all! node #xt/duration "PT1S")

      ;; Mark join must return ALL probe rows, including non-matching ones with m=false.
      ;; If bloom pushdown were enabled, it would incorrectly filter out the page
      ;; containing non-matching values.
      (t/is (= #{{:val "match-a", :m true}
                 {:val "match-b", :m true}
                 {:val "no-match-x", :m false}
                 {:val "no-match-y", :m false}}
               (set (tu/query-ra
                     '[:mark-join {:conditions [{val val}], :mark-spec {m [true]}}
                       [:scan {:db-name "xtdb", :table #xt/table probe, :columns [val]}]
                       [:scan {:db-name "xtdb", :table #xt/table build, :columns [val]}]]
                     {:node node})))))))

(t/deftest test-left-equi-join
  (t/is (= {:res [{{:a 12, :b 12, :c 2} 1, {:a 12, :b 12, :c 0} 1, {:a 0} 1}
                  {{:a 12, :b 12, :c 2} 1, {:a 100, :b 100, :c 3} 1, {:a 12, :b 12, :c 0} 1}]
            :types '{a #xt/type :i64, b #xt/type [:? :i64], c #xt/type [:? :i64]}}
           (-> (tu/query-ra [:left-outer-join '{:conditions [{a b}]}
                             [::tu/pages
                              [[{:a 12}, {:a 0}]
                               [{:a 12}, {:a 100}]]]
                             [::tu/pages
                              [[{:b 12, :c 0}, {:b 2, :c 1}]
                               [{:b 12, :c 2}, {:b 100, :c 3}]]]]
                            {:preserve-pages? true, :with-types? true})
               (update :res (partial mapv frequencies)))))

  (t/testing "empty input"
    (t/is (= {:res [#{{:a 12}, {:a 0}}
                    #{{:a 100}}]
              :types '{a #xt/type :i64, b #xt/type [:? :i64]}}
             (-> (tu/query-ra [:left-outer-join '{:conditions [{a b}]}
                               [::tu/pages
                                [[{:a 12}, {:a 0}]
                                 [{:a 100}]]]
                               [::tu/pages '{b #xt/type :i64} []]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv set)))))

    (t/is (= {:res []
              :types '{a #xt/type :i64, b #xt/type [:? :i64]}}
             (tu/query-ra [:left-outer-join '{:conditions [{a b}]}
                           [::tu/pages '{a #xt/type :i64} []]
                           [::tu/pages
                            [[{:b 12}, {:b 2}]
                             [{:b 100} {:b 0}]]]]
                          {:preserve-pages? true, :with-types? true})))

    (t/is (= {:res [#{{:a 12}, {:a 0}}
                    #{{:a 100}}]
              :types '{a #xt/type :i64, b #xt/type [:? :i64]}}
             (-> (tu/query-ra [:left-outer-join '{:conditions [{a b}]}
                               [::tu/pages
                                [[{:a 12}, {:a 0}]
                                 [{:a 100}]]]
                               [::tu/pages '{b #xt/type :i64}
                                [[]]]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv set)))))))

(t/deftest test-left-equi-join-multi-col
  (->> "multi column left"
       (t/is (= [{{:a 11, :b 44} 1
                  {:a 10, :b 42} 1
                  {:a 12, :b 42, :c 12, :d 42, :e 0} 6
                  {:a 12, :b 42, :c 12, :d 42, :e 1} 2}]
                (->> (tu/query-ra [:left-outer-join '{:conditions [{a c} {b d}]}
                                   [::tu/pages
                                    [[{:a 12, :b 42}
                                      {:a 12, :b 42}
                                      {:a 11, :b 44}
                                      {:a 10, :b 42}]]]
                                   [::tu/pages
                                    [[{:c 12, :d 42, :e 0}
                                      {:c 12, :d 43, :e 0}
                                      {:c 11, :d 42, :e 0}]
                                     [{:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 1}]]]]
                                  {:preserve-pages? true})
                     (mapv frequencies))))))

(t/deftest test-left-theta-join
  (let [left [::tu/pages
              [[{:a 12, :b 42}
                {:a 12, :b 44}
                {:a 10, :b 42}
                {:a 10, :b 42}]]]
        right [::tu/pages
               [[{:c 12, :d 43}
                 {:c 11, :d 42}]]]]

    (t/is (= [{{:a 12, :b 42} 1
               {:a 12, :b 44, :c 12, :d 43} 1
               {:a 10, :b 42} 2}]
             (->> (tu/query-ra [:left-outer-join '{:conditions [{a c} (> b d)]} left right]
                               {:preserve-pages? true})
                  (mapv frequencies))))

    (t/is (= [{{:a 12, :b 42} 1
               {:a 12, :b 44} 1
               {:a 10, :b 42} 2}]
             (->> (tu/query-ra [:left-outer-join '{:conditions [{a c} (> b d) (== c -1)]} left right]
                               {:preserve-pages? true})
                  (mapv frequencies))))

    (t/is (= [{{:a 12, :b 42} 1
               {:a 12, :b 44} 1
               {:a 10, :b 42} 2}]
             (->> (tu/query-ra [:left-outer-join '{:conditions [{a c} (and (== c -1) (> b d))]} left right]
                               {:preserve-pages? true})
                  (mapv frequencies))))

    (t/is (= [{{:a 12, :b 42} 1
               {:a 12, :b 44} 1
               {:a 10, :b 42} 2}]
             (->> (tu/query-ra [:left-outer-join '{:conditions [{a c} {b d} (== c -1)]} left right]
                               {:preserve-pages? true})
                  (mapv frequencies))))))

(t/deftest test-full-outer-join
  (t/testing "missing on both sides"
    (t/is (= {:res [{{:a 12, :b 12, :c 0} 2, {:b 2, :c 1} 1}
                    {{:a 12, :b 12, :c 2} 2, {:a 100, :b 100, :c 3} 1}
                    {{:a 0} 1}]
              :types '{a #xt/type [:? :i64], b #xt/type [:? :i64], c #xt/type [:? :i64]}}
             (-> (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                               [::tu/pages
                                [[{:a 12}, {:a 0}]
                                 [{:a 12}, {:a 100}]]]
                               [::tu/pages
                                [[{:b 12, :c 0}, {:b 2, :c 1}]
                                 [{:b 12, :c 2}, {:b 100, :c 3}]]]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv frequencies)))))

    (t/is (= {:res [{{:a 12, :b 12, :c 0} 2, {:a 12, :b 12, :c 2} 2, {:b 2, :c 1} 1}
                    {{:a 100, :b 100, :c 3} 1}
                    {{:a 0} 1}]
              :types '{a #xt/type [:? :i64], b #xt/type [:? :i64], c #xt/type [:? :i64]}}
             (-> (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                               [::tu/pages
                                [[{:a 12}, {:a 0}]
                                 [{:a 12}, {:a 100}]]]
                               [::tu/pages
                                [[{:b 12, :c 0}, {:b 12, :c 2}, {:b 2, :c 1}]
                                 [{:b 100, :c 3}]]]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv frequencies))))))

  (t/testing "all matched"
    (t/is (= {:res [{{:a 12, :b 12, :c 0} 2, {:a 100, :b 100, :c 3} 1}
                    {{:a 12, :b 12, :c 2} 2}]
              :types '{a #xt/type [:? :i64], b #xt/type [:? :i64], c #xt/type [:? :i64]}}
             (-> (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                               [::tu/pages
                                [[{:a 12}]
                                 [{:a 12}, {:a 100}]]]
                               [::tu/pages
                                [[{:b 12, :c 0}, {:b 100, :c 3}]
                                 [{:b 12, :c 2}]]]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv frequencies)))))

    (t/is (= {:res [{{:a 12, :b 12, :c 0} 2, {:a 12, :b 12, :c 2} 2}
                    {{:a 100, :b 100, :c 3} 1}]
              :types '{a #xt/type [:? :i64], b #xt/type [:? :i64], c #xt/type [:? :i64]}}
             (-> (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                               [::tu/pages
                                [[{:a 12}]
                                 [{:a 12}, {:a 100}]]]
                               [::tu/pages
                                [[{:b 12, :c 0}, {:b 12, :c 2}]
                                 [{:b 100, :c 3}]]]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv frequencies))))))

  (t/testing "empty input"
    (t/is (= {:res [{{:a 0} 1, {:a 100} 1, {:a 12} 1}]
              :types '{a #xt/type [:? :i64], b #xt/type [:? :i64]}}
             (-> (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                               [::tu/pages
                                [[{:a 12}, {:a 0}]
                                 [{:a 100}]]]
                               [::tu/pages '{b #xt/type :i64} []]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv frequencies)))))

    (t/is (= {:res [{{:b 12} 1, {:b 2} 1}
                    {{:b 100} 1, {:b 0} 1}]
              :types '{a #xt/type [:? :i64], b #xt/type [:? :i64]}}
             (-> (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                               [::tu/pages '{a #xt/type :i64} []]
                               [::tu/pages
                                [[{:b 12}, {:b 2}]
                                 [{:b 100} {:b 0}]]]]
                              {:preserve-pages? true, :with-types? true})
                 (update :res (partial mapv frequencies)))))))

(t/deftest test-full-outer-join-empty-rhs-schema-5669
  (t/is (= [{:a 1}]
           (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                         [::tu/pages [[{:a 1}]]]
                         [::tu/pages '{} []]]))))

(t/deftest test-full-outer-equi-join-multi-col
  (->> "multi column full outer"
       (t/is (= [{{:a 12 :b 42 :c 12 :d 42 :e 0} 2
                  {:c 11 :d 42 :e 0} 1
                  {:c 12 :d 43 :e 0} 1}
                 {{:a 12 :b 42 :c 12 :d 42 :e 0} 4
                  {:a 12 :b 42 :c 12 :d 42 :e 1} 2}
                 {{:a 10 :b 42} 1
                  {:a 11 :b 44} 1}]
                (->> (tu/query-ra [:full-outer-join '{:conditions [{a c} {b d}]}
                                   [::tu/pages
                                    [[{:a 12, :b 42}
                                      {:a 12, :b 42}
                                      {:a 11, :b 44}
                                      {:a 10, :b 42}]]]
                                   [::tu/pages
                                    [[{:c 12, :d 42, :e 0}
                                      {:c 12, :d 43, :e 0}
                                      {:c 11, :d 42, :e 0}]
                                     [{:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 1}]]]]
                                  {:preserve-pages? true})
                     (mapv frequencies))))))

(t/deftest test-full-outer-join-theta
  (let [left [::tu/pages
              [[{:a 12, :b 42}
                {:a 12, :b 44}
                {:a 10, :b 42}
                {:a 10, :b 42}]]]
        right [::tu/pages
               [[{:c 12, :d 43}
                 {:c 11, :d 42}]]]]

    (t/is (= {{:a 12, :b 42, :c 12, :d 43} 1
              {:a 12, :b 44} 1
              {:a 10, :b 42} 2
              {:c 11, :d 42} 1}

             (->> (tu/query-ra [:full-outer-join '{:conditions [{a c} (not (== b 44))]} left right])
                  (frequencies))))

    (t/is (= {{:a 12, :b 42} 1
              {:a 12, :b 44} 1
              {:a 10, :b 42} 2
              {:c 12, :d 43} 1
              {:c 11, :d 42} 1}
             (->> (tu/query-ra [:full-outer-join '{:conditions [{a c} false]} left right])
                  (frequencies))))))

(t/deftest test-anti-equi-join
  (t/is (= {:res [{{:a 0} 2}]
            :types '{a #xt/type :i64}}
           (-> (tu/query-ra [:anti-join '{:conditions [{a b}]}
                             [::tu/pages
                              [[{:a 12}, {:a 0}, {:a 0}]
                               [{:a 100}]]]
                             [::tu/pages
                              [[{:b 12}, {:b 2}]
                               [{:b 100}]]]]
                            {:preserve-pages? true, :with-types? true})
               (update :res (partial mapv frequencies)))))

  (t/testing "empty input"
    (t/is (empty? (:res (tu/query-ra [:anti-join '{:conditions [{a b}]}
                                      [::tu/pages '{a #xt/type :i64} []]
                                      [::tu/pages
                                       [[{:b 12}, {:b 2}]
                                        [{:b 100}]]]]))))

    (t/is (= [#{{:a 12}, {:a 0}}
              #{{:a 100}}]
             (->> (tu/query-ra [:anti-join '{:conditions [{a b}]}
                                [::tu/pages
                                 [[{:a 12}, {:a 0}]
                                  [{:a 100}]]]
                                [::tu/pages '{b #xt/type :i64} []]]
                               {:preserve-pages? true})
                  (mapv set)))))

  (t/testing "nulls"
    (t/is (= [{}]
             (tu/query-ra [:anti-join '{:conditions [{a b}]}
                           [:table {:rows [{:a nil}]}]
                           [:table {:rows [{:b 12}, {:b 2}]}]])))

    (t/is (= []
             (tu/query-ra [:anti-join '{:conditions [{a b}]}
                           [:table {:rows [{:a 12}]}]
                           [:table {:rows [{:b 12}, {:b nil}]}]])))

    (t/is (= [{:a 4}]
             (tu/query-ra [:anti-join '{:conditions [{a b}]}
                           [:table {:rows [{:a 4}]}]
                           [:table {:rows [{:b 12}, {:b nil}]}]]))))

  (t/is (empty? (tu/query-ra [:anti-join '{:conditions [{a b}]}
                              [::tu/pages
                               [[{:a 12}, {:a 2}]
                                [{:a 100}]]]
                              [::tu/pages
                               [[{:b 12}, {:b 2}]
                                [{:b 100}]]]]))
        "empty output"))

(t/deftest test-anti-equi-join-multi-col
  (->> "multi column anti"
       (t/is (= [{{:a 10 :b 42} 1
                  {:a 11 :b 44} 1}]
                (->> (tu/query-ra [:anti-join '{:conditions [{a c} {b d}]}
                                   [::tu/pages
                                    [[{:a 12, :b 42}
                                      {:a 12, :b 42}
                                      {:a 11, :b 44}
                                      {:a 10, :b 42}]]]
                                   [::tu/pages
                                    [[{:c 12, :d 42, :e 0}
                                      {:c 12, :d 43, :e 0}
                                      {:c 11, :d 42, :e 0}]
                                     [{:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 0}
                                      {:c 12, :d 42, :e 1}]]]]
                                  {:preserve-pages? true})
                     (mapv frequencies))))))

(t/deftest test-anti-join-theta
  (let [left [::tu/pages
              [[{:a 12, :b 42}
                {:a 12, :b 44}
                {:a 10, :b 42}
                {:a 10, :b 42}]]]
        right [::tu/pages
               [[{:c 12, :d 43}
                 {:c 11, :d 42}]]]]

    (t/is (= {{:a 12, :b 44} 1
              {:a 10, :b 42} 2}

             (->> (tu/query-ra [:anti-join '{:conditions [{a c} (not (== b 44))]} left right])
                  (frequencies))))

    (t/is (= {{:a 12, :b 42} 1
              {:a 12, :b 44} 1
              {:a 10, :b 42} 2}
             (->> (tu/query-ra [:anti-join '{:conditions [{a c} false]} left right])
                  (frequencies))))))

(t/deftest test-anti-join-drops-a-row-only-for-a-passing-candidate
  (let [plan [:anti-join '{:conditions [{a c} (> b d)]}
              [::tu/pages [[{:a 1, :b 1} {:a 1, :b 2}]]]
              [::tu/pages [[{:c 1, :d 5} {:c 1, :d 1}]
                           [{:c 3, :d 3}]]]]
        expected [{:a 1, :b 1}]]
    (t/is (= expected (tu/query-ra plan)))

    (binding [join/*disk-join-threshold-rows* 1]
      (t/is (= expected (tu/query-ra plan)) "spilled"))))

(t/deftest test-spilled-join-pairs-every-probe-row-with-its-key
  (let [plan [:join '{:conditions [{a b}]}
              [::tu/pages (vec (partition-all 7 (for [a (range 60)] {:a a})))]
              [::tu/pages (vec (partition-all 5 (for [b (range 0 60 3)] {:b b})))]]
        expected (frequencies (for [k (range 0 60 3)] {:a k, :b k}))]
    (t/is (= expected (frequencies (tu/query-ra plan))))

    (binding [join/*disk-join-threshold-rows* 1]
      (t/is (= expected (frequencies (tu/query-ra plan))) "spilled"))))

(t/deftest test-spilled-outer-joins-yield-unmatched-build-rows-against-an-empty-probe-side
  (binding [join/*disk-join-threshold-rows* 1]
    (let [some-as [::tu/pages [[{:a 1} {:a 2}] [{:a 3}]]]
          no-as [::tu/pages '{a #xt/type :i64} []]
          some-bs [::tu/pages [[{:b 1} {:b 2}] [{:b 3}]]]
          no-bs [::tu/pages '{b #xt/type :i64} []]]
      (t/is (= (frequencies [{:a 1} {:a 2} {:a 3}])
               (frequencies (tu/query-ra [:full-outer-join '{:conditions [{a b}]} some-as no-bs]))))

      (t/is (= (frequencies [{:b 1} {:b 2} {:b 3}])
               (frequencies (tu/query-ra [:full-outer-join '{:conditions [{a b}]} no-as some-bs]))))

      (t/is (= (frequencies [{:a 1} {:a 2} {:a 3}])
               (frequencies (tu/query-ra [:left-outer-join '{:conditions [{a b}]} some-as no-bs])))))))

(t/deftest test-join-on-true
  (letfn [(run-join [left? right? theta-expr]
            (->> (tu/query-ra [:join {:conditions [theta-expr]}
                               [::tu/pages '{a #xt/type :i64}
                                (if left? [[{:a 12}, {:a 0}]] [])]
                               [::tu/pages '{b #xt/type :i64}
                                (if right? [[{:b 12}, {:b 2}]] [])]]
                              {:preserve-pages? true})
                 (mapv frequencies)))]
    (t/is (= []
             (run-join true false nil)))

    (t/is (= []
             (run-join true false true)))

    (t/is (= []
             (run-join true true false)))

    (t/is (= []
             (run-join true true nil)))

    (t/is (= [{{:a 12, :b 12} 1,
               {:a 12, :b 2} 1,
               {:a 0, :b 12} 1,
               {:a 0, :b 2} 1}]
             (run-join true true true)))))

(t/deftest test-loj-on-true
  (letfn [(run-loj [left? right? theta-expr]
            (->> (tu/query-ra [:left-outer-join {:conditions [theta-expr]}
                               [::tu/pages '{a #xt/type :i64}
                                (if left? [[{:a 12}, {:a 0}]] [])]
                               [::tu/pages '{b #xt/type :i64}
                                (if right? [[{:b 12}, {:b 2}]] [])]]
                              {:preserve-pages? true})
                 (mapv frequencies)))]
    (t/is (= [{{:a 12} 1,
               {:a 0} 1}]
             (run-loj true false nil)))

    (t/is (= [{{:a 12} 1,
               {:a 0} 1}]
             (run-loj true false true)))

    (t/is (= []
             (run-loj false true nil)))

    (t/is (= []
             (run-loj false true true)))

    (t/is (= [{{:a 12} 1,
               {:a 0} 1}]
             (run-loj true true false)))

    (t/is (= [{{:a 12} 1,
               {:a 0} 1}]
             (run-loj true true nil)))

    (t/is (= [{{:a 12, :b 12} 1,
               {:a 12, :b 2} 1,
               {:a 0, :b 12} 1,
               {:a 0, :b 2} 1}]
             (run-loj true true true)))))

(t/deftest test-foj-on-true
  (letfn [(run-foj [left? right? theta-expr]
            (->> (tu/query-ra [:full-outer-join {:conditions [theta-expr]}
                               [::tu/pages '{a #xt/type :i64}
                                (if left? [[{:a 12}, {:a 0}]] [])]
                               [::tu/pages '{b #xt/type :i64}
                                (if right? [[{:b 12}, {:b 2}]] [])]]
                              {:preserve-pages? true})
                 (mapv frequencies)))]
    (t/is (= [{{:a 12} 1,
               {:a 0} 1}]
             (run-foj true false nil)))

    (t/is (= [{{:a 12} 1,
               {:a 0} 1}]
             (run-foj true false true)))

    (t/is (= [{{:b 12} 1,
               {:b 2} 1}]
             (run-foj false true nil)))

    (t/is (= [{{:b 12} 1,
               {:b 2} 1}]
             (run-foj false true true)))

    (t/is (= [{{:b 12} 1,
               {:b 2} 1}
              {{:a 12} 1,
               {:a 0} 1}]
             (run-foj true true false)))

    (t/is (= [{{:b 12} 1,
               {:b 2} 1}
              {{:a 12} 1,
               {:a 0} 1}]
             (run-foj true true nil)))

    (t/is (= [{{:a 12, :b 12} 1,
               {:a 12, :b 2} 1,
               {:a 0, :b 12} 1,
               {:a 0, :b 2} 1}]
             (run-foj true true true)))))

(t/deftest test-semi-join-on-true
  (letfn [(run-semi [left? right? theta-expr]
            (->> (tu/query-ra [:semi-join {:conditions [theta-expr]}
                               [::tu/pages '{a #xt/type :i64}
                                (if left? [[{:a 12}, {:a 0}]] [])]

                               [::tu/pages '{b #xt/type :i64}
                                (if right? [[{:b 12}, {:b 2}]] [])]]
                              {:preserve-pages? true})
                 (mapv frequencies)))]
    (t/is (= [] (run-semi true false nil)))
    (t/is (= [] (run-semi true false true)))
    (t/is (= [] (run-semi false true nil)))
    (t/is (= [] (run-semi false true true)))
    (t/is (= [] (run-semi true true false)))

    (t/is (= [] (run-semi true true nil)))
    (t/is (= [{{:a 12} 1, {:a 0} 1}] (run-semi true true true)))))

(t/deftest test-anti-join-on-true
  (letfn [(run-anti [left? right? theta-expr]
            (->> (tu/query-ra [:anti-join {:conditions [theta-expr]}
                               [::tu/pages '{a #xt/type :i64}
                                (if left? [[{:a 12}, {:a 0}]] [])]
                               [::tu/pages '{b #xt/type :i64}
                                (if right? [[{:b 12}, {:b 2}]] [])]]
                              {:preserve-pages? true})
                 (mapv frequencies)))]
    (t/is (= [{{:a 12} 1, {:a 0} 1}] (run-anti true false nil)))
    (t/is (= [{{:a 12} 1, {:a 0} 1}] (run-anti true false true)))

    (t/is (= [] (run-anti false true nil)))
    (t/is (= [] (run-anti false true true)))

    (t/is (= [{{:a 12} 1, {:a 0} 1}] (run-anti true true false)))
    (t/is (= [{{:a 12} 1, {:a 0} 1}] (run-anti true true nil)))

    (t/is (= [] (run-anti true true true)))))

(t/deftest test-equi-join-expr
  (letfn [(test-equi-join [join-specs left-vals right-vals]
            (tu/query-ra [:join {:conditions join-specs}
                          [::tu/pages [left-vals]]
                          [::tu/pages [right-vals]]]
                         {}))]
    (t/is (= [{:a 42, :b 42}]
             (test-equi-join '[{(+ a 1) (+ b 1)}]
                             [{:a 42}] [{:b 42} {:b 43}])))

    (t/is (= []
             (test-equi-join '[{(+ a 1) (+ b 1)}]
                             [{:a 42}] [{:b 43} {:b 44}])))
    (t/testing "either side can be a plain column ref"
      (t/is (= [{:a 42, :b 43}] (test-equi-join '[{a (- b 1)}] [{:a 42}] [{:b 43} {:b 44}])))
      (t/is (= [{:a 42, :b 43}] (test-equi-join '[{(+ a 1) b}] [{:a 42}] [{:b 43} {:b 44}]))))))

(t/deftest test-single-join
  (t/is (= [{:x 0, :y 0, :z 0} {:x 0, :y 1, :z 0} {:x 1, :y 2, :z 1}]
           (tu/query-ra '[:single-join {:conditions [{x z}]}
                          [::tu/pages [[{:x 0, :y 0}, {:x 0, :y 1}, {:x 1, :y 2}]]]
                          [::tu/pages [[{:z 0}, {:z 1}]]]])))

  (t/is (thrown-with-msg? RuntimeException
                          #"cardinality violation"
                          (tu/query-ra '[:single-join {:conditions [{x y}]}
                                         [::tu/pages [[{:x 0}, {:x 0}, {:x 1}, {:x 2}]]]
                                         [::tu/pages [[{:y 0}, {:y 1}, {:y 1}]]]]))
        "throws on cardinality > 1")

  (t/testing "empty input"
    (t/is (= []
             (tu/query-ra '[:single-join {:conditions [{x y}]}
                            [::tu/pages {x #xt/type :i64} []]
                            [::tu/pages [[{:y 0}, {:y 1}, {:y 1}]]]])))

    (t/is (= [{:x 0}]
             (tu/query-ra '[:single-join {:conditions [{x y}]}
                            [::tu/pages [[{:x 0}]]]
                            [::tu/pages {y #xt/type :i64} []]])))))

(t/deftest test-equi-joins-dont-match-null-keys
  (let [left [:table {:rows [{:a nil, :l 0} {:a 1, :l 1}]}]
        right [:table {:rows [{:b nil, :r 0} {:b 1, :r 1}]}]
        bigger-left [:table {:rows [{:a nil, :l 0} {:a 1, :l 1} {:a 2, :l 2}]}]
        bigger-right [:table {:rows [{:b nil, :r 0} {:b 1, :r 1} {:b 2, :r 2}]}]
        check-joins (fn []
                      (t/is (= #{{:a 1, :l 1, :b 1, :r 1}}
                               (set (tu/query-ra [:join '{:conditions [{a b}]} left right]))))

                      (t/is (= #{{:l 0} {:a 1, :l 1, :b 1, :r 1} {:a 2, :l 2}}
                               (set (tu/query-ra [:left-outer-join '{:conditions [{a b}]} bigger-left right])))
                            "left-outer, built on the right")

                      (t/is (= #{{:l 0} {:a 1, :l 1, :b 1, :r 1}}
                               (set (tu/query-ra [:left-outer-join '{:conditions [{a b}]} left bigger-right])))
                            "left-outer, built on the left")

                      (t/is (= #{{:l 0} {:r 0} {:a 1, :l 1, :b 1, :r 1}}
                               (set (tu/query-ra [:full-outer-join '{:conditions [{a b}]} left right]))))

                      (t/is (= #{{:l 0} {:a 1, :l 1, :b 1, :r 1}}
                               (set (tu/query-ra [:single-join '{:conditions [{a b}]} left right])))))]
    (check-joins)

    (t/testing "spilled"
      (binding [join/*disk-join-threshold-rows* 1]
        (check-joins)))))

(t/deftest test-hash-colliding-keys-join-only-their-own-rows
  (let [k1 1.0, k2 2.000001665485393]
    (with-open [rel (Relation/openFromRows tu/*allocator* [{:k k1} {:k k2}])
                hashes (IntVector/open tu/*allocator* false 0)
                scratch (IntVector/open tu/*allocator* false 0)]
      (.hashTo (.hasher IndexHasher/Companion rel ["k"]) hashes scratch tu/*allocator*)
      (t/is (= (.getInt hashes 0) (.getInt hashes 1)) "the keys share a hash, so a build side holding both holds them in one bucket"))

    (let [xs [:table {:rows [{:a k1, :l 0} {:a k2, :l 1}]}]
          ys [:table {:rows [{:b k1, :r 0} {:b 5.0, :r 1} {:b 6.0, :r 2}]}]
          matched {:a k1, :l 0, :b k1, :r 0}
          check-joins (fn []
                        (t/is (= #{matched}
                                 (set (tu/query-ra [:join '{:conditions [{a b}]} xs ys])))
                              "inner")

                        (t/is (= #{matched {:a k2, :l 1}}
                                 (set (tu/query-ra [:left-outer-join '{:conditions [{a b}]} xs ys])))
                              "left-outer, xs on the left")

                        (t/is (= #{matched {:b 5.0, :r 1} {:b 6.0, :r 2}}
                                 (set (tu/query-ra [:left-outer-join '{:conditions [{b a}]} ys xs])))
                              "left-outer, xs on the right")

                        (t/is (= #{matched {:a k2, :l 1} {:b 5.0, :r 1} {:b 6.0, :r 2}}
                                 (set (tu/query-ra [:full-outer-join '{:conditions [{a b}]} xs ys])))
                              "full-outer")

                        (t/is (= #{matched {:b 5.0, :r 1} {:b 6.0, :r 2}}
                                 (set (tu/query-ra [:single-join '{:conditions [{b a}]} ys xs])))
                              "single: one match, not a cardinality violation")

                        (t/is (= #{matched {:a k2, :l 1}}
                                 (set (tu/query-ra [:single-join '{:conditions [{a b}]} xs ys])))
                              "single, k2 sharing a hash with k1 but matching nothing")

                        (t/is (= #{{:b k1, :r 0, :m true} {:b 5.0, :r 1, :m false} {:b 6.0, :r 2, :m false}}
                                 (set (tu/query-ra [:mark-join '{:conditions [{b a}], :mark-spec {m [true]}} ys xs])))
                              "mark"))]
      (check-joins)

      (t/testing "spilled"
        (binding [join/*disk-join-threshold-rows* 1]
          (check-joins))))))

(t/deftest test-mega-join
  (t/is (= [{:x1 1, :x2 1, :x4 3, :x3 1}]
           (tu/query-ra
            '[:mega-join
              {:conditions [{x1 x2}
                            (> (+ x1 10) (+ (+ x3 2) x4))
                            {x1 x3}]}
              [[::tu/pages [[{:x1 1}]]]
               [::tu/pages [[{:x2 1}]]]
               [::tu/pages [[{:x3 1 :x4 3}]]]]])))

  (t/testing "disconnected relations/sub-graphs"
    (t/is (= [{:x1 1, :x2 1, :x4 3, :x3 1, :x5 5, :x6 10, :x7 10, :x8 8}]
             (tu/query-ra
              '[:mega-join
                {:conditions [{x1 x2}
                              (> (+ x1 10) (+ (+ x3 2) x4))
                              {x1 x3}
                              {x6 x7}]}
                [[::tu/pages [[{:x1 1}]]]
                 [::tu/pages [[{:x2 1}]]]
                 [::tu/pages [[{:x3 1 :x4 3}]]]
                 [::tu/pages [[{:x5 5}]]]
                 [::tu/pages [[{:x6 10}]]]
                 [::tu/pages [[{:x7 10}]]]
                 [::tu/pages [[{:x8 8}]]]]]))))

  (t/testing "params"
    (t/is (= [{:x1 1, :x2 1, :x4 3, :x3 1, :x5 2}]
             (tu/query-ra
              '[:apply {:mode :cross-join, :columns {x5 ?x2}}
                [::tu/pages [[{:x5 2}]]]
                [:mega-join
                 {:conditions [{x1 (- ?x2 1)}
                               (> (+ x1 10) (+ (+ x3 2) x4))
                               {x1 x3}]}
                 [[::tu/pages [[{:x1 1}]]]
                  [::tu/pages [[{:x2 1}]]]
                  [::tu/pages [[{:x3 1 :x4 3}]]]]]])))

    (t/is (= [{:baz 10, :bar 1}]
             (tu/query-ra
              '[:mega-join
                {:conditions [{bar (- ?foo 0)}]}
                [[:table {:rows [{:bar 1}]}]
                 [:table {:rows [{:baz 10}]}]]]
              {:args {:foo 1}}))))

  (t/testing "empty input"
    (t/is (= []
             (tu/query-ra
              '[:mega-join
                {:conditions [{x1 x2}
                              (> (+ x1 10) (+ (+ x3 2) x4))
                              {x1 x3}]}
                [[::tu/pages {x1 #xt/type :i64} []]
                 [::tu/pages [[{:x2 1}]]]
                 [::tu/pages [[{:x3 1 :x4 3}]]]]]))))

  (t/testing "symbol to symbol equi joins do not require columns to begin with x"
    (t/is (= [{:person 1, :bar "woo", :name 1, :foo 1}
              {:person 1, :bar "yay", :name 1, :foo 1}]
             (tu/query-ra
              '[:mega-join
                {:conditions [{name person}
                              {person foo}]}
                [[:table {:rows [{:name 1}]}]
                 [:table {:rows [{:person 1}]}]
                 [:table {:rows [{:foo 1 :bar "woo"}
                                 {:foo 1 :bar "yay"}]}]]])))

    (t/testing "Unused join conditions are added as conditions to the outermost join"
      ;;currently mega-join starts with the smallest (in terms of row count) relation
      ;;and will only add connected relations to that sub-graph. In this case we would
      ;;need to cross join the first 2 tables before joining the third.
      ;;
      ;;Instead we produce unconnected subgraphs (in this case 3) and then add the
      ;;join conditions to the outermost join.
      (t/is (= '[[0] [1] ([:pred-expr (== (+ name person) foo)]) [2]]
               (:join-order
                (lp/emit-expr
                 (s/conform ::lp/logical-plan
                            '[:mega-join
                              {:conditions [(== (+ name person) foo)]}
                              [[:table {:rows [{:name 1}]}]
                               [:table {:rows [{:person 1}]}]
                               [:table {:rows [{:foo 2 :bar "woo"}
                                               {:foo 1 :bar "yay"}]}]]])
                 {}))))

      (t/is (= [{:person 1, :bar "woo", :name 1, :foo 2}]
               (tu/query-ra
                '[:mega-join
                  {:conditions [(== (+ name person) foo)]}
                  [[:table {:rows [{:name 1}]}]
                   [:table {:rows [{:person 1}]}]
                   [:table {:rows [{:foo 2 :bar "woo"}
                                   {:foo 1 :bar "yay"}]}]]]))))))

(t/deftest test-adjust-to-equi-condition
  (t/is
   (= '[:equi-condition {t0_n t1_n}]
      (join/adjust-to-equi-condition
       '{:cols #{t1_n t0_n},
         :condition [:pred-expr (== t1_n t0_n)],
         :condition-id 0,
         :cols-from-current-rel #{t0_n},
         :other-cols #{t1_n},
         :all-cols-present? true}))))

(deftest test-mega-join-join-order
  (t/is
   (=
    '[[2 [[:equi-condition {foo bar}]]
       3 [[:equi-condition {foo baz}]]
       0 [[:equi-condition {bar biff}]]
       1]]
    (:join-order
     (lp/emit-expr
      '{:op :mega-join,
        :opts {:conditions
               [[:equi-condition {bar biff}]
                [:equi-condition {foo baz}]
                [:equi-condition {foo bar}]]},
        :relations
        [{:op ::tu/pages,
          :stats {:row-count 3}
          :pages [[{:baz 1}]]}
         {:op ::tu/pages,
          :stats nil
          :pages [[{:biff 1}]]}
         {:op ::tu/pages,
          :stats {:row-count 1}
          :pages [[{:foo 1}]]}
         {:op ::tu/pages,
          :stats {:row-count 2}
          :pages [[{:bar 1}]]}]}
      {}))))

  (t/testing "disconnected-sub-graphs"
    (t/is
     (=
      '[[1 [[:equi-condition {foo baz}]] 0] [2]]
      (:join-order
       (lp/emit-expr
        '{:op :mega-join,
          :opts {:conditions
                 [[:equi-condition {foo baz}]]},
          :relations
          [{:op ::tu/pages,
            :stats {:row-count 3}
            :pages [[{:baz 1}]]}
           {:op ::tu/pages,
            :stats {:row-count 1}
            :pages [[{:foo 1}]]}
           {:op ::tu/pages,
            :stats {:row-count 2}
            :pages [[{:bar 1}]]}]}
        {}))))))

(t/deftest can-join-on-lists-491
  (t/is (= [{:id [1 2], :foo 0, :bar 5}]
           (tu/query-ra
            '[:join {:conditions [{id id}]}
              [::tu/pages [[{:id [1 2], :foo 0}
                            {:id [1 3], :foo 1}]]]
              [::tu/pages [[{:id [1 2], :bar 5}]]]]))))

(t/deftest can-join-on-structs-491
  (t/is (= [{:id {:a 1, :b 2}, :foo 0, :bar 5}]
           (tu/query-ra
            '[:join {:conditions [{id id}]}
              [::tu/pages [[{:id {:a 1, :b 2}, :foo 0}
                            {:id {:a 1, :b 3}, :foo 1}]]]
              [::tu/pages [[{:id {:a 1, :b 2}, :bar 5}]]]]))))

(t/deftest test-non-joining-join-conditions
  (t/testing "non joining join conditions are added at the earliest possible point"
    (let [plan '[:mega-join
                 {:conditions [(== a b) (== b 1)]}
                 [[:table {:rows [{:a 1}]}]
                  [:table {:rows [{:b 1}]}]]]]
      (t/is (= '[[0 [[:equi-condition {a b}] [:pred-expr (== b 1)]] 1]]
               (:join-order (lp/emit-expr (s/conform ::lp/logical-plan plan) {}))))
      (t/is (= [{:a 1, :b 1}] (tu/query-ra plan))))))

(t/deftest test-join-equi-literal
  ;;FIXME expr->columns doesn't handle scalar literals in equi-join syntax
  #_(t/is (= [{:bar 5, :id 4, :foo 0}]
             (tu/query-ra
              '[:mega-join {:conditions [{id 4}]}
                [[::tu/pages [[{:id 4, :foo 0}]]]
                 [::tu/pages [[{:bar 5}]]]]]))))

(t/deftest test-row-table-mega-join-order
  (t/testing "row table mega-join order"
    (let [plan '[:mega-join
                 {:conditions [{bar biff} {foo baz} {foo bar}]}
                 [[:table {:rows [{:baz 1} {:baz 2} {:baz 2}]}]
                  [:table {:rows [{:biff 1} {:biff 2} {:biff 3} {:biff 4}]}]
                  [:table {:rows [{:foo 1}]}]
                  [:table {:rows [{:bar 1} {:bar 2}]}]]]]
      (t/is (= '[[2 [[:equi-condition {foo bar}]]
                  3 [[:equi-condition {foo baz}]]
                  0 [[:equi-condition {bar biff}]]
                  1]]
               (:join-order (lp/emit-expr (s/conform ::lp/logical-plan plan) {})))))))

(t/deftest full-outer-join-with-polymorphic-types
  (t/testing "polymorphic types on both sides - all matching"
    (t/is (= {:res [[{:a 1 :b 1} {:a "2" :b "2"}]],
              :types
              '{a #xt/type #{:utf8 :i64 :null}
                b #xt/type #{:utf8 :i64 :null}}}
             (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                           [::tu/pages
                            [[{:a 1}, {:a "2"}]]]
                           [::tu/pages
                            [[{:b 1}, {:b "2"}]]]]
                          {:preserve-pages? true, :with-types? true}))))

  (t/testing "polymorphic types on both sides - some unmatching"
    (t/is (= {:res [[{:b 1, :a 1} {:b "3"}] [{:a "2"}]],
              :types
              '{a #xt/type #{:utf8 :i64 :null}
                b #xt/type #{:utf8 :i64 :null}}}
             (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                           [::tu/pages
                            [[{:a 1}, {:a "2"}]]]
                           [::tu/pages
                            [[{:b 1}, {:b "3"}]]]]
                          {:preserve-pages? true, :with-types? true}))))

  (t/testing "polymorphic types on both sides - all unmatching"
    (t/is (= {:res [[{:b 3} {:b "4"}] [{:a 1} {:a "2"}]],
              :types
              '{a #xt/type #{:utf8 :i64 :null}
                b #xt/type #{:utf8 :i64 :null}}}
             (tu/query-ra [:full-outer-join '{:conditions [{a b}]}
                           [::tu/pages
                            [[{:a 1}, {:a "2"}]]]
                           [::tu/pages
                            [[{:b 3}, {:b "4"}]]]]
                          {:preserve-pages? true, :with-types? true})))))

(t/deftest test-determine-build-side
  (t/is (= :left (join/determine-build-side {:stats {:row-count 1}} {:stats {:row-count 10}} :right))
        "left side has fewer rows")

  (t/is (= :right (join/determine-build-side {:stats {:row-count 10}} {:stats {:row-count 1}} :left))
        "right side has fewer rows")

  (t/is (= :right (join/determine-build-side {:stats {:row-count 5}} {:stats {:row-count 5}} :right))
        "both sides equal, fallback to default")

  (t/is (= :left (join/determine-build-side {:stats {:row-count 5}} {:stats nil} :right))
        "right side missing stats")

  (t/is (= :right (join/determine-build-side {:stats nil} {:stats {:row-count 5}} :left))
        "left side missing stats")

  (t/is (= :left (join/determine-build-side {:stats nil} {:stats nil} :left))
        "both sides missing stats, fallback to default"))

(t/deftest test-determine-build-side-with-emitted-relations
  (let [smaller-table (lp/emit-expr (s/conform ::lp/logical-plan [:table {:rows [{:baz 1} {:baz 2} {:baz 2}]}]) {})
        bigger-table (lp/emit-expr (s/conform ::lp/logical-plan [:table {:rows [{:biff 1} {:biff 2}]}]) {})]

    (t/is (= :left
             (join/determine-build-side bigger-table smaller-table :right))
          "right side has fewer rows - build right")

    (t/is (= :right
             (join/determine-build-side smaller-table bigger-table :left))
          "left side has fewer rows - build left")

    (t/is (= :right
             (join/determine-build-side smaller-table smaller-table :right))
          "equal row count - fallback to default")))

(t/deftest test-left-side-built-left-outer-join
  (t/is (= [{:a 1, :b 1, :c 1} {:a 2, :b 2, :c 1} {:a 2, :b 2, :c 2}]
           (tu/query-ra
            '[:left-outer-join {:conditions [{a b}]}
              [:table {:rows [{:a 1} {:a 2}]}]
              [:table {:rows [{:b 1 :c 1} {:b 2 :c 1} {:b 2 :c 2}]}]]))
        "left side built LOJ with all matched rows")

  (t/is (= [{:a 1, :b 1, :c 1} {:a 2, :b 2, :c 1}]
           (tu/query-ra
            '[:left-outer-join {:conditions [{a b}]}
              [:table {:rows [{:a 1} {:a 2}]}]
              [:table {:rows [{:b 1 :c 1} {:b 2 :c 1} {:b 3 :c 1}]}]]))
        "left side built LOJ with some unmatched rows")

  (t/is (= [{:a 1} {:a 2}]
           (tu/query-ra
            '[:left-outer-join {:conditions [{a b}]}
              [:table {:rows [{:a 1} {:a 2}]}]
              [:table {:rows [{:b 3} {:b 4} {:b 5}]}]]))
        "left side built LOJ with all unmatched rows")

  (t/is (= (tu/query-ra '[:left-outer-join {:conditions [{a b}]}
                          [:table {:rows [{:a 1} {:a 2}]}]
                          [:table {:rows [{:b 1} {:b 3} {:b 4}]}]])
           (tu/query-ra '[:left-outer-join {:conditions [{a b}]}
                          [:table {:rows [{:a 1} {:a 2}]}]
                          [:table {:rows [{:b 1}]}]]))
        "left side built LOJ should return same results as right built LOJ (with right side having mostly unmatched rows)")

  (t/is (= #{{:a 1, :b 5, :c 1, :d 3} {:a 1, :b 1}}
           (set (tu/query-ra '[:left-outer-join {:conditions [{a c} (> b d)]}
                               [:table {:rows [{:a 1, :b 1} {:a 1, :b 5}]}]
                               [:table {:rows [{:c 1, :d 3} {:c 7, :d 0} {:c 8, :d 0}]}]])))
        "left side built LOJ keeps a build row whose key matched but whose theta failed"))

(deftest ^:integration test-on-disk-joining
  (binding [join/*disk-join-threshold-rows* 10000]
    (with-open [node (xtn/start-node)
                conn (jdbc/get-connection node)]
      ;; fizzbuzz ... sort of
      (let [ids (range 100000)
            fizzes (into #{} (remove #(zero? (mod % 300))) ids)
            buzzes (into #{} (remove #(zero? (mod % 500))) ids)
            count-f (count fizzes)
            count-b (count buzzes)
            f-and-b (count (set/intersection fizzes buzzes))
            f-minus-b (count (set/difference fizzes buzzes))
            b-minus-f (count (set/difference buzzes fizzes))
            f-or-b (count (set/union fizzes buzzes))]

        (doseq [batch (partition-all 1000 ids)
                :let [docs (for [id batch]
                             {:xt/id id})]]
          (xt/submit-tx conn
                        [(into [:put-docs :foo]
                               (remove #(zero? (mod (:xt/id %) 300)))
                               docs)
                         (into [:put-docs :bar]
                               (remove #(zero? (mod (:xt/id %) 500)))
                               docs)]))

        (t/testing "inner"
          (let [join (set (tu/query-ra '[:join {:conditions [{foo bar}]}
                                         [:project {:projections [{foo _id}]}
                                          [:scan {:db-name "xtdb", :table #xt/table foo, :columns [_id]}]]
                                         [:project {:projections [{bar _id}]}
                                          [:scan {:db-name "xtdb", :table #xt/table bar, :columns [_id]}]]]
                                       {:node node}))]
            (t/is (= f-and-b (count join)))

            (t/is (true? (contains? join {:foo 99999, :bar 99999})))
            (t/is (false? (contains? join {:foo 99900, :bar 99900})))
            (t/is (false? (contains? join {:foo 99500, :bar 99500})))))

        (t/testing "LOJ"
          (let [loj (set (tu/query-ra '[:left-outer-join {:conditions [{foo bar}]}
                                        [:project {:projections [{foo _id}]}
                                         [:scan {:db-name "xtdb", :table #xt/table foo, :columns [_id]}]]
                                        [:project {:projections [{bar _id}]}
                                         [:scan {:db-name "xtdb", :table #xt/table bar, :columns [_id]}]]]
                                      {:node node}))
                foos (into #{} (map :foo) loj)
                bars (into #{} (map :bar) loj)]
            (t/is (= count-f (count loj)))
            (t/is (= count-f (count foos)))
            (t/is (= (inc f-and-b) (count bars)))
            (t/is (true? (contains? bars nil)))

            (t/is (= f-minus-b (count (remove :bar loj))))
            (t/is (true? (contains? loj {:foo 99999, :bar 99999})))
            (t/is (true? (contains? loj {:foo 99500})))))

        (t/testing "LOJ flipped"
          (let [loj (set (tu/query-ra '[:left-outer-join {:conditions [{bar foo}]}
                                        [:project {:projections [{bar _id}]}
                                         [:scan {:db-name "xtdb", :table #xt/table bar, :columns [_id]}]]
                                        [:project {:projections [{foo _id}]}
                                         [:scan {:db-name "xtdb", :table #xt/table foo, :columns [_id]}]]]
                                      {:node node}))
                foos (into #{} (map :foo) loj)
                bars (into #{} (map :bar) loj)]
            (t/is (= count-b (count loj)))
            (t/is (= (inc f-and-b) (count foos))) ; plus nil
            (t/is (= count-b (count bars)))
            (t/is (true? (contains? foos nil)))

            (t/is (= b-minus-f (count (remove :foo loj))))
            (t/is (true? (contains? loj {:foo 99999, :bar 99999})))
            (t/is (true? (contains? loj {:bar 99300})))))

        (t/testing "FOJ"
          (let [foj (set (tu/query-ra '[:full-outer-join {:conditions [{foo bar}]}
                                        [:project {:projections [{foo _id}]}
                                         [:scan {:db-name "xtdb", :table #xt/table foo, :columns [_id]}]]
                                        [:project {:projections [{bar _id}]}
                                         [:scan {:db-name "xtdb", :table #xt/table bar, :columns [_id]}]]]
                                      {:node node}))
                foos (into #{} (map :foo) foj)
                bars (into #{} (map :bar) foj)]
            (t/is (= f-or-b (count foj)))
            (t/is (= (inc count-f) (count foos))) ; original plus nil
            (t/is (= (inc count-b) (count bars))) ; original plus nil
            (t/is (true? (contains? foos nil)))
            (t/is (true? (contains? bars nil)))

            (t/is (= b-minus-f (count (remove :foo foj))))
            (t/is (= f-minus-b (count (remove :bar foj))))
            (t/is (true? (contains? foj {:foo 99999, :bar 99999})))
            (t/is (true? (contains? foj {:bar 99300})))
            (t/is (true? (contains? foj {:foo 99500})))

            (t/is (false? (contains? foj {:foo 1500, :bar 1500})))
            (t/is (false? (contains? foj {:foo 1500})))
            (t/is (false? (contains? foj {:bar 1500})))))))))

(t/deftest multi-iid-selector-test
  (util/with-open [node (xtn/start-node)]
    (let [[id1 id2 id3 id4] [#uuid "863f65e6-4f36-41ca-a4bf-21f4d3b77720"
                             #uuid "55db83c1-b4f6-4cf1-9e2c-d00dda241059"
                             #uuid "0eacd26e-6378-49d1-b21f-d9f55ca4e9cd"
                             #uuid "b55725fc-80e8-4f05-8561-d04df3245783"]]
      (xt/execute-tx node [[:put-docs :foo
                            {:xt/id id1, :a 1}
                            {:xt/id id2, :a 2}
                            {:xt/id id3, :a 3}]
                           [:put-docs :bar
                            {:xt/id id1, :b 1}
                            {:xt/id id2, :b 2}
                            {:xt/id id4, :b 4}]])

      (t/is (= [{:foo id1, :bar id1, :a 1, :b 1} {:foo id2, :bar id2, :a 2, :b 2}]
               (tu/query-ra '[:sort {:order-specs [[a]]}
                              [:join {:conditions [{foo bar}]}
                               [:project {:projections [{foo _id} a]}
                                [:scan {:db-name "xtdb", :table #xt/table foo, :columns [_id a]}]]
                               [:project {:projections [{bar _id} b]}
                                [:scan {:db-name "xtdb", :table #xt/table bar, :columns [_id b]}]]]]
                            {:node node}))))))

;; Regression test for #5153 fix: semi-join IID pushdown for UUID columns
;; The bug was that VectorType was being compared against ArrowType (#xt.arrow/type vs #xt/type),
;; which never matched, so IID pushdown was disabled for all UUID _id lookups.
(t/deftest semi-join-uuid-iid-pushdown-test
  (util/with-open [node (xtn/start-node)]
    (let [doc-count 1000
          ids (repeatedly doc-count random-uuid)
          lookup-ids (take 3 ids)]

      (xt/execute-tx node [(into [:put-docs :docs]
                                 (map-indexed (fn [i id] {:xt/id id :idx i}) ids))])

      (let [result (xt/q node
                         (into ["EXPLAIN ANALYZE SELECT d._id, d.idx FROM docs d WHERE d._id IN (?, ?, ?)"]
                               lookup-ids))
            scan-op (->> result (filter #(= (:op %) :scan)) first)]

        (t/is (some? scan-op) "should have a scan operator")

        ;; With IID pushdown working, scan-row-count should match the number of IDs in the IN clause
        ;; Without pushdown (the bug), it would scan all 1000 rows
        (t/is (= 3 (:row-count scan-op))
              (format "scan should only read %d rows with IID pushdown, not full table scan (got %d)"
                      (count lookup-ids) (:row-count scan-op)))))))

(t/deftest non-uuid-id-iid-pushdown-test
  (doseq [id-type [:string :integer]
          :let [ids (case id-type
                      :string (mapv #(str "id-" %) (range 1000))
                      :integer (vec (range 1000)))
                lookup-ids (take 3 ids)]]
    (t/testing (str "IID pushdown with " (name id-type) " _id")
      (util/with-open [node (xtn/start-node)]
        (xt/execute-tx node [(into [:put-docs :docs]
                                   (map-indexed (fn [i id] {:xt/id id :idx i}) ids))])

        (let [result (xt/q node
                           (into ["EXPLAIN ANALYZE SELECT d._id, d.idx FROM docs d WHERE d._id IN (?, ?, ?)"]
                                 lookup-ids))
              scan-op (->> result (filter #(= (:op %) :scan)) first)]

          (t/is (some? scan-op) "should have a scan operator")

          (t/is (= 3 (:row-count scan-op))
                (format "scan should only read 3 rows with IID pushdown for %s _id, not full table scan (got %d)"
                        (name id-type) (:row-count scan-op))))))))

(t/deftest pushdown-bloom-holds-every-build-row-bloom-positions
  (with-open [rel (Relation/openFromRows tu/*allocator*
                                         [{:k 1, :s "foo"}
                                          {:k "two", :s nil}
                                          {:k :three, :s "bar"}
                                          {:k nil, :s "foo"}
                                          {:k 1.5, :s "baz"}
                                          {:k #uuid "7f3a3c1e-6b0b-4c43-9a43-4a1d3c8e2b10", :s "qux"}])
              build-side (join/->build-side tu/*allocator*
                                            {:vec-types (update-vals (.getCols rel) #(.getType ^VectorReader %))
                                             :key-col-names ['k 's]
                                             :with-nil-row? true})]
    (.append build-side rel)
    (.end build-side)

    (let [blooms [(MutableRoaringBitmap.) (MutableRoaringBitmap.)]
          build-rel (.getDataRel build-side)]
      (#'join/build-pushdowns tu/*allocator* build-side blooms [nil nil])

      (doseq [[col-name bloom] (map vector ["k" "s"] blooms)
              :let [col (.vectorFor build-rel col-name)]]
        (t/is (= (MutableRoaringBitmap/bitmapOf (BloomUtils/bloomPositions col tu/*allocator* nil))
                 bloom)
              col-name)))))

(t/deftest joining-id-to-a-non-id-typed-column-returns-rows-in-either-order-5999
  (util/with-open [node (xtn/start-node)]
    (xt/execute-tx node ["INSERT INTO docs RECORDS {_id: 7, name: 'seven'}"
                         "INSERT INTO nums RECORDS {_id: 1, val: 7.0}"])

    (doseq [q ["SELECT d.name FROM docs d JOIN nums n ON d._id = n.val"
               "SELECT d.name FROM nums n JOIN docs d ON d._id = n.val"
               "SELECT d.name FROM docs d JOIN nums n ON n.val = d._id"
               "SELECT d.name FROM docs d, nums n WHERE d._id = n.val"
               "SELECT d.name FROM docs d WHERE d._id IN (SELECT val FROM nums)"
               "SELECT d.name FROM nums n LEFT JOIN docs d ON d._id = n.val"
               "SELECT d.name FROM docs d LEFT JOIN nums n ON d._id = n.val"]]
      (t/is (= [{:name "seven"}] (xt/q node q)) q))

    (t/is (= [{:name "seven"}]
             (xt/q node "SELECT d.name FROM docs d, nums n WHERE d._id = n.val AND n.val = 7.0"))
          "a build side mixing a valid ID with a double still finds the row")))

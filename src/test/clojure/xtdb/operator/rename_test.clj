(ns xtdb.operator.rename-test
  (:require [clojure.test :as t]
            [xtdb.test-util :as tu]))

(t/use-fixtures :each tu/with-allocator)

(t/deftest test-rename
  (let [batches-expr [::tu/pages
                      [[{:a 12, :b 10}, {:a 0, :b 15}]
                       [{:a 100, :b 83}]]]]
    (t/is (= {:types '{r/a #xt/type :i64, r/b #xt/type :i64}
              :res [[{:r/a 12, :r/b 10}, {:r/a 0, :r/b 15}]
                    [{:r/a 100, :r/b 83}]]}
             (tu/query-ra [:rename '{:prefix r}
                           batches-expr]
                          {:preserve-pages? true
                           :with-types? true
                           :key-fn :snake-case-keyword})))))

(t/deftest test-rename-takes-only-a-prefix
  (let [batches-expr [::tu/pages [[{:a 12, :b 10}]]]]
    (t/is (anomalous? [:incorrect :xtdb.query/invalid-query-plan]
                      (tu/query-ra [:rename '{:columns {a c}} batches-expr]))
          "a column map without a prefix")

    (t/is (anomalous? [:incorrect :xtdb.query/invalid-query-plan]
                      (tu/query-ra [:rename '{} batches-expr]))
          "no options")

    (t/is (anomalous? [:incorrect :xtdb.query/invalid-query-plan]
                      (tu/query-ra [:rename '{:prefix r, :columns {a c}} batches-expr]))
          "a column map alongside a prefix")))

(t/deftest test-renamed-columns-keep-their-names-through-selection-and-slicing
  (let [batches-expr [::tu/pages
                      [[{:a 12, :b 10}, {:a 0, :b 15}]
                       [{:a 100, :b 83}]]]]
    (t/is (= [{:r/a 12, :r/b 10} {:r/a 100, :r/b 83}]
             (tu/query-ra [:select '{:conjuncts [(> r/a 5)]}
                           [:rename '{:prefix r} batches-expr]]
                          {:key-fn :snake-case-keyword}))
          "a selection")

    (t/is (= [{:r/a 0, :r/b 15}]
             (tu/query-ra [:sort '{:skip 1, :limit 1}
                           [:rename '{:prefix r} batches-expr]]
                          {:key-fn :snake-case-keyword}))
          "a slice")

    (t/is (= [{:c 0} {:c 100}]
             (tu/query-ra [:sort '{:skip 1}
                           [:project '{:projections [{c a}]} batches-expr]]))
          "a slice of a projected rename")

    (t/is (= [{:r/a 100, :r/b 83} {:r/a 12, :r/b 10} {:r/a 0, :r/b 15}]
             (tu/query-ra [:sort '{:order-specs [[r/a {:direction :desc}]]}
                           [:rename '{:prefix r} batches-expr]]
                          {:key-fn :snake-case-keyword}))
          "a sort")))

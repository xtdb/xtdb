(ns xtdb.operator.select-test
  (:require [clojure.test :as t :refer [deftest]]
            [xtdb.test-util :as tu]))

(t/use-fixtures :each tu/with-allocator)

(t/deftest test-select
  (t/is (= [[{:a 12, :b 10}]
            [{:a 100, :b 83}]]
           (tu/query-ra [:select {:conjuncts ['(> a b)]}
                         [::tu/pages
                          [[{:a 12, :b 10}
                            {:a 0, :b 15}]
                           [{:a 100, :b 83}]
                           [{:a 83, :b 100}]]]]
                        {:preserve-pages? true})))

  (t/testing "param"
    (t/is (= [[{:a 100, :b 83}]
              [{:a 83, :b 100}]]
             (tu/query-ra [:select {:conjuncts ['(> a ?b)]}
                           [::tu/pages
                            [[{:a 12, :b 10}
                              {:a 0, :b 15}]
                             [{:a 100, :b 83}]
                             [{:a 83, :b 100}]]]]
                          {:args {:b 50}
                           :preserve-pages? true})))))

(deftest test-no-column-relation
  (t/is (= [{}]
           (tu/query-ra '[:select {:conjuncts [true]}
                          [:table {:rows [{}]}]])))
  (t/is (= []
           (tu/query-ra
            '[:select {:conjuncts [false]}
              [:table {:rows [{}]}]])))

  (t/is (= [{} {} {}]
           (tu/query-ra '[:select {:conjuncts [(== ?ap_n 2)]}
                          [:table {:rows [{} {} {}]}]]
                        {:args {:ap-n 2}}))))

(deftest test-select-null-predicate-is-unselected
  (t/is (= [{:a 1, :b 0} {:a 4, :b 2}]
           (tu/query-ra [:select {:conjuncts ['(> a b)]}
                         [::tu/pages
                          [[{:a 1, :b 0}
                            {:a nil, :b 1}
                            {:a 3, :b nil}
                            {:a 4, :b 2}
                            {:a 0, :b 5}]]]]))))

(deftest test-select-across-word-boundaries
  (let [selected #{0 62 63 64 65 127 128 191 199}
        rows (for [a (range 200)] {:a a, :sel (contains? selected a)})]
    (t/is (= (filter :sel rows)
             (tu/query-ra [:select {:conjuncts ['sel]}
                           [::tu/pages [rows]]])))))

(deftest test-stacked-selects
  (let [rows (for [a (range 200)] {:a a, :b (* 2 a), :sixth (zero? (mod a 6))})]
    (t/is (= (filter (fn [{:keys [a b sixth]}] (and (< b 300) sixth (> a 20))) rows)
             (tu/query-ra [:select '{:conjuncts [(> a 20)]}
                           [:select '{:conjuncts [sixth]}
                            [:select '{:conjuncts [(< b 300)]}
                             [::tu/pages [rows]]]]])))))

(deftest test-select-applies-every-conjunct
  (let [rows (for [a (range 200)] {:a a, :b (* 2 a), :s (if (even? a) "even" "odd"), :sixth (zero? (mod a 6))})]
    (t/is (= (filter (fn [{:keys [a b s sixth]}] (and (< b 300) sixth (> a 20) (= s "even"))) rows)
             (tu/query-ra [:select '{:conjuncts [(< b 300) sixth (> a 20) (like s "e%")]}
                           [::tu/pages [rows]]])))

    (t/is (= [[{:a 1, :b 2}]]
             (tu/query-ra [:select '{:conjuncts [(== a 1) (> b 1)]}
                           [::tu/pages [[{:a 1, :b 2} {:a 0, :b 5} {:a 1, :b 0}]
                                        [{:a 0, :b 7}]]]]
                          {:preserve-pages? true}))
          "a page none of whose rows pass yields nothing")))

(deftest test-select-later-conjunct-sees-only-rows-earlier-ones-kept
  (t/is (= [[{:a 1, :b 2}] [{:a 1, :b 5}]]
           (tu/query-ra [:select '{:conjuncts [(== a 1) (> (/ 10 b) 1)]}
                         [::tu/pages [[{:a 1, :b 2} {:a 0, :b 0}] [{:a 1, :b 5}]]]]
                        {:preserve-pages? true}))
        "a row the first conjunct drops never reaches the division by zero")

  (t/is (= [{:a 1, :b 2}]
           (tu/query-ra [:select '{:conjuncts [(> a 0) (> (/ 10 b) 1)]}
                         [::tu/pages [[{:a 1, :b 2} {:a nil, :b 0}]]]]))
        "nor does a row it holds NULL for"))

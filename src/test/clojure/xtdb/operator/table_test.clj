(ns xtdb.operator.table-test
  (:require [clojure.spec.alpha :as s]
            [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.logical-plan :as lp]
            [xtdb.test-util :as tu]
            [xtdb.time :as time]
            [xtdb.util :as util])
  (:import java.time.Duration
           (java.util LinkedHashMap Map)
           (xtdb.arrow DenseUnionVector ListVector Relation)))

(t/use-fixtures :each tu/with-allocator tu/with-node)

(t/deftest test-table
  (t/is (= {:res [{:a 12, :b "foo" :c 1.2, :e true, :f (Duration/ofHours 1)}
                  {:a 100, :b "bar", :c 3.14, :d (time/->zdt #inst "2020"), :e 10, :f (Duration/ofMinutes 1)}]
            :types {'a #xt/type :i64, 'b #xt/type :utf8, 'c #xt/type :f64,
                    'd #xt/type [:? :instant]
                    'e #xt/type #{:bool :i64}
                    'f #xt/type [:duration :micro]}}
           (-> (tu/query-ra '[:table {:output-cols [a b c d e f], :param ?table}]
                            {:args {:table [{:a 12, :b "foo" :c 1.2 :d nil :e true :f (Duration/ofHours 1)}
                                            {:a 100, :b "bar", :c 3.14, :d #inst "2020", :e 10, :f (Duration/ofMinutes 1)}]}
                             :with-types? true}))))

  (t/is (= {:res [{:a 12, :b "foo", :c 1.2, :e true}
                  {:a 100, :b "bar", :c 3.14, :d (time/->zdt #inst "2020"), :e 10}]
            :types '{a #xt/type :i64, b #xt/type :utf8, c #xt/type :f64,
                     d #xt/type [:? :instant]
                     e #xt/type #{:i64 :bool}}}
           (-> (tu/query-ra '[:table {:rows [{:a 12, :b "foo", :c 1.2, :d nil, :e true}
                                             {:a 100, :b "bar", :c 3.14, :d #inst "2020", :e 10}]}]
                            {:with-types? true})))
        "inline table")

  (t/is (= {:res [], :types {}}
           (-> (tu/query-ra '[:table {:param ?table}]
                            {:args {:table []}
                             :with-types? true})))
        "empty")

  (t/is (= {:res [{:a 12, :b "foo"}, {:a 100}]
            :types '{a #xt/type :i64, b #xt/type [:? :utf8]}}
           (-> (tu/query-ra '[:table {:param ?table}]
                            {:args {:table [{:a 12, :b "foo"}
                                            {:a 100}]}
                             :with-types? true})))
        "differing columns")

  (t/is (= {:res [{:a 12}]
            :types '{a #xt/type :i64}}
           (-> (tu/query-ra '[:table {:output-cols [a], :param ?table}]
                            {:args {:table [{:a 12, :b "foo"}]}
                             :with-types? true})))
        "restricts to provided col-names")

  (t/is (= {:res [{:a 12} {:a 100}]
            :types '{a #xt/type :i64, z #xt/type :null}}
           (-> (tu/query-ra '[:table {:output-cols [a z], :rows [{:a 12, :b "foo"} {:a 100, :b "bar"}]}]
                            {:with-types? true})))
        "rows: drops undeclared cols, declared-but-absent cols read as null")

  (t/is (= {:res [{:a 12}]
            :types '{a #xt/type :i64, z #xt/type :null}}
           (-> (tu/query-ra '[:table {:output-cols [a z], :param ?table}]
                            {:args {:table [{:a 12, :b "foo"}]}
                             :with-types? true})))
        "param: declared-but-absent cols read as null")

  (t/is (= [{} {} {}]
           (tu/query-ra [:table {:rows [{} {} {}]}]
                        {}))
        "table with no cols")

  (t/is (= [{:a #{1 3 2}}]
           (tu/query-ra [:table {:rows [{:a #{1 2 3}}]}]
                        {}))
        "table with sets"))

(t/deftest test-table-handles-exprs
  (t/is (= [{:a 3, :b false}
            {:b [24 24]}
            {:a 3, :b 4}]
           (tu/query-ra '[:table {:rows [{:a (+ 1 2), :b (> 3 4)}
                                         {:a nil, :b [24 (* 3 8)]}
                                         {:a 3, :b 4}]}]
                        {})))

  (t/is (= [{:a 1, :b 2}, {:a 3, :b 4}]
           (tu/query-ra '[:table {:rows [{:a ?p1, :b ?p2}
                                         {:a ?p3, :b ?p4}]}]
                        {:args {:p1 1, :p2 2, :p3 3, :p4 4}})))

  (t/is (= [{:a {:baz 1}, :b 2}]
           (tu/query-ra '[:table {:rows [{:a {:baz ?p1} :b ?p2}]}]
                        {:args {:p1 1, :p2 2, :p3 3, :p4 4}}))
        "nested param")

  (t/is (= [{:foo :bar, :baz {:nested-foo :bar}}]
           (tu/query-ra '[:table {:rows [{:foo :bar, :baz {:nested_foo ?nested_param}}]}]
                        {:args {:nested_param :bar}}))
        "nested param with need for normalisation"))

(t/deftest test-table-handles-symbols
  (t/is (= '[{:x50 true}]
           (tu/query-ra '[:sort {:limit 1}
                          [:union-all {}
                           [:project
                            {:projections [{x50 true}]}
                            [:select {:conjuncts [(== ?x53 x48)]} [:table {:rows [{x48 "AIR"} {x48 "AIR REG"}]}]]]
                           [:table {:rows [{x50 false}]}]]]
                        {:args {:x53 "AIR"}})))

  (t/is (= '[{:x50 true}]
           (tu/query-ra '[:sort {:limit 1}
                          [:union-all {}
                           [:project
                            {:projections [{x50 true}]}
                            [:select {:conjuncts [(== ?x53 x48)]} [:table {:rows [{x48 "AIR"} {x48 "AIR REG"}]}]]]
                           [:table {:rows [{x50 false}]}]]]
                        {:args {:x53 "AIR REG"}})))

  (t/is (= '[{:x50 false}]
           (tu/query-ra '[:sort {:limit 1}
                          [:union-all {}
                           [:project
                            {:projections [{x50 true}]}
                            [:select {:conjuncts [(== ?x53 x48)]} [:table {:rows [{x48 "AIR"} {x48 "AIR REG"}]}]]]
                           [:table {:rows [{x50 false}]}]]]
                        {:args {:x53 "RAIL"}}))))

(t/deftest test-incorrect-relation-params
  (t/is
   (thrown-with-msg? RuntimeException #"Table param must be of type struct list"
                     (tu/query-ra '[:table {:param ?a}]
                                  {:args {:a 1}}))
   "param not list type")
  (t/is
   (thrown-with-msg? RuntimeException #"Table param must be of type struct list"
                     (tu/query-ra '[:table {:param ?a}]
                                  {:args {:a [1 "foo" :foo]}}))
   "param not struct list type"))

(t/deftest do-not-leak-memory-on-expression-errors
  (t/is
   (thrown-with-msg? RuntimeException #"division by zero"
                     (tu/query-ra '[:table {:output-cols [x9], :rows [{x9 -54} {x9 (/ 35 0)}]}]
                                  {:node tu/*node*}))))

(t/deftest test-absent-columns
  (t/is (= '{:res [{:x5 1} {:x6 -77}],
             :types {x5 #xt/type [:? :i64], x6 #xt/type [:? :i64]}}
           (tu/query-ra
            '[:table {:rows [{:x5 1} {:x6 -77}]}]
            {:with-types? true})))

  (t/is (= '{:res [{:x5 1} {:x6 -77}],
             :types {x5 #xt/type [:? :i64], x6 #xt/type [:? :i64]}}
           (tu/query-ra '[:table {:param ?table}]
                        {:args {:table [{:x5 1} {:x6 -77}]}
                         :with-types? true}))
        "differing columns")

  (t/is (= {:res [{:a 12.4, :b 10} {:b 15} {:a 100, :b 83} {:a 83.0, :b 100}],
            :types '{a #xt/type #{:f64 :null :i64}, b #xt/type :i64}}

           (tu/query-ra '[:table {:param ?table}]
                        {:args {:table [{:a 12.4, :b 10}, {:a nil, :b 15}, {:a 100, :b 83}, {:a 83.0, :b 100}]}
                         :with-types? true}))
        "actual nils"))

(t/deftest test-single-col
  (t/is (= '{:res [{:x5 1} {:x5 2} {:x5 3}],
             :types {x5 #xt/type :i64}}
           (tu/query-ra '[:table {:column {x5 [1 2 3]}}]
                        {:with-types? true})))

  (t/is (= '{:res [{:x5 1} {:x5 2.0} {:x5 3}],
             :types {x5 #xt/type #{:i64 :f64}}}
           (tu/query-ra '[:table {:column {x5 [1 2.0 3]}}]
                        {:with-types? true})))

  (t/is (= {:res [{:unnest-param 12.4} {} {:unnest-param 100} {:unnest-param 83.0}],
            :types '{unnest-param #xt/type #{:f64 :i64 :null}}}

           (tu/query-ra '[:table {:column {unnest-param ?coll}}]
                        {:args {:coll [12.4, nil, 100, 83.0]}
                         :with-types? true})))

  (t/is (= {:res [], :types '{b #xt/type :null}}
           (tu/query-ra '[:table {:column {b nil}}]
                        {:with-types? true}))
        "nil value - #4075"))

(t/deftest test-table-param-of-struct-and-null-elements
  (let [al tu/*allocator*
        els (DenseUnionVector. al)]
    (doto els (.writeObject {"a" 1}) (.writeNull) (.writeObject {"a" 2}))

    (let [table (doto (ListVector. al false els) (.endList))]
      (t/is (= [{:a 1} {} {:a 2}]
               (tu/query-ra '[:table {:param ?table}]
                            {:args (Relation. al (doto (LinkedHashMap.) (.put "?table" table)) 1)}))))))

(t/deftest test-table-with-map-params
  (t/is (= [{:a 4.2} {:b "1", :c 2, :a 0} {:b 2, :a 1}]
           (tu/query-ra '[:table {:rows [{:a 4.2} ?record {:a 1, :b 2}]}]
                        {:args {:record {:a 0, :b "1", :c 2}}}))))

(t/deftest test-table-stats
  (t/testing "row table stats - should return stats/row-count"
    (t/is (= {:row-count 4}
             (:stats
              (lp/emit-expr (s/conform ::lp/logical-plan
                                       '[:table {:rows [{:foo 1 :bar "woo"}
                                                        {:foo 2 :bar "yay"}
                                                        {:foo 3 :bar "yipee"}
                                                        {:foo 4 :bar "huzzah"}]}])
                            {})))))

  ;; Other types of table do NOT currently return stats
  (t/testing "col table stats"
    (t/is (nil? (:stats (lp/emit-expr (s/conform ::lp/logical-plan
                                                 '[:table {:column {foo [1 2 3 4]}}])
                                      {}))))))

(t/deftest column-table-does-not-key-the-compile-cache-on-node-state
  (util/clear-known-lru-memo-tables!)

  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id "a"}]])
  (t/is (= [{:xt/id "a"}]
           (xt/q tu/*node* ["SELECT * FROM docs WHERE _id = ANY(?)" ["a"]])))

  (let [node-state-key? (fn [k]
                          (some #(and (map? %) (or (contains? % :dbs) (contains? % :scan-emitter)))
                                (tree-seq coll? seq k)))]
    (t/is (empty? (for [[_ ^Map cache] @#'util/known-memo-tables
                        k (locking cache (vec (.keySet cache)))
                        :when (node-state-key? k)]
                    k))
          "memoized compile fns are keyed on the types they compile against, not the node's databases")))

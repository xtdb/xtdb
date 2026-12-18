(ns xtdb.operator.group-by-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.operator.group-by :as group-by]
            [xtdb.test-util :as tu]
            [xtdb.types :as types]
            [xtdb.util :as util]
            [xtdb.vector.reader :as vr]
            [xtdb.vector.writer :as vw])
  (:import [xtdb.arrow Vector VectorIndirection$Mask]
           [xtdb.arrow.agg GroupMapping]))

(t/use-fixtures :each tu/with-allocator tu/with-node)

(t/deftest test-group-by
  (letfn [(run-test [group-by-spec batches]
            (-> (tu/query-ra [:group-by {:columns group-by-spec}
                              [::tu/pages '{a #xt/type :i64, b #xt/type :i64} batches]]
                             {:with-types? true})
                (update :res set)))]
    
    (let [agg-specs '[{sum (sum b)}
                      {avg (avg b)}
                      {cnt (count b)}
                      {min (min b)}
                      {max (max b)}
                      {var-pop (var-pop b)}
                      {var-samp (var-samp b)}
                      {stddev-pop (stddev-pop b)}
                      {stddev-samp (stddev-samp b)}]
          expected-col-types '{a #xt/type :i64, cnt #xt/type :i64
                               sum #xt/type [:? :i64], avg #xt/type [:? :f64]
                               min #xt/type [:? :i64], max #xt/type [:? :i64]
                               var-pop #xt/type [:? :f64], stddev-pop #xt/type [:? :f64]
                               var-samp #xt/type [:? :f64], stddev-samp #xt/type [:? :f64]}]

      (t/is (= {:res #{{:a 1, :sum 140, :avg 35.0, :cnt 4 :min 10 :max 60,
                        :var-pop 425.0, :stddev-pop 20.615528128088304
                        :var-samp 566.6666666666666, :stddev-samp 23.804761428476166}
                       {:a 2, :sum 140, :avg 46.666666666666664, :cnt 3 :min 30 :max 70
                        :var-pop 288.88888888888897, :stddev-pop 16.99673171197595
                        :var-samp 433.3333333333335, :stddev-samp 20.816659994661332}
                       {:a 3, :sum 170, :avg 85.0, :cnt 2 :min 80 :max 90,
                        :var-pop 25.0, :stddev-pop 5.0
                        :var-samp 50.0, :stddev-samp 7.0710678118654755}}
                :types expected-col-types}

               (run-test (cons 'a agg-specs)
                         [[{:a 1 :b 20}
                           {:a 1 :b 10}
                           {:a 2 :b 30}
                           {:a 2 :b 40}]
                          [{:a 1 :b 50}
                           {:a 1 :b 60}
                           {:a 2 :b 70}
                           {:a 3 :b 80}
                           {:a 3 :b 90}]])))

      (t/is {:res (run-test (cons 'a agg-specs) [])
             :col-types expected-col-types}
            "empty input"))

    (t/is (= #{{:a 1, :var-pop 25.0, :var-samp 50.0, :stddev-pop 5.0, :stddev-samp 7.0710678118654755}
               {:a 2, :var-pop 0.0, :stddev-pop 0.0}
               {:a 3}}
             (set (tu/query-ra [:group-by '{:columns [a
                                            {var-pop (var-pop b)}
                                            {var-samp (var-samp b)}
                                            {stddev-pop (stddev-pop b)}
                                            {stddev-samp (stddev-samp b)}]}
                                [::tu/pages '{a #xt/type :i64, b #xt/type [:? :i64]}
                                 [[{:a 1 :b 20}
                                   {:a 1 :b 10}
                                   {:a 2 :b 30}
                                   {:a 3 :b nil}]]]]))))

    (t/is (= {:res #{{:a 1} {:a 2} {:a 3}}
              :types '{a #xt/type :i64}}
             (run-test '[a]
                       [[{:a 1 :b 10}
                         {:a 1 :b 20}
                         {:a 2 :b 10}
                         {:a 2 :b 20}]

                        [{:a 1 :b 10}
                         {:a 1 :b 20}
                         {:a 2 :b 10}
                         {:a 3 :b 20}
                         {:a 3 :b 10}]]))
          "group without aggregate")

    (t/is (= {:res #{{:a 1, :b 10, :cnt 2}
                     {:a 1, :b 20, :cnt 2}
                     {:a 2, :b 10, :cnt 2}
                     {:a 2, :b 20, :cnt 1}
                     {:a 3, :b 10, :cnt 1}
                     {:a 3, :b 20, :cnt 1}}
              :types '{a #xt/type :i64, b #xt/type :i64, cnt #xt/type :i64}}
             (run-test '[a b {cnt (count b)}]
                       [[{:a 1 :b 10}
                         {:a 1 :b 20}
                         {:a 2 :b 10}
                         {:a 2 :b 20}]
                        [{:a 1 :b 10}
                         {:a 1 :b 20}
                         {:a 2 :b 10}
                         {:a 3 :b 20}
                         {:a 3 :b 10}]]))
          "multiple group columns (distinct)")

    (t/is (= {:res #{{:cnt 9}}, :types '{cnt #xt/type :i64}}
             (run-test '[{cnt (count b)}]
                       [[{:a 1 :b 10}
                         {:a 1 :b 20}
                         {:a 2 :b 10}
                         {:a 2 :b 20}]
                        [{:a 1 :b 10}
                         {:a 1 :b 20}
                         {:a 2 :b 10}
                         {:a 3 :b 20}
                         {:a 3 :b 10}]]))
          "aggregate without group")))

(t/deftest test-promoting-sum
  (with-open [gm (tu/open-vec #xt/type :i32 (map int [0 0 0]))
              v0 (tu/open-rel {:v [1 2 3]})
              v1 (tu/open-rel {:v [1 2.0 3]})]
    (let [sum-factory (group-by/->aggregate-factory {:f :sum, :from-name 'v,
                                                     :from-type #xt/type #{:i64 :f64}
                                                     :to-name 'vsum, :zero-row? true})
          sum-spec (.build sum-factory tu/*allocator* vw/empty-args)]
      (t/is (= #xt/type [:? :f64] (.getType sum-factory)))
      (try

        (.aggregate sum-spec v0 (GroupMapping. gm 1) (VectorIndirection$Mask/all (.getRowCount v0)))
        (.aggregate sum-spec v1 (GroupMapping. gm 1) (VectorIndirection$Mask/all (.getRowCount v1)))
        (with-open [res (.openFinishedVector sum-spec)]
          (t/is (= [12.0] (.getAsList res))))
        (finally
          (util/try-close sum-spec))))))

(t/deftest test-row-count
  (t/is (= [{:n 0}]
           (tu/query-ra '[:group-by {:columns [{n (row-count)}]}
                          [::tu/pages {a #xt/type [:? :i64]}
                           []]])))

  (t/is (= [{:n 2}]
           (tu/query-ra '[:group-by {:columns [{n (row_count)}]}
                          [::tu/pages {a #xt/type [:? :i64]}
                           [[{:a nil}
                             {:a 1}]]]])))

  (t/is (= [{:a 1, :n 1}, {:a 2, :n 2}]
           (tu/query-ra '[:group-by {:columns [a {n (row-count)}]}
                          [::tu/pages {a #xt/type :i64, b #xt/type [:? :i64]}
                           [[{:a 1, :b nil}
                             {:a 2, :b 1}
                             {:a 2, :b nil}]]]])))

  (t/is (= []
           (tu/query-ra '[:group-by {:columns [a {bs (row-count)}]}
                          [::tu/pages {a #xt/type :i64, b #xt/type [:? :i64]}
                           []]]))
        "empty if there's a grouping key"))

(t/deftest test-count-empty-null-behaviour
  (t/is (= [{:n 0}]
           (tu/query-ra '[:group-by {:columns [{n (count a)}]}
                          [::tu/pages {a #xt/type [:? :i64]}
                           []]])))

  (t/is (= [{:n 0}]
           (tu/query-ra '[:group-by {:columns [{n (count a)}]}
                          [::tu/pages {a #xt/type [:? :i64]}
                           [[{:a nil}]]]])))

  (t/is (= [{:n 1}]
           (tu/query-ra '[:group-by {:columns [{n (count a)}]}
                          [::tu/pages {a #xt/type [:? :i64]}
                           [[{:a nil}
                             {:a 1}]]]])))

  (t/is (= [{:a 1, :n 0}, {:a 2, :n 1}]
           (tu/query-ra '[:group-by {:columns [a {n (count b)}]}
                          [::tu/pages
                           [[{:a 1, :b nil}
                             {:a 2, :b 1}
                             {:a 2, :b nil}]]]])))

  (t/is (= []
           (tu/query-ra '[:group-by {:columns [a {bs (count b)}]}
                          [::tu/pages {a #xt/type :i64, b #xt/type [:? :i64]}
                           []]]))
        "empty if there's a grouping key"))

(t/deftest test-count-over-mixed-type-column
  (t/is (= #{{:a 1, :n 3} {:a 2, :n 1} {:a 3, :n 0}}
           (set (tu/query-ra '[:group-by {:columns [a {n (count b)}]}
                               [::tu/pages
                                [[{:a 1, :b 1}
                                  {:a 1, :b "one"}
                                  {:a 1, :b nil}
                                  {:a 2, :b nil}
                                  {:a 3, :b nil}]
                                 [{:a 1, :b 1.5}
                                  {:a 2, :b "two"}
                                  {:a 2, :b nil}]]]])))))

(t/deftest test-count-over-selected-rows
  (t/is (= #{{:a 1, :n 2} {:a 3, :n 0}}
           (set (tu/query-ra '[:group-by {:columns [a {n (count b)}]}
                               [:select {:conjuncts [(<> a 2)]}
                                [::tu/pages {a #xt/type :i64, b #xt/type [:? :i64]}
                                 [[{:a 1, :b 1}
                                   {:a 2, :b 2}
                                   {:a 1, :b nil}
                                   {:a 3, :b nil}
                                   {:a 1, :b 3}]]]]])))
        "fixed-width input behind a selection")

  (t/is (= #{{:a 1, :n 2} {:a 3, :n 0}}
           (set (tu/query-ra '[:group-by {:columns [a {n (count b)}]}
                               [:select {:conjuncts [(<> a 2)]}
                                [::tu/pages
                                 [[{:a 1, :b 1}
                                   {:a 2, :b "two"}
                                   {:a 1, :b nil}
                                   {:a 3, :b nil}
                                   {:a 1, :b "three"}]]]]])))
        "union input behind a selection"))

(t/deftest test-sum-and-count-over-join-output
  (t/is (= #{{:k 1, :s 60, :n 3} {:k 2, :s 60, :n 3}}
           (set (tu/query-ra '[:group-by {:columns [k {s (sum v)} {n (count v)}]}
                               [:cross-join {}
                                [::tu/pages {k #xt/type :i64} [[{:k 1} {:k 2}]]]
                                [::tu/pages {v #xt/type :i64} [[{:v 10} {:v 20} {:v 30}]]]]])))
        "a probe row lands in every build row's group")

  (t/is (= #{{:k 1, :s 20, :n 2} {:k 2, :s 30, :n 1}}
           (set (tu/query-ra '[:group-by {:columns [k {s (sum v)} {n (count v)}]}
                               [:join {:conditions [{k j}]}
                                [::tu/pages {k #xt/type :i64} [[{:k 1} {:k 2} {:k 3}]]]
                                [::tu/pages {j #xt/type :i64, v #xt/type :i64} [[{:j 1, :v 5} {:j 1, :v 15} {:j 2, :v 30}]]]]])))
        "a build row matched by several probe rows"))

(t/deftest test-sum-empty-null-behaviour
  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{n (sum a)}]}
                          [:table {:rows []}]]))
        "sum empty returns null")

  (t/is (= []
           (tu/query-ra '[:group-by {:columns [b {n (sum a)}]}
                          [::tu/pages {a #xt/type :f64, b #xt/type :utf8} []]]))
        "sum empty returns empty when there are groups")

  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{n (sum a)}]}
                          [:table {:rows [{:a nil}]}]]))
        "sum all nulls returns null")

  (t/testing "summed group all null"
    (t/is (= [{:a 42}]
             (tu/query-ra '[:group-by {:columns [a {n (sum b)}]}
                            [:table {:rows [{:a 42, :b nil}]}]])))

    (t/is (= [{:a 42} {:a 45, :n 1}]
             (tu/query-ra '[:group-by {:columns [a {n (sum b)}]}
                            [:table {:rows [{:a 42, :b nil} {:a 45, :b 1}]}]])))))

(t/deftest test-avg-empty-null-behaviour
  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{n (avg a)}]}
                          [:table {:rows []}]]))
        "avg empty returns null")

  (t/is (= []
           (tu/query-ra '[:group-by {:columns [b {n (avg a)}]}
                          [::tu/pages {a #xt/type :f64, b #xt/type :utf8} []]]))
        "avg empty returns empty when there are groups")

  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{n (avg a)}]}
                          [:table {:rows [{:a nil}]}]]))
        "avg all nulls returns null")

  (t/testing "averaged group all null"
    (t/is (= [{:a 42}]
             (tu/query-ra '[:group-by {:columns [a {n (avg b)}]}
                            [:table {:rows [{:a 42, :b nil}]}]])))

    (t/is (= [{:a 42} {:a 45, :n 1.0}]
             (tu/query-ra '[:group-by {:columns [a {n (avg b)}]}
                            [:table {:rows [{:a 42, :b nil} {:a 45, :b 1}]}]])))))

(t/deftest test-aggregates-over-nothing-typed-column-return-nil-6133
  (letfn [(run [agg]
            (tu/query-ra [:group-by {:columns [{'n (list agg 'a)}]}
                          '[::tu/pages {a #xt/type :nothing} []]]))]
    (t/are [agg] (= [{}] (run agg))
      'sum 'avg 'var-pop 'var-samp 'stddev-pop 'stddev-samp)

    (t/is (= [{:n 0}] (run 'count)) "count over a Nothing-typed column is 0, not NULL")))

(t/deftest test-min-max-over-nothing-typed-column-return-nil-6133
  (letfn [(run [agg]
            (tu/query-ra [:group-by {:columns [{'n (list agg 'a)}]}
                          '[::tu/pages {a #xt/type :nothing} []]]))]
    (t/is (= [{}] (run 'min)) "min over a Nothing-typed column")
    (t/is (= [{}] (run 'max)) "max over a Nothing-typed column")))

(t/deftest test-min-max-over-union-of-nothing-typed-columns-return-nil-6133
  (letfn [(run [agg]
            (tu/query-ra [:group-by {:columns [{'n (list agg 'a)}]}
                          '[:union-all {}
                            [::tu/pages {a #xt/type :nothing} []]
                            [::tu/pages {a #xt/type :nothing} []]]]))]
    (t/is (= [{}] (run 'min)) "min over a union of Nothing-typed columns")
    (t/is (= [{}] (run 'max)) "max over a union of Nothing-typed columns")))

(t/deftest test-min-max-over-declared-empty-column-return-nil-6133
  (xt/execute-tx tu/*node* [[:sql "CREATE TABLE docs (v)"]])

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT MIN(v) AS mn, MAX(v) AS mx FROM docs"))
        "directly over the scan")

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT MIN(v) AS mn, MAX(v) AS mx
                            FROM (SELECT v FROM docs UNION ALL SELECT v FROM docs) t"))
        "over a UNION ALL of the scan"))

(t/deftest test-min-max-over-declared-column-absent-from-written-rows-return-nil-6133
  (xt/execute-tx tu/*node* [[:sql "CREATE TABLE docs (v)"]
                            [:put-docs :docs {:xt/id 1}]])

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT MIN(v) AS mn, MAX(v) AS mx
                            FROM (SELECT v FROM docs UNION ALL SELECT v FROM docs) t"))))

(t/deftest test-min-of-empty-rel-returns-nil
  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{n (min a)}]}
                          [:table {:rows []}]]))
        "min empty returns null")

  (t/is (= []
           (tu/query-ra '[:group-by {:columns [b {n (min a)}]}
                          [::tu/pages {a #xt/type :f64, b #xt/type :utf8} []]]))
        "min empty returns empty when there are groups")

  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{n (min a)}]}
                          [:table {:rows [{:a nil}]}]]))
        "min all nulls returns null")

  (t/testing "min'd group all null"
    (t/is (= [{:a 42}]
             (tu/query-ra '[:group-by {:columns [a {n (min b)}]}
                            [:table {:rows [{:a 42, :b nil}]}]])))

    (t/is (= [{:a 42} {:a 45, :n 1}]
             (tu/query-ra '[:group-by {:columns [a {n (min b)}]}
                            [:table {:rows [{:a 42, :b nil} {:a 45, :b 1}]}]])))))

(t/deftest test-min-max-temporal-399
  (t/is (= [{:min #xt/duration "PT0.0001S"
             :max #xt/duration "PT15M"}]
           (tu/query-ra '[:group-by {:columns [{min (min a)}
                                     {max (max a)}]}
                          [:table {:rows [{:a #xt/duration "PT10S"}
                                          {:a #xt/duration "PT0.0001S"}
                                          {:a #xt/duration "PT15M"}]}]]))
        "durations")

  (t/is (= [{:min #xt/date "2018-05-01",
             :max #xt/date "2022-01-01"}]
           (tu/query-ra '[:group-by {:columns [{min (min a)}
                                     {max (max a)}]}
                          [:table {:rows [{:a #xt/date "2022-01-01"}
                                          {:a #xt/date "2022-01-01"}
                                          {:a #xt/date "2018-05-01"}]}]]))
        "dates")

  (t/is (= [{:min #xt/date "1969-12-31",
             :max #xt/date "2022-01-01"}]
           (tu/query-ra '[:group-by {:columns [{min (min a)}
                                     {max (max a)}]}
                          [::tu/pages {a #xt/type [:date :milli]}
                           [[{:a #xt/date "2022-01-01"}
                             {:a #xt/date "1969-12-31"}
                             {:a #xt/date "2018-05-01"}]]]]))
        "date-millis")

  (t/is (= [{:min #xt/date-time "2018-05-01T12:00",
             :max #xt/date-time "2022-01-01T15:34:24.523286"}]
           (tu/query-ra '[:group-by {:columns [{min (min a)}
                                     {max (max a)}]}
                          [:table {:rows [{:a #xt/date-time "2022-01-01T15:34:24.523284"}
                                          {:a #xt/date-time "2022-01-01T15:34:24.523286"}
                                          {:a #xt/date-time "2018-05-01T12:00"}]}]]))
        "timestamps")

  (t/testing "tstzs"
    (t/is (= [{:min #xt/zoned-date-time "2018-05-01T12:00+01:00[Europe/London]",
               :max #xt/zoned-date-time "2022-08-01T13:34+01:00[Europe/London]"}]
             (tu/query-ra '[:group-by {:columns [{min (min a)}
                                       {max (max a)}]}
                            [:table {:rows [{:a #xt/zoned-date-time "2022-08-01T13:34+01:00[Europe/London]"}
                                            {:a #xt/zoned-date-time "2022-08-01T12:58+01:00[Europe/London]"}
                                            {:a #xt/zoned-date-time "2018-05-01T12:00+01:00[Europe/London]"}]}]]))
          "preserves TZ if all the same")

    (t/is (= [{:min #xt/zoned-date-time "2018-05-01T19:00Z",
               :max #xt/zoned-date-time "2022-08-01T11:58Z"}]
             (tu/query-ra '[:group-by {:columns [{min (min a)}
                                       {max (max a)}]}
                            [:table {:rows [{:a #xt/zoned-date-time "2022-08-01T13:34+02:00[Europe/Stockholm]"}
                                            {:a #xt/zoned-date-time "2022-08-01T12:58+01:00[Europe/London]"}
                                            {:a #xt/zoned-date-time "2018-05-01T12:00-07:00[America/Los_Angeles]"}]}]]))
          "chooses Z if there are different TZs"))

  (t/is (anomalous? [:incorrect nil #"Incomparable types in min/max aggregate"]
                    (tu/query-ra '[:group-by {:columns [{min (min a)}
                                              {max (max a)}]}
                                   [:table {:rows [{:a #xt/date-time "2022-08-01T13:34"}
                                                   {:a #xt/zoned-date-time "2022-08-01T12:58+01:00[Europe/London]"}
                                                   {:a 12}]}]]))))

(t/deftest test-min-max-over-narrow-types-keep-the-argument-type-6439
  (doseq [[a-type [lo mid hi]] [[#xt/type :i8 [(byte -3) (byte 1) (byte 7)]]
                                [#xt/type :i16 [(short -3) (short 1) (short 7)]]
                                [#xt/type [:decimal 4 2 32] [-1.25M 3.50M 7.10M]]
                                [#xt/type [:decimal 4 2 128] [-1.25M 3.50M 7.10M]]
                                [#xt/type [:time-local :second] [#xt/time "09:30" #xt/time "10:00" #xt/time "12:15:01"]]
                                [#xt/type [:time-local :milli] [#xt/time "09:30" #xt/time "10:00" #xt/time "12:15:01.5"]]
                                [#xt/type [:time-local :micro] [#xt/time "09:30" #xt/time "10:00" #xt/time "12:15:01.000005"]]
                                [#xt/type [:time-local :nano] [#xt/time "09:30" #xt/time "10:00" #xt/time "12:15:01.000000005"]]]]
    (let [out-type (types/->nullable-type a-type)]
      (t/is (= {:res #{{:g 1, :mn lo, :mx hi} {:g 2, :mn mid, :mx mid}}
                :types {'g #xt/type :i64, 'mn out-type, 'mx out-type}}
               (-> (tu/query-ra [:group-by {:columns '[g {mn (min a)} {mx (max a)}]}
                                 [::tu/pages {'g #xt/type :i64, 'a (types/->nullable-type a-type)}
                                  [[{:g 1, :a mid} {:g 2, :a mid} {:g 1, :a hi}]
                                   [{:g 1, :a nil} {:g 1, :a lo}]]]]
                                {:with-types? true})
                   (update :res set)))
            (pr-str a-type)))))

(t/deftest test-sql-min-max-over-smallint-decimal-and-time-6439
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO docs (_id, s, d, tm) VALUES
                                   (1, CAST(3 AS SMALLINT), CAST(3.5 AS DECIMAL(4,2)), TIME '10:00:00'),
                                   (2, CAST(-1 AS SMALLINT), CAST(-1.25 AS DECIMAL(4,2)), TIME '09:30:00'),
                                   (3, CAST(7 AS SMALLINT), CAST(7.1 AS DECIMAL(4,2)), TIME '12:15:01.5')"]])

  (t/is (= [{:mn-s -1, :mx-s 7
             :mn-d -1.25M, :mx-d 7.10M
             :mn-tm #xt/time "09:30", :mx-tm #xt/time "12:15:01.5"}]
           (xt/q tu/*node* "SELECT MIN(s) AS mn_s, MAX(s) AS mx_s,
                                   MIN(d) AS mn_d, MAX(d) AS mx_d,
                                   MIN(tm) AS mn_tm, MAX(tm) AS mx_tm
                            FROM docs"))))

(t/deftest test-array-agg
  (with-open [gm0 (tu/open-vec #xt/type :i32 (map int [0 1 0]))
              gm1 (tu/open-vec #xt/type :i32 (map int [1 2 0]))
              k0 (Vector/fromList tu/*allocator* [1 2 3])
              k1 (Vector/fromList tu/*allocator* [4 5 6])]

    (let [agg-factory (group-by/->aggregate-factory {:f :array-agg, :from-name 'k, :from-type #xt/type :i64
                                                     :to-name 'vs, :zero-row? true})]
      (util/with-open [agg-spec (.build agg-factory tu/*allocator* vw/empty-args)]
        (t/is (= #xt/type [:? :list :i64] (.getType agg-factory)))

        (.aggregate agg-spec (vr/keyed-rel-reader {"k" k0} (.getValueCount k0)) (GroupMapping. gm0 2) (VectorIndirection$Mask/all (.getValueCount k0)))
        (.aggregate agg-spec (vr/keyed-rel-reader {"k" k1} (.getValueCount k1)) (GroupMapping. gm1 3) (VectorIndirection$Mask/all (.getValueCount k1)))

        (with-open [res (.openFinishedVector agg-spec)]
          (t/is (= [[1 3 6] [2 4] [5]] (.getAsList res))))))))

(t/deftest test-array-agg-of-empty-rel-returns-empty-array-3819
  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{arr-out (array-agg a)}]}
                          [::tu/pages {a #xt/type :i64} []]]))
        "array agg empty returns null")

  (t/is (= []
           (tu/query-ra '[:group-by {:columns [b {arr-out (array-agg a)}]}
                          [::tu/pages {a #xt/type :i64, b #xt/type :utf8} []]]))
        "array-agg empty returns empty when there are groups")

  (t/is (= [{:arr-out [nil]}]
           (tu/query-ra '[:group-by {:columns [{arr-out (array-agg a)}]}
                          [:table {:rows [{:a nil}]}]]))
        "array-agg preserves nulls")

  (t/testing "array-agg group all null"
    (t/is (= [{:a 42, :arr-out [nil]}]
             (tu/query-ra '[:group-by {:columns [a {arr-out (array-agg b)}]}
                            [:table {:rows [{:a 42, :b nil}]}]]))))

  (t/is (= [{:a 42, :arr-out [nil]} {:a 45, :arr-out [1 nil]}]
           (tu/query-ra '[:group-by {:columns [a {arr-out (array-agg b)}]}
                          [:table {:rows [{:a 42, :b nil} {:a 45, :b 1} {:a 45, :b nil}]}]]))))

(t/deftest test-array-agg-orders-each-group-by-its-sort-keys
  (t/is (= [{:a 1, :arr-out [12 11 10]} {:a 2, :arr-out [20 22 21]}]
           (tu/query-ra '[:group-by {:columns [a {arr-out (array-agg b {:order-specs [[c {:direction :desc}] [b]]})}]}
                          [::tu/pages {a #xt/type :i64, b #xt/type :i64, c #xt/type :i64}
                           [[{:a 1, :b 10, :c 0} {:a 2, :b 21, :c 0}]
                            [{:a 1, :b 12, :c 2} {:a 2, :b 20, :c 1}]
                            [{:a 1, :b 11, :c 1} {:a 2, :b 22, :c 1}]]]]))
        "ordered across pages, ties broken by the next key")

  (t/is (= [{:arr-out [nil 1 3]}]
           (tu/query-ra '[:group-by {:columns [{arr-out (array-agg b {:order-specs [[b {:null-ordering :nulls-first}]]})}]}
                          [:table {:rows [{:b 1} {:b nil} {:b 3}]}]])))

  (t/is (= [{:arr-out [3 1]}]
           (tu/query-ra '[:group-by {:columns [{arr-out (array-agg b {:filter (> c 0), :order-specs [[c]]})}]}
                          [:table {:rows [{:b 1, :c 1} {:b 2, :c 0} {:b 3, :c -1} {:b 3, :c 0.5}]}]]))
        "sorts only the rows the filter keeps"))

(t/deftest test-vec-agg
  (t/is (= [{:vec-out []}]
           (tu/query-ra '[:group-by {:columns [{vec-out (vec-agg a)}]}
                          [:table {:rows []}]]))
        "array agg empty returns null")

  (t/is (= []
           (tu/query-ra '[:group-by {:columns [b {vec-out (vec-agg a)}]}
                          [::tu/pages {a #xt/type :f64, b #xt/type :utf8} []]]))
        "vec-agg empty returns empty when there are groups")

  (t/is (= [{:vec-out [nil]}]
           (tu/query-ra '[:group-by {:columns [{vec-out (vec-agg a)}]}
                          [:table {:rows [{:a nil}]}]]))
        "vec-agg preserves nulls")

  (t/testing "vec-agg group all null"
    (t/is (= [{:a 42, :vec-out [nil]}]
             (tu/query-ra '[:group-by {:columns [a {vec-out (vec-agg b)}]}
                            [:table {:rows [{:a 42, :b nil}]}]]))))

  (t/is (= [{:a 42, :vec-out [nil]} {:a 45, :vec-out [1 nil]}]
           (tu/query-ra '[:group-by {:columns [a {vec-out (vec-agg b)}]}
                          [:table {:rows [{:a 42, :b nil} {:a 45, :b 1} {:a 45, :b nil}]}]]))))

(t/deftest test-bool-aggs
  (t/is (= {:res #{{:k "t", :all-vs true, :any-vs true}
                   {:k "f", :all-vs false, :any-vs false}
                   {:k "n"}
                   {:k "fn", :all-vs false, :any-vs false}
                   {:k "tn", :all-vs true, :any-vs true}
                   {:k "tf", :all-vs false, :any-vs true}
                   {:k "tfn", :all-vs false, :any-vs true}}
            :types '{k #xt/type :utf8, all-vs #xt/type [:? :bool], any-vs #xt/type [:? :bool]}}

           (-> (tu/query-ra [:group-by '{:columns [k {all-vs (bool-and v)} {any-vs (bool-or v)}]}
                             [::tu/pages
                              [[{:k "t", :v true} {:k "f", :v false} {:k "n", :v nil}
                                {:k "t", :v true} {:k "f", :v false} {:k "n", :v nil}
                                {:k "tn", :v true} {:k "tn", :v nil} {:k "tn", :v true}
                                {:k "fn", :v false} {:k "fn", :v nil} {:k "fn", :v false}
                                {:k "tf", :v true} {:k "tf", :v false} {:k "tf", :v true}
                                {:k "tfn", :v true} {:k "tfn", :v false} {:k "tfn", :v nil}]]]]
                            {:with-types? true})
               (update :res set))))

  (t/is (= []
           (tu/query-ra [:group-by '{:columns [k {all-vs (bool-and v)} {any-vs (bool-or v)}]}
                         [::tu/pages '{k #xt/type :utf8, v #xt/type [:? :bool]}
                          []]])))

  (t/is (= [{}]
           (tu/query-ra [:group-by '{:columns [{all-vs (bool-and v)} {any-vs (bool-or v)}]}
                         [::tu/pages '{v #xt/type [:? :bool]}
                          []]])))

  (t/is (= [{}]
           (tu/query-ra '[:group-by {:columns [{n (bool-and b)}]}
                          [::tu/pages
                           [[{:b nil}]]]]))))

(t/deftest test-bool-aggs-refuse-a-non-boolean-input
  (doseq [agg '[bool-and bool-or every]]
    (t/is (anomalous? [:incorrect :xtdb.group-by/non-boolean-bool-agg-input #"expected a boolean"]
                      (tu/query-ra [:group-by {:columns [{'res (list agg 'v)}]}
                                    '[::tu/pages [[{:v true} {:v 1} {:v false}]]]]))
          (str agg))))

(t/deftest test-bool-aggs-take-no-input-from-a-row-the-filter-excludes
  (t/is (= [{:all-vs true, :any-vs true}]
           (tu/query-ra '[:group-by {:columns [{all-vs (bool-and v {:filter (< k 2)})}
                                               {any-vs (bool-or v {:filter (< k 2)})}]}
                          [::tu/pages [[{:k 1, :v true} {:k 2, :v 1}]]]]))))

(t/deftest test-distinct
  (t/is (= {:res #{{:k :a,
                    :cnt 3, :cnt-distinct 2,
                    :sum 32, :sum-distinct 22,
                    :avg 10.666666666666666, :avg-distinct 11.0
                    :array-agg [10 12 10], :array-agg-distinct [10 12]}
                   {:k :b,
                    :cnt 4, :cnt-distinct 3,
                    :sum 52, :sum-distinct 37,
                    :avg 13.0, :avg-distinct 12.333333333333334
                    :array-agg [12 15 15 10], :array-agg-distinct [12 15 10]}}

            :types '{k #xt/type :keyword,
                     cnt #xt/type :i64, cnt-distinct #xt/type :i64,
                     sum #xt/type [:? :i64], sum-distinct #xt/type [:? :i64],
                     avg #xt/type [:? :f64], avg-distinct #xt/type [:? :f64],
                     array-agg #xt/type [:list :i64],
                     array-agg-distinct #xt/type [:list :i64]}}

           (tu/->clj (-> (tu/query-ra [:group-by '{:columns [k
                                                   {cnt (count v)}
                                                   {cnt-distinct (count-distinct v)}
                                                   {sum (sum v)}
                                                   {sum-distinct (sum-distinct v)}
                                                   {avg (avg v)}
                                                   {avg-distinct (avg-distinct v)}
                                                   {array-agg (array-agg v)}
                                                   {array-agg-distinct (array-agg-distinct v)}]}
                                       [::tu/pages
                                        [[{:k :a, :v 10}
                                          {:k :b, :v 12}
                                          {:k :b, :v 15}
                                          {:k :b, :v 15}
                                          {:k :b, :v 10}]
                                         [{:k :a, :v 12}
                                          {:k :a, :v 10}]]]]
                                      {:with-types? true})
                         (update :res set))))))

(t/deftest test-distinct-over-renamed-column
  (t/is (= [{:cnt-distinct 2}]
           (tu/query-ra '[:group-by {:columns [{cnt-distinct (count-distinct v)}]}
                          [:project {:projections [{v a}]}
                           [::tu/pages
                            [[{:a 10} {:a 12} {:a 10}]]]]]))))

(t/deftest test-distinct-aggregates-across-pages
  (t/is (= #{{:k :a, :n 2, :s 3} {:k :b, :n 1, :s 1} {:k :c, :n 1, :s 2}}
           (set (tu/query-ra '[:group-by {:columns [k {n (count-distinct v)} {s (sum-distinct v)}]}
                               [::tu/pages
                                [[{:k :a, :v 1} {:k :b, :v 1}]
                                 [{:k :c, :v 2} {:k :a, :v 1} {:k :a, :v 2}]
                                 [{:k :b, :v 1} {:k :c, :v 2} {:k :c, :v nil}]]]])))
        "a group's distinct values span pages, and a group first seen on a later page counts from there"))

(t/deftest test-distinct-aggregates-treat-nulls-as-one-value
  (t/is (= #{{:k :a, :n 1, :s 1, :xs [nil 1]} {:k :b, :n 0, :xs [nil]}}
           (set (tu/->clj (tu/query-ra '[:group-by {:columns [k
                                                              {n (count-distinct v)}
                                                              {s (sum-distinct v)}
                                                              {xs (array-agg-distinct v)}]}
                                         [::tu/pages
                                          [[{:k :a, :v nil} {:k :a, :v 1} {:k :b, :v nil}]
                                           [{:k :a, :v nil} {:k :b, :v nil} {:k :a, :v 1}]]]]))))))

(t/deftest test-group-by-with-nils-coerce-to-boolean-npe-regress
  (t/is (= {:res #{{:a 42} {}}
            :types '{a #xt/type [:? :i64]}}
           (-> (tu/query-ra '[:group-by {:columns [a]}
                              [:table {:rows [{:a 42, :b 42}, {:a nil, :b 42}, {:a nil, :b 42}]}]]
                            {:with-types? true})
               (update :res set)))))

(t/deftest test-group-by-groups-nils
  (t/is (= {:res #{{:b 1, :n 85}}
            :types '{a #xt/type :null, b #xt/type :i64, n #xt/type [:? :i64]}}
           (-> (tu/query-ra '[:group-by {:columns [a b {n (sum c)}]}
                              [:table {:rows [{:a nil, :b 1, :c 42}
                                              {:a nil, :b 1, :c 43}]}]]
                            {:with-types? true})
               (update :res set)))))

(t/deftest test-throws-for-incomparable-minmax-340
  (t/is (anomalous? [:incorrect :xtdb.group-by/incomparable-min-max-types #"Incomparable types in min/max aggregate"]
                    (tu/query-ra '[:group-by {:columns [{min (min a)}]}
                                   [:table {:rows [{:a 32} {:a "foo"}]}]]))))

(t/deftest test-min-max-refuses-an-unordered-type
  (doseq [agg '[min max]]
    (t/is (anomalous? [:unsupported :xtdb.group-by/unsupported-min-max-type #"Unsupported type in min/max aggregate"]
                      (tu/query-ra [:group-by {:columns [{'n (list agg 'a)}]}
                                    '[::tu/pages {a #xt/type :bool} [[{:a true} {:a false}]]]]))
          (str agg))))

(t/deftest test-min-max-f64-nan-and-signed-zero
  (t/is (= #{["nan-first" "NaN" "NaN"]
             ["nan-later" "1.0" "3.0"]
             ["neg-zero-first" "-0.0" "-0.0"]
             ["pos-zero-first" "0.0" "0.0"]}
           (->> (tu/query-ra '[:group-by {:columns [g {mn (min v)} {mx (max v)}]}
                               [::tu/pages {g #xt/type :utf8, v #xt/type :f64}
                                [[{:g "nan-first" :v ##NaN} {:g "nan-first" :v 3.0}
                                  {:g "nan-later" :v 3.0} {:g "nan-later" :v ##NaN} {:g "nan-later" :v 1.0}
                                  {:g "neg-zero-first" :v -0.0} {:g "neg-zero-first" :v 0.0}
                                  {:g "pos-zero-first" :v 0.0} {:g "pos-zero-first" :v -0.0}]]]])
                ;; compared as strings: `=` equates -0.0 with 0.0, and never NaN with itself
                (into #{} (map (fn [{:keys [g mn mx]}] [g (str mn) (str mx)])))))))

(defn- min-max-every-variant [rel]
  (-> (tu/query-ra [:group-by {:columns '[g {mn (min a)} {mx (max a)}
                                          {mn-d (min-distinct a)} {mx-d (max-distinct a)}]}
                    rel]
                   {:with-types? true})
      (update :res set)))

(t/deftest test-min-max-over-mixed-numeric-types-compares-at-their-lub
  (t/is (= {:res #{{:g 1, :mn -3.0, :mx 10.0, :mn-d -3.0, :mx-d 10.0}
                   {:g 2, :mn 2.5, :mx 2.5, :mn-d 2.5, :mx-d 2.5}}
            :types '{g #xt/type :i64, mn #xt/type [:? :f64], mx #xt/type [:? :f64]
                     mn-d #xt/type [:? :f64], mx-d #xt/type [:? :f64]}}
           (min-max-every-variant '[:select {:conjuncts [(> g 0)]}
                                    [::tu/pages {g #xt/type :i64, a #xt/type #{:i64 :f64 :null}}
                                     [[{:g 1, :a 10} {:g 0, :a 99} {:g 1, :a 2.5} {:g 2, :a 2.5}]
                                      [{:g 1, :a -3} {:g 1, :a nil} {:g 1, :a 10}]]]]))
        "i64 and f64, one dense-union column, under a selection")

  (t/is (= {:res #{{:g 1, :mn -3.00M, :mx 10.00M, :mn-d -3.00M, :mx-d 10.00M}}
            :types '{g #xt/type :i64, mn #xt/type [:? :decimal 4 2 128], mx #xt/type [:? :decimal 4 2 128]
                     mn-d #xt/type [:? :decimal 4 2 128], mx-d #xt/type [:? :decimal 4 2 128]}}
           (min-max-every-variant '[::tu/pages {g #xt/type :i64, a #xt/type #{[:decimal 4 2 128] :i64}}
                                    [[{:g 1, :a 1.50M} {:g 1, :a 10} {:g 1, :a 2.25M} {:g 1, :a -3}]]]))
        "an integer compared and returned at the decimal's scale"))

(t/deftest test-min-max-over-mixed-temporal-units-compares-at-the-finer-unit
  (letfn [(run [[lo-type lo] [hi-type hi]]
            (min-max-every-variant [:union-all {}
                                    [::tu/pages {'g #xt/type :i64, 'a lo-type} [[{:g 1, :a lo}]]]
                                    [::tu/pages {'g #xt/type :i64, 'a hi-type} [[{:g 1, :a hi}]]]]))]

    (t/is (= {:res #{{:g 1
                      :mn #xt/date-time "2022-01-01T00:00:00.000001"
                      :mx #xt/date-time "2022-01-01T00:00:00.000001001"
                      :mn-d #xt/date-time "2022-01-01T00:00:00.000001"
                      :mx-d #xt/date-time "2022-01-01T00:00:00.000001001"}}
              :types '{g #xt/type :i64
                       mn #xt/type [:? :timestamp-local :nano], mx #xt/type [:? :timestamp-local :nano]
                       mn-d #xt/type [:? :timestamp-local :nano], mx-d #xt/type [:? :timestamp-local :nano]}}
             (run [#xt/type [:timestamp-local :micro] #xt/date-time "2022-01-01T00:00:00.000001"]
                  [#xt/type [:timestamp-local :nano] #xt/date-time "2022-01-01T00:00:00.000001001"]))
          "timestamps, micro and nano")

    (t/is (= {:res #{{:g 1
                      :mn #xt/duration "PT1S", :mx #xt/duration "PT1.5S"
                      :mn-d #xt/duration "PT1S", :mx-d #xt/duration "PT1.5S"}}
              :types '{g #xt/type :i64
                       mn #xt/type [:? :duration :milli], mx #xt/type [:? :duration :milli]
                       mn-d #xt/type [:? :duration :milli], mx-d #xt/type [:? :duration :milli]}}
             (run [#xt/type [:duration :second] #xt/duration "PT1S"]
                  [#xt/type [:duration :milli] #xt/duration "PT1.5S"]))
          "durations, second and milli")

    (t/is (= {:res #{{:g 1
                      :mn #xt/time "10:00", :mx #xt/time "10:00:00.000000001"
                      :mn-d #xt/time "10:00", :mx-d #xt/time "10:00:00.000000001"}}
              :types '{g #xt/type :i64
                       mn #xt/type [:? :time-local :nano], mx #xt/type [:? :time-local :nano]
                       mn-d #xt/type [:? :time-local :nano], mx-d #xt/type [:? :time-local :nano]}}
             (run [#xt/type [:time-local :second] #xt/time "10:00"]
                  [#xt/type [:time-local :nano] #xt/time "10:00:00.000000001"]))
          "times, 32-bit seconds and 64-bit nanos")))

(t/deftest test-min-max-refuses-a-temporal-that-overflows-the-finer-unit
  (doseq [[desc coarse-type coarse-v fine-type fine-v]
          [["a micro timestamp in 9999"
            #xt/type [:timestamp-local :micro] #xt/date-time "9999-12-31T00:00:00"
            #xt/type [:timestamp-local :nano] #xt/date-time "2022-01-01T00:00:00"]
           ["a micro timestamp-tz in 9999"
            #xt/type [:timestamp-tz :micro "UTC"] #xt/zoned-date-time "9999-12-31T00:00Z"
            #xt/type [:timestamp-tz :nano "UTC"] #xt/zoned-date-time "2022-01-01T00:00Z"]
           ["a milli duration of 3,000,000 hours"
            #xt/type [:duration :milli] #xt/duration "PT3000000H"
            #xt/type [:duration :nano] #xt/duration "PT1S"]]
          agg '[min max]]
    (t/is (anomalous? [:incorrect :xtdb.expression/overflow-error #"data exception - overflow error"]
                      (tu/query-ra [:group-by {:columns [{'res (list agg 'a)}]}
                                    [:union-all {}
                                     [::tu/pages {'a coarse-type} [[{:a coarse-v}]]]
                                     [::tu/pages {'a fine-type} [[{:a fine-v}]]]]]))
          (str agg " of " desc ", under a nano bound"))))

(t/deftest test-min-max-strings
  (t/is (= [{:mn "apple" :mx "cherry"}]
           (tu/query-ra '[:group-by {:columns [{mn (min a)} {mx (max a)}]}
                          [:table {:rows [{:a "cherry"} {:a "banana"} {:a "apple"}]}]])))

  (t/testing "with group-by key"
    (t/is (= #{{:g 1 :mn "apple" :mx "banana"}
               {:g 2 :mn "cherry" :mx "date"}}
             (set (tu/query-ra '[:group-by {:columns [g {mn (min a)} {mx (max a)}]}
                                 [:table {:rows [{:g 1 :a "banana"} {:g 1 :a "apple"}
                                                 {:g 2 :a "date"} {:g 2 :a "cherry"}]}]])))))

  (t/testing "with nulls"
    (t/is (= [{:mn "apple" :mx "cherry"}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)} {mx (max a)}]}
                            [:table {:rows [{:a "cherry"} {:a nil} {:a "apple"}]}]]))))

  (t/testing "all nulls"
    (t/is (= [{}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)}]}
                            [:table {:rows [{:a nil} {:a nil}]}]]))))

  (t/testing "empty relation, no grouping"
    (t/is (= [{}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)}]}
                            [::tu/pages {a #xt/type :utf8} []]]))))

  (t/testing "empty relation, with grouping"
    (t/is (= []
             (tu/query-ra '[:group-by {:columns [g {mn (min a)}]}
                            [::tu/pages {a #xt/type :utf8, g #xt/type :i64} []]]))))

  (t/testing "empty strings"
    (t/is (= [{:mn "" :mx "foo"}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)} {mx (max a)}]}
                            [:table {:rows [{:a ""} {:a "foo"}]}]]))))

  (t/testing "across multiple batches"
    (t/is (= [{:mn "alpha" :mx "zulu"}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)} {mx (max a)}]}
                            [::tu/pages {a #xt/type :utf8}
                             [[{:a "bravo"} {:a "zulu"}]
                              [{:a "alpha"} {:a "mike"}]]]]))))

  (t/testing "all-nulls within a group"
    (t/is (= #{{:g 1} {:g 2 :mn "apple"}}
             (set (tu/query-ra '[:group-by {:columns [g {mn (min a)}]}
                                 [:table {:rows [{:g 1 :a nil} {:g 1 :a nil}
                                                 {:g 2 :a nil} {:g 2 :a "apple"}]}]])))))

  (t/testing "single element"
    (t/is (= [{:mn "solo" :mx "solo"}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)} {mx (max a)}]}
                            [:table {:rows [{:a "solo"}]}]]))))

  (t/testing "all same values"
    (t/is (= [{:mn "same" :mx "same"}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)} {mx (max a)}]}
                            [:table {:rows [{:a "same"} {:a "same"} {:a "same"}]}]]))))

  (t/testing "keywords"
    (t/is (= [{:mn :alpha :mx :charlie}]
             (tu/query-ra '[:group-by {:columns [{mn (min a)} {mx (max a)}]}
                            [:table {:rows [{:a :charlie} {:a :bravo} {:a :alpha}]}]]))))

  (t/testing "uris"
    (let [ua (java.net.URI. "http://a.com")
          um (java.net.URI. "http://m.com")
          uz (java.net.URI. "http://z.com")]
      (t/is (= [{:mn ua :mx uz}]
               (tu/query-ra [:group-by '{:columns [{mn (min a)} {mx (max a)}]}
                             [::tu/pages '{a #xt/type :uri}
                              [[{:a uz} {:a um} {:a ua}]]]])))))

  (t/testing "via SQL"
    (xt/submit-tx tu/*node* [[:sql "INSERT INTO fruits RECORDS {_id: 1, cat: 'citrus', name: 'orange'},
                                                               {_id: 2, cat: 'citrus', name: 'lemon'},
                                                               {_id: 3, cat: 'berry', name: 'strawberry'},
                                                               {_id: 4, cat: 'berry', name: 'blueberry'}"]])
    (t/is (= #{{:cat "citrus", :mn "lemon", :mx "orange"}
               {:cat "berry", :mn "blueberry", :mx "strawberry"}}
             (set (xt/q tu/*node* "SELECT cat, MIN(name) AS mn, MAX(name) AS mx FROM fruits GROUP BY cat"))))))

(t/deftest test-handles-absent-3057
  (let [data [{:id 1 :a 1}
              {:id 1} ; NOTE: absent :a
              {:id 2 :a 2}
              {:id 2 :a 3}]]

    (t/is (= [{:id 1, :a 1} {:id 2, :a 5}]
             (xt/q tu/*node* ['#(-> (rel % [id a])
                                    (aggregate id {:a (sum a)}))
                              data]))
          "no default provided")

    (t/is (= [{:id 1, :a 3} {:id 2, :a 5}]
             (xt/q tu/*node* ['#(-> (rel % [id a])
                                    (with {:a (coalesce a 2)})
                                    (aggregate id {:a (sum a)}))
                              data]))
          "default provided with `coalesce`")

    (t/is (= [{:id 1, :a 6} {:id 2, :a 5}]
             (xt/q tu/*node* ['#(-> (rel % [id a])
                                    (with {:a (if a a 5)})
                                    (aggregate id {:a (sum a)}))
                              data]))
          "default provided with `if` (which mentions `absent` values)")))

(t/deftest test-sum-duration-types
  (t/testing "SUM on duration types"
    (t/is (= [{:sum-dur #xt/duration "PT25S"}]
             (tu/query-ra '[:group-by {:columns [{sum-dur (sum dur)}]}
                            [:table {:rows [{:dur #xt/duration "PT10S"}
                                            {:dur #xt/duration "PT15S"}]}]]))
          "sum of durations")

    (t/is (= [{:a 1, :sum-dur #xt/duration "PT25S"}
              {:a 2, :sum-dur #xt/duration "PT30S"}]
             (tu/query-ra '[:group-by {:columns [a {sum-dur (sum dur)}]}
                            [:table {:rows [{:a 1, :dur #xt/duration "PT10S"}
                                            {:a 1, :dur #xt/duration "PT15S"}
                                            {:a 2, :dur #xt/duration "PT20S"}
                                            {:a 2, :dur #xt/duration "PT10S"}]}]]))
          "sum of durations grouped")

    (t/is (= [{}]
             (tu/query-ra '[:group-by {:columns [{sum-dur (sum dur)}]}
                            [:table {:rows [{:dur nil}]}]]))
          "sum of null durations")

    (t/is (= [{}]
             (tu/query-ra '[:group-by {:columns [{sum-dur (sum dur)}]}
                            [:table {:rows []}]]))
          "sum of empty duration set")))

(t/deftest test-avg-duration-types
  (t/testing "AVG on duration types"
    (t/is (= [{:avg-dur #xt/duration "PT12S"}]
             (tu/query-ra '[:group-by {:columns [{avg-dur (avg dur)}]}
                            [:table {:rows [{:dur #xt/duration "PT10S"}
                                            {:dur #xt/duration "PT14S"}]}]]))
          "avg of durations")

    (t/is (= [{:a 1, :avg-dur #xt/duration "PT12S"}
              {:a 2, :avg-dur #xt/duration "PT15S"}]
             (tu/query-ra '[:group-by {:columns [a {avg-dur (avg dur)}]}
                            [:table {:rows [{:a 1, :dur #xt/duration "PT10S"}
                                            {:a 1, :dur #xt/duration "PT14S"}
                                            {:a 2, :dur #xt/duration "PT20S"}
                                            {:a 2, :dur #xt/duration "PT10S"}]}]]))
          "avg of durations grouped")

    (t/is (= [{}]
             (tu/query-ra '[:group-by {:columns [{avg-dur (avg dur)}]}
                            [:table {:rows [{:dur nil}]}]]))
          "avg of null durations")

    (t/is (= [{}]
             (tu/query-ra '[:group-by {:columns [{avg-dur (avg dur)}]}
                            [:table {:rows []}]]))
          "avg of empty duration set")))

(t/deftest test-ordered-set-agg-emits-a-row-for-a-group-with-no-values
  ;; the validity buffer doubles from 128 bytes, so an unwritten trailing slot only falls outside
  ;; it when the groups that did get written exactly fill a power of two
  (let [group-count 1024
        rows (conj (vec (for [g (range group-count), _ [1 2]] {:a g, :b 20}))
                   {:a group-count, :b nil})
        res (tu/query-ra [:group-by {:columns ['a {'med (list 'percentile_cont 0.5 ['b {:direction :asc}])}]}
                          [:table {:rows rows}]])]
    (t/is (= (inc group-count) (count res)))
    (t/is (nil? (:med (first (filter #(= group-count (:a %)) res)))))))

(t/deftest test-aggregate-filter
  (t/testing "filtered and unfiltered aggregates side by side"
    (t/is (= #{{:a 1, :total 3, :active 2, :active-sum 50}
               {:a 2, :total 2, :active 1, :active-sum 40}}
             (set (tu/query-ra '[:group-by {:columns [a
                                             {total (count b)}
                                             {active (count b {:filter (> b 15)})}
                                             {active-sum (sum b {:filter (> b 15)})}]}
                                 [:table {:rows [{:a 1 :b 10}
                                                 {:a 1 :b 20}
                                                 {:a 1 :b 30}
                                                 {:a 2 :b 5}
                                                 {:a 2 :b 40}]}]])))))

  (t/testing "a group where no row passes the filter"
    (t/is (= #{{:a 1, :cnt 0}
               {:a 2, :cnt 2, :sm 50, :mn 20, :mx 30, :av 25.0}}
             (set (tu/query-ra '[:group-by {:columns [a
                                             {cnt (count b {:filter (> b 15)})}
                                             {sm (sum b {:filter (> b 15)})}
                                             {mn (min b {:filter (> b 15)})}
                                             {mx (max b {:filter (> b 15)})}
                                             {av (avg b {:filter (> b 15)})}]}
                                 [:table {:rows [{:a 1 :b 5}
                                                 {:a 1 :b 8}
                                                 {:a 2 :b 20}
                                                 {:a 2 :b 30}]}]])))))

  (t/testing "COUNT(DISTINCT x) FILTER counts distinct values among the rows that passed"
    (t/is (= [{:cnt-distinct 2}]
             (tu/query-ra '[:group-by {:columns [{cnt-distinct (count-distinct b {:filter (> b 15)})}]}
                            [:table {:rows [{:b 10} {:b 20} {:b 20} {:b 30} {:b 5}]}]]))))

  (t/testing "array-agg keeps a null from a row that passes the filter"
    (t/is (= [{:vs [nil 30]}]
             (tu/query-ra '[:group-by {:columns [{vs (array-agg b {:filter (> a 0)})}]}
                            [:table {:rows [{:a 1 :b nil} {:a 1 :b 30} {:a -1 :b 99}]}]]))))

  (t/testing "array-agg over a fully-filtered group is NULL, not an empty list"
    (t/is (= [{}]
             (tu/query-ra '[:group-by {:columns [{vs (array-agg b {:filter (> a 0)})}]}
                            [:table {:rows [{:a -1 :b 1} {:a -1 :b 2}]}]]))))

  (t/testing "filter with no GROUP BY at all"
    (t/is (= [{:cnt 2, :sm 50}]
             (tu/query-ra '[:group-by {:columns [{cnt (count b {:filter (> b 15)})}
                                        {sm (sum b {:filter (> b 15)})}]}
                            [:table {:rows [{:b 10} {:b 20} {:b 30}]}]]))))

  (t/testing "an ordered-set aggregate still emits a row for a trailing group the filter empties"
    (t/is (= #{{:a 1, :med 20.0} {:a 2}}
             (set (tu/query-ra '[:group-by {:columns [a {med (percentile_cont 0.5 [b {:direction :asc}] {:filter (> b 15)})}]}
                                 [:table {:rows [{:a 1 :b 20} {:a 1 :b 20} {:a 2 :b 5}]}]])))))

  (t/testing "filter predicate over a column not otherwise projected"
    (t/is (= [{:sm 20}]
             (tu/query-ra '[:group-by {:columns [{sm (sum b {:filter (== c "yes")})}]}
                            [:table {:rows [{:b 10 :c "no"} {:b 20 :c "yes"}]}]])))))

(t/deftest test-group-by-lists-holding-nulls
  (t/is (= [{:a [8 nil], :n 2}]
           (tu/query-ra '[:group-by {:columns [a {n (row-count)}]}
                          [::tu/pages [[{:a [8 nil]}, {:a [8 nil]}]]]]))))

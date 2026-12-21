(ns xtdb.expression-test
  (:require [clojure.string :as str]
            [clojure.test :as t]
            [clojure.test.check.clojure-test :as tct]
            [clojure.test.check.generators :as tcg]
            [clojure.test.check.properties :as tcp]
            [clojure.tools.logging :as log]
            [xtdb.error :as err]
            [xtdb.expression :as expr]
            [xtdb.test-util :as tu]
            [xtdb.time :as time]
            [xtdb.types :as types]
            [xtdb.vector.reader :as vr]
            [xtdb.vector.writer :as vw])
  (:import (java.math BigDecimal RoundingMode)
           (java.nio ByteBuffer)
           (java.time Duration Instant InstantSource LocalDate LocalDateTime LocalTime Period ZoneId ZonedDateTime)
           (java.time.temporal ChronoUnit)
           org.apache.arrow.vector.types.TimeUnit
           (xtdb.api.error Incorrect)
           (xtdb.arrow NullVector RelationReader Vector VectorIndirection$Mask VectorIndirection$Mask$Builder VectorReader)
           (xtdb.operator ProjectionSpec$Star SelectionSpec$Factory)
           (xtdb.time Interval)
           (xtdb.util StringUtil)))

(t/use-fixtures :each tu/with-allocator)

(defmethod expr/codegen-call [:dbg :any] [{:keys [tag], [arg-type] :arg-types}]
  {:return-type arg-type
   :->call-code (fn [[arg]]
                  `(doto ~arg
                     (->> pr-str (log/debugf "%s: %s" ~(if tag (format " (%s)" tag) "")))))})

(defn ->data-vecs []
  {:a (map double (range 1000))
   :b (map double (range 1000))
   :d (range 1000)
   :e (map #(format "%04d" %) (range 1000))})

(t/deftest test-simple-projection
  (with-open [in-rel (tu/open-rel (->data-vecs))]
    (letfn [(project [form]
              (let [input-types {:var-types {'a #xt/type :f64, 'b #xt/type :f64, 'd #xt/type :i64}, :param-types {}}
                    expr (expr/form->expr form input-types)]
                (with-open [projection (.open (expr/->expression-projection-spec expr input-types)
                                              tu/*allocator* {} vw/empty-args)
                            project-col (.project projection in-rel)]
                  (.getAsList project-col))))]

      (t/is (= (mapv (comp double +) (range 1000) (range 1000))
               (project '(+ a b))))

      (t/is (= (mapv (comp double -) (range 1000) (map (partial * 2) (range 1000)))
               (project '(- a (* 2.0 b)))))

      (t/is (= (mapv (comp double +) (range 1000) (range 1000) (repeat 2))
               (project '(:+ a (:+ b 2))))
            "support keywords")

      (t/is (= (mapv + (repeat 2) (range 1000))
               (project '(+ 2 d)))
            "mixing types")

      (t/is (= (repeat 1000 true)
               (project '(== a d)))
            "predicate")

      (t/is (= (mapv #(Math/sin ^double %) (range 1000))
               (project '(sin a)))
            "math")

      (t/is (= (interleave (map float (range)) (repeat 500 0))
               (project '(if (== 0 (mod a 2)) (/ a 2) 0)))
            "if")

      (t/is (anomalous? [:incorrect nil] (project '(vec a)))
            "cannot call arbitrary functions"))))

(t/deftest can-compile-simple-expression
  (with-open [in-rel (tu/open-rel (->data-vecs))]
    (letfn [(select-relation [form var-types args-map]
              (with-open [arg-rel (tu/open-args args-map)]
                (let [input-types {:var-types var-types,
                                   :param-types (->> (.getCols arg-rel)
                                                     (into {} (map (fn [[col-name ^VectorReader col]]
                                                                     [(symbol col-name) (.getType col)]))))}]
                  (with-open [selection-spec (-> (expr/->expression-selection-spec (expr/form->expr form input-types) input-types)
                                                 (.open tu/*allocator* {} arg-rel))]
                    (.getCardinality (.select selection-spec in-rel))))))]

      (t/testing "selector"
        (t/is (= 500 (select-relation '(>= a 500) '{a #xt/type :f64} {})))
        (t/is (= 500 (select-relation '(>= e "0500") '{e #xt/type :utf8} {}))))

      (t/testing "parameter"
        (t/is (= 500 (select-relation '(>= a ?a) '{a #xt/type :f64} {:a 500})))
        (t/is (= 500 (select-relation '(>= e ?e) '{e #xt/type :utf8} {:e "0500"})))))))

(t/deftest nil-selection-doesnt-yield-the-row
  (with-open [selection-spec (-> (expr/->expression-selection-spec (expr/form->expr '(and true nil) {}) {})
                                 (.open tu/*allocator* {} vw/empty-args))]
    (t/is (= 0
             (-> (.select selection-spec (vr/keyed-rel-reader {} 1))
                 (.toSelection)
                 (alength))))))

(t/deftest selection-masks-exactly-the-selected-rows-across-word-boundaries
  (let [input-types {:var-types '{sel #xt/type [:? :bool]}}
        expr (expr/form->expr 'sel input-types)
        selection-spec-factory (expr/->expression-selection-spec expr input-types)]
    (with-open [selection-spec (.open selection-spec-factory tu/*allocator* {} vw/empty-args)]
      (doseq [row-count [0 1 63 64 65 127 128 130]]
        (let [sels (for [idx (range row-count)]
                     (when-not (= 5 (mod idx 7))
                       (zero? (mod idx 3))))
              expected (keep-indexed (fn [idx sel] (when sel idx)) sels)]
          (with-open [in-rel (tu/open-rel {:sel sels})]
            (let [mask (.select selection-spec in-rel)]
              (t/is (= row-count (.getRowCount mask)) (str row-count " rows"))
              (t/is (= expected (vec (.toSelection mask))) (str row-count " rows")))))))))

(t/deftest an-opened-selection-spec-follows-each-batchs-column-types
  (let [input-types {:var-types '{a #xt/type :i64}}
        expr (expr/form->expr '(> a 1) input-types)]
    (with-open [selection-spec (-> (expr/->expression-selection-spec expr input-types)
                                   (.open tu/*allocator* {} vw/empty-args))]
      (doseq [[batch expected] [[{:a [1 2 3]} [1 2]]
                                [{:a [1.5 0.5 2.5]} [0 2]]
                                [{:a [3 nil 0]} [0]]
                                [{:a [0 5], :b ["x" "y"]} [1]]
                                [{:a [0 5], :b [1.5 2.5]} [1]]
                                [{:a [2 0]} [0]]]]
        (with-open [in-rel (tu/open-rel batch)]
          (t/is (= expected (vec (.toSelection (.select selection-spec in-rel))))
                (pr-str batch)))))))

(defn- mask-of ^VectorIndirection$Mask [n pred]
  (let [b (VectorIndirection$Mask$Builder. n)]
    (doseq [i (range n) :when (pred i)] (.add b i))
    (.build b)))

(t/deftest an-input-mask-keeps-only-the-rows-it-sets
  (let [input-types {:var-types '{a #xt/type [:? :i64]}}
        expr (expr/form->expr '(> a 1) input-types)
        n 130]
    (with-open [selection-spec (-> ^SelectionSpec$Factory (#'expr/->generated-selection-spec expr input-types)
                                   (.open tu/*allocator* {} vw/empty-args))]
      (doseq [[batch-name batch] {"i64" {:a (map #(when-not (= 5 (mod % 7)) (mod % 4)) (range n))}
                                  "f64" {:a (map #(when-not (= 5 (mod % 7)) (+ 0.5 (mod % 4))) (range n))}}
              [mask-name pred] {"none" (constantly false)
                                "all" (constantly true)
                                "every third" #(zero? (mod % 3))
                                "all but the first and last" #(< 0 % (dec n))}]
        (with-open [in-rel (tu/open-rel batch)]
          (let [mask (mask-of n pred)
                selected (.select selection-spec in-rel mask)]
            (t/is (= [n (filterv #(.isSet mask %) (.toSelection (.select selection-spec in-rel)))]
                     [(.getRowCount selected) (vec (.toSelection selected))])
                  (str batch-name ", " mask-name))))))))

(t/deftest an-opened-projection-spec-follows-each-batchs-column-types
  (let [input-types {:var-types '{a #xt/type :i64}}
        expr (expr/form->expr '(+ a 1) input-types)]
    (with-open [projection (-> (expr/->expression-projection-spec expr input-types)
                               (.open tu/*allocator* {} vw/empty-args))]
      (doseq [[batch expected] [[{:a [1 2]} [2 3]]
                                [{:a [1.5 0.5]} [2.5 1.5]]
                                [{:a [3 nil]} [4 nil]]
                                [{:a [4]} [5]]]]
        (with-open [in-rel (tu/open-rel batch)
                    out-vec (.project projection in-rel)]
          (t/is (= expected (.getAsList out-vec))
                (pr-str batch)))))))

(t/deftest a-fixed-width-projection-allocates-its-output-once-per-batch
  (let [input-types {:var-types '{a #xt/type [:? :i64]}}]
    (doseq [[form f] {'(+ a 1) inc
                      '(> a 5000) #(> % 5000)}
            [batch-name a] {"non-null" (range 10000)
                            "nullable" (map #(when (odd? %) %) (range 10000))}
            :let [expr (expr/form->expr form input-types)
                  msg (str form " " batch-name)]]
      (with-open [al (.newChildAllocator tu/*allocator* "projection" 0 Long/MAX_VALUE)
                  projection (-> (expr/->expression-projection-spec expr input-types)
                                 (.open al {} vw/empty-args))
                  in-rel (tu/open-rel {:a a})
                  out-vec (.project projection in-rel)]
        (t/is (= (map #(some-> % f) a) (.getAsList out-vec)) msg)
        (t/is (= (.getAllocatedMemory al) (.getPeakMemoryAllocation al)) msg)))))

(t/deftest an-expression-spec-recompiles-only-when-a-column-it-reads-changes-type
  (let [expr (expr/form->expr '(+ a c) {:var-types '{a #xt/type :i64, c #xt/type :i64}})
        var-syms (#'expr/->var-syms expr)
        emit-cache (#'expr/->emit-cache)
        !compiled-for (atom [])
        emit (fn [_expr {:keys [var-types]}]
               (swap! !compiled-for conj var-types))]
    (doseq [batch [{:a [1], :c [1]}
                   {:a [1], :c [1], :b ["x"]}
                   {:a [1], :c [1], :b [1.5]}
                   {:a [1.5], :c [1], :b [1.5]}
                   {:a [1.5], :c [1]}]]
      (with-open [in-rel (tu/open-rel batch)]
        (#'expr/emit-for-batch emit-cache emit expr var-syms {} in-rel)))

    (t/is (= '[{a #xt/type :i64, c #xt/type :i64}
               {a #xt/type :f64, c #xt/type :i64}]
             @!compiled-for))))

(defn project
  "Use to test an expression on some example documents. See also, project1.

  Usage: (project '(+ a b) [{:a 1, :b 2}, {:a 3, :b 4}]) ;; => [3, 7]"
  [expr docs]
  (let [docs (map-indexed #(assoc %2 :_id %1) docs)
        lp [:project {:projections [{'ret expr}]} [:table {:rows docs}]]]
    (mapv :ret (tu/query-ra lp {:default-tz #xt/zone "Z"}))))

(defn project1 [expr doc] (first (project expr [doc])))

(t/deftest test-variadic-and-or-94
  (t/is (= [true] (project '(and) [{}])))
  (t/is (= [false] (project '(or) [{}])))

  (t/is (= [true false] (project '(and x) [{:x true} {:x false}])))
  (t/is (= [true false] (project '(or x) [{:x true} {:x false}])))

  (t/is (= [true false false]
           (project '(and x y z)
                    [{:x true, :y true, :z true}
                     {:x false, :y true, :z true}
                     {:x true, :y true, :z false}])))

  (t/is (= [false true true]
           (project '(or x y z)
                    [{:x false, :y false, :z false}
                     {:x true, :y false, :z false}
                     {:x false, :y false, :z true}]))))

(t/deftest test-date-trunc-zoned-date-time
  (let [test-doc {:_id :foo,
                  :date (time/->instant #inst "2021-10-21T12:34:56.111111Z")
                  :zdt (-> (time/->zdt #inst "2021-08-21T12:34:56Z")
                           (.withZoneSameLocal (ZoneId/of "Europe/London")))}]
    (letfn [(simple-trunc [time-unit] (project1 (list 'date-trunc time-unit 'date) test-doc))]
      (t/is (= (time/->zdt #inst "2021-10-21T12:34:56.111111") (simple-trunc "MICROSECOND")))
      (t/is (= (time/->zdt #inst "2021-10-21T12:34:56.111") (simple-trunc "MILLISECOND")))
      (t/is (= (time/->zdt #inst "2021-10-21T12:34:56") (simple-trunc "SECOND")))
      (t/is (= (time/->zdt #inst "2021-10-21T12:34") (simple-trunc "MINUTE")))
      (t/is (= (time/->zdt #inst "2021-10-21T12:00") (simple-trunc "HOUR")))
      (t/is (= (time/->zdt #inst "2021-10-21") (simple-trunc "DAY")))
      (t/is (= (time/->zdt #inst "2021-10-18") (simple-trunc "WEEK")))
      (t/is (= (time/->zdt #inst "2021-10-01") (simple-trunc "MONTH")))
      (t/is (= (time/->zdt #inst "2021-10-01") (simple-trunc "QUARTER")))
      (t/is (= (time/->zdt #inst "2021-01-01") (simple-trunc "YEAR")))
      (t/is (= (time/->zdt #inst "2020-01-01") (simple-trunc "DECADE")))
      (t/is (= (time/->zdt #inst "2000-01-01") (simple-trunc "CENTURY")))
      (t/is (= (time/->zdt #inst "2000-01-01") (simple-trunc "MILLENNIUM"))))

    (t/is (= (-> (time/->zdt #inst "2021-08-21")
                 (.withZoneSameLocal (ZoneId/of "Europe/London")))
             (project1 '(date-trunc "DAY" zdt) test-doc))
          "timezone aware")

    (t/is (= (time/->zdt #inst "2021-10-21") (project1 '(date-trunc "DAY" date) test-doc)))

    (t/is (= (time/->zdt #inst "2021-10-21") (project1 '(date-trunc "DAY" (date-trunc "MINUTE" date)) test-doc)))))

(t/deftest test-date-trunc-local-date-time
  (t/testing "java.time.LocalDateTime"
    (let [ld (LocalDateTime/of 2022 4 3 12 34 56 789456999)
          trunc #(project1 (list 'date-trunc % 'date) {:date ld})]
      (t/is (= (LocalDateTime/of 2022 4 3 12 34 56 789456000) (trunc "MICROSECOND")))
      (t/is (= (LocalDateTime/of 2022 4 3 12 34 56 789000000) (trunc "MILLISECOND")))
      (t/is (= (LocalDateTime/of 2022 4 3 12 34 56) (trunc "SECOND")))
      (t/is (= (LocalDateTime/of 2022 4 3 12 34) (trunc "MINUTE")))
      (t/is (= (LocalDateTime/of 2022 4 3 12 0) (trunc "HOUR")))
      (t/is (= (LocalDateTime/of 2022 4 3 0 0) (trunc "DAY")))
      (t/is (= (LocalDateTime/of 2022 4 1 0 0) (trunc "MONTH")))
      (t/is (= (LocalDateTime/of 2022 1 1 0 0) (trunc "YEAR")))
      (t/is (= (LocalDateTime/of 2000 1 1 0 0) (trunc "MILLENNIUM")))
      (t/is (= (LocalDateTime/of 2000 1 1 0 0) (trunc "CENTURY")))
      (t/is (= (LocalDateTime/of 2020 1 1 0 0) (trunc "DECADE")))
      (t/is (= (LocalDateTime/of 2022 4 1 0 0) (trunc "QUARTER")))
      (t/is (= (LocalDateTime/of 2022 3 28 0 0) (trunc "WEEK"))))))

(t/deftest test-date-trunc-local-date
  (t/testing "java.time.LocalDate"
    (let [ld (LocalDate/of 2022 3 29)
          trunc #(project1 (list 'date-trunc % 'date) {:date ld})]
      (t/is (= (LocalDate/of 2022 3 29) (trunc "MICROSECOND")))
      (t/is (= (LocalDate/of 2022 3 29) (trunc "MILLISECOND")))
      (t/is (= (LocalDate/of 2022 3 29) (trunc "SECOND")))
      (t/is (= (LocalDate/of 2022 3 29) (trunc "MINUTE")))
      (t/is (= (LocalDate/of 2022 3 29) (trunc "HOUR")))
      (t/is (= (LocalDate/of 2022 3 29) (trunc "DAY")))
      (t/is (= (LocalDate/of 2022 3 1) (trunc "MONTH")))
      (t/is (= (LocalDate/of 2022 1 1) (trunc "YEAR")))
      (t/is (= (LocalDate/of 2022 1 1) (project1 '(date-trunc "YEAR" (date-trunc "MONTH" date)) {:date ld})))
      (t/is (= (LocalDate/of 2000 1 1) (trunc "MILLENNIUM")))
      (t/is (= (LocalDate/of 2000 1 1) (trunc "CENTURY")))
      (t/is (= (LocalDate/of 2020 1 1) (trunc "DECADE")))
      (t/is (= (LocalDate/of 2022 1 1) (trunc "QUARTER")))
      (t/is (= (LocalDate/of 2022 3 28) (trunc "WEEK"))))))

(t/deftest test-date-trunc-with-timezone-opt
  (let [test-doc {:_id :foo,
                  :date (-> (time/->zdt #inst "2001-02-16T20:38:40Z")
                            (.withZoneSameInstant (ZoneId/of "America/New_York")))}]

    (t/is (= #xt/zoned-date-time "2001-02-16T08:00-05:00[America/New_York]"
             (project1 (list 'date-trunc "DAY" 'date "Australia/Sydney") test-doc)))))

(t/deftest test-date-trunc-across-dst-transitions
  (t/are [^ZonedDateTime zdt field unit]
      (= (.truncatedTo zdt unit) (project1 (list 'date-trunc field 'date) {:date zdt}))

    ;; Sao Paulo skips 00:00-01:00 on this date
    (ZonedDateTime/of (LocalDateTime/of 2018 11 4 12 0) (ZoneId/of "America/Sao_Paulo")) "DAY" ChronoUnit/DAYS

    (-> (ZonedDateTime/of (LocalDateTime/of 2021 10 31 1 30) (ZoneId/of "Europe/London"))
        (.withEarlierOffsetAtOverlap))
    "HOUR" ChronoUnit/HOURS

    (-> (ZonedDateTime/of (LocalDateTime/of 2021 10 31 1 30) (ZoneId/of "Europe/London"))
        (.withLaterOffsetAtOverlap))
    "HOUR" ChronoUnit/HOURS))

(t/deftest test-date-trunc-interval
  (let [test-doc {:_id :foo,
                  :year-interval (Interval. (Period/of 1111 4 8) (Duration/parse "PT1H1M1.111111S"))
                  :interval (Interval. (Period/of 0 4 8) (Duration/parse "PT1H1M1.111111S"))}]

    (letfn [(trunc [time-unit] (project1 (list 'date-trunc time-unit 'interval) test-doc))]
      (t/is (= #xt/interval "P4M8DT1H1M1.111111S" (trunc "MICROSECOND")))
      (t/is (= #xt/interval "P4M8DT1H1M1.111S" (trunc "MILLISECOND")))
      (t/is (= #xt/interval "P4M8DT1H1M1S" (trunc "SECOND")))
      (t/is (= #xt/interval "P4M8DT1H1M" (trunc "MINUTE")))
      (t/is (= #xt/interval "P4M8DT1H" (trunc "HOUR")))
      (t/is (= #xt/interval "P4M8D" (trunc "DAY")))
      (t/is (= #xt/interval "P4M7D" (trunc "WEEK")))
      (t/is (= #xt/interval "P4M" (trunc "MONTH")))
      (t/is (= #xt/interval "P3M" (trunc "QUARTER"))))
    
    (letfn [(trunc [time-unit] (project1 (list 'date-trunc time-unit 'year-interval) test-doc))] 
      (t/is (= #xt/interval "P13332M" (trunc "YEAR")))
      (t/is (= #xt/interval "P13320M" (trunc "DECADE")))
      (t/is (= #xt/interval "P13200M" (trunc "CENTURY")))
      (t/is (= #xt/interval "P12000M" (trunc "MILLENNIUM"))))))

(t/deftest test-date-extract
  (letfn [(extract [part date-like] (project1 (list 'extract part 'date) {:date date-like}))
          (extract-all [part date-likes] (project (list 'extract part 'date) (map (partial array-map :date) date-likes)))]
    (t/testing "java.time.Instant"
      (let [inst (time/->instant #inst "2022-03-21T13:44:52.344")] 
        (t/is (= 52 (extract "SECOND" inst)))
        (t/is (= 44 (extract "MINUTE" inst)))
        (t/is (= 13 (extract "HOUR" inst)))
        (t/is (= 21 (extract "DAY" inst)))
        (t/is (= 3 (extract "MONTH" inst)))
        (t/is (= 2022 (extract "YEAR" inst)))))

    (t/testing "java.time.ZonedDateTime"
      (let [zdt (-> (time/->zdt #inst "2022-03-21T13:44:52.344")
                    (.withZoneSameLocal (ZoneId/of "Asia/Calcutta")))] 
        (t/is (= 52 (extract "SECOND" zdt)))
        (t/is (= 44 (extract "MINUTE" zdt)))
        (t/is (= 13 (extract "HOUR" zdt)))
        (t/is (= 21 (extract "DAY" zdt)))
        (t/is (= 3 (extract "MONTH" zdt)))
        (t/is (= 2022 (extract "YEAR" zdt)))))
    
    (t/testing "java.time.LocalDateTime"
      (let [ldt (LocalDateTime/of 2022 4 3 12 34 56 789456999)]
        (t/is (= 56 (extract "SECOND" ldt)))
        (t/is (= 34 (extract "MINUTE" ldt)))
        (t/is (= 12 (extract "HOUR" ldt)))
        (t/is (= 3 (extract "DAY" ldt)))
        (t/is (= 4 (extract "MONTH" ldt)))
        (t/is (= 2022 (extract "YEAR" ldt)))))

    (t/testing "java.time.LocalDate"
      (let [ld (LocalDate/of 2022 03 21)]
        (t/is (anomalous? [:unsupported nil
                           #"Extract \"SECOND\" not supported for type date"]
                          (extract "SECOND" ld)))
        (t/is (= 21 (extract "DAY" ld)))
        (t/is (= 3 (extract "MONTH" ld)))
        (t/is (= 2022 (extract "YEAR" ld)))))

    (t/testing "mixed types"
      (let [dates [(time/->instant #inst "2022-03-22T13:44:52.344")
                   (-> (time/->zdt #inst "2021-02-23T21:19:10.692")
                       (.withZoneSameLocal (ZoneId/of "Asia/Calcutta")))
                   (LocalDate/of 2020 04 18)]] 
        (t/is (= [22 23 18] (extract-all "DAY" dates)))
        (t/is (= [3 2 4] (extract-all "MONTH" dates)))
        (t/is (= [2022 2021 2020] (extract-all "YEAR" dates))))))) 

(t/deftest test-interval-extract
  (letfn [(extract [part interval-val] (project1 (list 'extract part 'interval) {:interval interval-val}))]
    (let [itvl (Interval. (Period/of 1 4 8) (Duration/parse "PT3H10M12.1S"))]
      (t/is (= 12 (extract "SECOND" itvl)))
      (t/is (= 10 (extract "MINUTE" itvl)))
      (t/is (= 3 (extract "HOUR" itvl)))
      (t/is (= 8 (extract "DAY" itvl)))
      (t/is (= 4 (extract "MONTH" itvl)))
      (t/is (= 1 (extract "YEAR" itvl))))

    (let [itvl (Interval. (Period/of -1 -4 -8) (Duration/parse "PT-59M-59.5S"))]
      (t/is (= [0 0 -1 -8 -4 -1]
               (mapv #(extract % itvl) ["SECOND" "MINUTE" "HOUR" "DAY" "MONTH" "YEAR"]))
            "the time part floors to whole seconds before splitting"))))

(t/deftest test-time-extract
  (letfn [(extract [part time-val] (project1 (list 'extract part 'time) {:time time-val}))]
    (let [tm (LocalTime/of 3 23 20)]
      (t/is (= 20 (extract "SECOND" tm)))
      (t/is (= 23 (extract "MINUTE" tm)))
      (t/is (= 3 (extract "HOUR" tm)))

      (t/is (anomalous? [:unsupported nil
                         #"Extract \"DAY\" not supported for type time without timezone"]
                        (extract "DAY" tm)))

      (t/is (anomalous? [:unsupported nil
                         #"Extract \"TIMEZONE_HOUR\" not supported for type time without timezone"]
                        (extract "TIMEZONE_HOUR" tm))))))

(t/deftest test-timezone-extract
  (letfn [(extract [part value] (project1 (list 'extract part 'value) {:value value}))]
    (t/testing "java.time.ZonedDateTime"
      (let [zdt (-> (time/->zdt #inst "2022-03-21T13:44:52.344")
                    (.withZoneSameLocal (ZoneId/of "Asia/Calcutta")))]
        (t/is (= 5 (extract "TIMEZONE_HOUR" zdt)))
        (t/is (= 30 (extract "TIMEZONE_MINUTE" zdt)))))
    
    (t/testing "java.time.Instant"
      (let [inst (time/->instant #inst "2022-03-21T13:44:52.344")]
        (t/is (= 0 (extract "TIMEZONE_HOUR" inst)))
        (t/is (= 0 (extract "TIMEZONE_MINUTE" inst))))) 

    (t/testing "type that doesn't support timezone fields"
      (let [ld (LocalDate/of 2022 03 21)]
        (t/is (anomalous? [:unsupported nil
                           #"Extract \"TIMEZONE_HOUR\" not supported for type date"]
                          (extract "TIMEZONE_HOUR" ld)))
        (t/is (anomalous? [:unsupported nil
                           #"Extract \"TIMEZONE_MINUTE\" not supported for type date"]
                          (extract "TIMEZONE_MINUTE" ld)))))))

(defn run-projection [^RelationReader rel form]
  (let [var-types (->> (.getCols rel)
                       (into {} (map (fn [[col-name ^VectorReader col]]
                                       [(symbol col-name) (.getType col)]))))
        input-types {:var-types var-types, :param-types {}}
        expr (expr/form->expr form input-types)]
    (with-open [projection (.open (expr/->expression-projection-spec expr input-types)
                                  tu/*allocator* {} vw/empty-args)
                out-ivec (.project projection rel)]
      {:res (.toList out-ivec #xt/key-fn :kebab-case-keyword)
       :res-type (.getType out-ivec)})))

(t/deftest test-nils
  (with-open [rel (tu/open-rel {:x [1 1 nil nil]
                                :y [2 nil 2 nil]})]
    (t/is (= [3 nil nil nil]
             (-> (run-projection rel '(+ x y))
                 :res)))))

(t/deftest test-method-too-large-147
  (letfn [(run-test [form]
            (with-open [rel (tu/open-rel {:a [1 nil 3]
                                          :b [1.2 5.3 nil]
                                          :c [2 nil 8]
                                          :d [3.4 nil 5.3]
                                          :e [8 5 3]})]
              (-> (run-projection rel form)
                  :res)))]

    ;; SLT select2

    (t/is (= [63.0 nil nil]
             (run-test '(+ a (* b 2) (* c 3) (* d 4) (* e 5)))))

    (t/is (= [1 5.3 3]
             (run-test '(coalesce a b c d e))))

    (t/is (= [false nil true]
             (run-test '(and (<> (coalesce a b c d e) 0)
                             (> c d)
                             (or (<= c (- d 2)) (>= c (+ d 2)))))))))

(t/deftest test-variadics
  (letfn [(run-test [f x y z]
            (with-open [rel (tu/open-rel [{:x x, :y y, :z z}])]
              (-> (run-projection rel (list f 'x 'y 'z))
                  :res first)))]

    (t/is (= 6 (run-test '+ 1 2 3)))
    (t/is (= 1 (run-test '- 4 2 1)))
    (t/is (true? (run-test '< 1 2 4)))
    (t/is (false? (run-test '> 4 1 2)))))

(t/deftest test-numeric-errors-503
  (t/is (thrown-with-msg? RuntimeException #"division by zero"
                          (project1 '(/ a 0) {:a 5})))
  (t/is (thrown-with-msg? RuntimeException #"division by zero"
                          (project1 '(/ a 0.0) {:a 5})))
  (t/is (thrown-with-msg? RuntimeException #"division by zero"
                          (project1 '(/ a 0) {:a 5.0})))
  (t/is (thrown-with-msg? RuntimeException #"overflow"
                          (project1 '(+ a 9223372036854775807) {:a 9223372036854775807})))
  (t/is (thrown-with-msg? RuntimeException #"overflow"
                          (project1 '(- a -9223372036854775807) {:a 9223372036854775807}))))

(defn- project-mono-value [f-sym val vec-type]
  (with-open [rel (vr/keyed-rel-reader {"s" (tu/open-vec vec-type [val])} 1)]
    (-> (run-projection rel (list f-sym 's))
        :res
        first)))

(t/deftest test-character-length
  (letfn [(len [s] (project1 (list 'character-length 'a) {:a s}))]
    (t/are [s]
        (= (.count (.codePoints s)) (len s))

      ""
      "a"
      "hello"
      "😀")

    (t/is (= nil (len nil)))))

(tct/defspec character-length-is-equiv-to-code-point-count-prop
  (tcp/for-all [^String s tcg/string]
    (= (.count (.codePoints s)) (project1 '(character-length a) {:a s}))))

(tct/defspec octet-length-is-equiv-to-byte-count-prop
  (tcp/for-all [^String s tcg/string]
    (= (alength (.getBytes s "utf-8")) (project1 '(octet-length a) {:a s}))))

(t/deftest test-octet-length
  (letfn [(len [s vec-type]
            (project-mono-value 'octet-length s vec-type))]
    (t/are [s] (= (alength (.getBytes s "utf-8")) (len s #xt/type :utf8) (len (.getBytes s) #xt/type :varbinary))
      ""
      "a"
      "hello"
      "😀")
    (t/is (= nil (len nil #xt/type :null)))))

(t/deftest test-length
  (letfn [(length [test-val] (project1 (list 'length 'a) {:a test-val}))]
    (t/testing "calling length on strings"
      (t/is (= 5 (length "hello")))
      (t/is (= 0 (length "")))
      (t/is (= 1 (length "a")))
      (t/is (= 1 (length "😀"))))
    
    (t/testing "calling length on varbinary"
      (t/is (= 0 (length (byte-array []))))
      (t/is (= 2 (length (byte-array [-33 -44]))))
      (t/is (= 1 (length (byte-array [-33])))))
    
    (t/testing "calling length on lists"
      (t/is (= 0 (length [])))
      (t/is (= 1 (length [""])))
      (t/is (= 4 (length ["a" 1 3 :5]))))
    
    (t/testing "calling length on sets"
      (t/is (= (length #{}) 0))
      (t/is (= (length #{:a}) 1))
      (t/is (= (length #{"1" "2"}) 2)))
    
    (t/testing "calling length on structs"
      (t/is (= 0 (length {})))
      (t/is (= 1 (length {:a 1})))
      (t/is (= 3 (length {:a 1 :b 2 :c 3})))
      (t/is (= 2 (length {:a 1 :b 2 :c nil}))))))

(t/deftest test-struct-length-handles-absents
  (with-open [rel (tu/open-rel [{:x {:xa (byte 42)}}
                                {:x {:xa (byte 42), :xb (byte 41)}}
                                {:x {:xb (byte 41)}}
                                {:x {:xa nil :xb nil}}])]
    (t/is (= {:res [1 2 1 0], :res-type #xt/type :i32}
             (run-projection rel '(length x))))))

(t/deftest test-like
  (t/are [s ptn expected-result]
      (= expected-result (project1 '(like a b) {:a s, :b ptn}))

    "" "" true
    "a" "" false
    "a" "a" true
    "a" "b" false
    "a" "_" true
    "a" "_a" false
    "a" "%" true
    "a" "_%" true
    "a" "__%" false

    "." "_" true
    ".." ".." true
    ".*" ".." false

    "foobar" "fo%" true
    "foobar" "%ar" true
    "foobar" "%f__b%" true

    "foobar" "foo" false
    "foobar" "__foobar" false
    "foobar" "%foobar" true
    "foobar" "%foobar%" true

    "%%" "%_" true
    "%%" "___" false
    "%___%" "%" true
    "%__" "%_%" true

    "" nil nil
    "a" nil nil
    nil nil nil
    nil "%" nil

    "A" "a" false
    "a" "A" false
    "A" "%" true)

  (t/testing "literal projection"
    (t/is (project1 (list 'like 's "%.+%ar") {:s "foo .+ bar"}))))

(t/deftest test-ilike
  (t/are [s ptn expected-result]
      (= expected-result (project1 '(ilike a b) {:a s, :b ptn}))

    "A" "a" true
    "a" "A" true
    "FooBar" "foo%" true
    "FooBar" "%BAR" true
    "FooBar" "f_ob_r" true
    "FooBar" "foo" false
    "ÉCOLE" "école" true
    ".*" ".." false

    "a" nil nil
    nil "%" nil)

  (t/is (true? (project1 (list 'ilike 's "%BAR") {:s "foo .+ bar"}))
        "literal pattern"))

(t/deftest test-like-regex
  (t/are [s ptn expected-result]
      (= expected-result (project1 '(like-regex a b "") {:a s, :b ptn}))

    "" "" true
    "a" "" true

    "a" "a" true
    "a" "b" false

    "a" "_" false
    "a" "_a" false
    "a" "%" false
    "a" "_%" false
    "a" "__%" false

    "a" "." true
    "a" ".+" true
    "a" ".*" true

    nil nil nil
    "a" nil nil
    nil nil nil
    nil "%" nil

    "foo" "foo" true
    "foo" "^foo$" true
    "foo" "f" true
    "foo" "oo" true
    "foo" "ooo" false
    "foo" "^fo$" false
    "foo" ".*(f|o).*" true
    "foo" "(f|d).*" true
    "foo" "(o|d).*" true
    "foo" "^(o|d).*" false

    "." "." true
    "." "\\." true
    ".+" "^.+$" true
    ".+" "^\\.\\+$" true
    ".+" "^.\\+$" true
    "+" "\\+" true
    "aaaa" "^.+$" true

    "A" "a" false)

  (t/testing "flags"
    (t/are [s ptn flags expected-result]
        (= expected-result (project1 (list 'like-regex 'a 'b flags) {:a s, :b ptn}))

      "" "" "i" true
      "A" "a" "i" true
      "ABCD" "a" "i" true
      "a\nB\nc" "^B$" "" false
      "a\nB\nc" "^B$" "m" true
      "a\nB\nc" "^b$" "m" false
      "a\nB\nc" "^b$" "mi" true
      "a\nB\nc" "^b$" "im" true
      "a\nB\nc" "^b$" "i  zz\nm" true

      "a\nB\nc" "a.B.c" "" false
      "a\nB\nc" "a.B.c" "s" true
      "a\nB\nc" "a.b.c" "s" false
      "a\nB\nc" "a.b.c" "is" true))

  (t/testing "literal projection"
    (t/is (project1 (list 'like-regex 's ".+ar" "") {:s "foo bar"}))))

(t/deftest test-binary-like
  (let [p 37
        u 95]

    (t/are [s ptn expected-result]
        (= expected-result (project1 '(like a b) {:a (some-> s byte-array), :b (some-> ptn byte-array)}))

      [] [] true

      [0] [] false
      [0] [0] true
      [0] [1] false
      [0] [u] true
      [0] [u 0] false
      [0] [p] true
      [0] [u p] true
      [0] [u u p] false

      ;; 46 = . for re collision tests
      ;; * = 42
      [46] [u] true
      [46 46] [46 46] true
      [46 42] [46 46] false

      [64 33 -33 -100] [64 33 -33 p] true

      [] nil nil
      [0] nil nil
      nil [p] nil)

    (t/testing "literal projection"
      (t/is (project1 (list 'like 's (byte-array [p -33 -44])) {:s (byte-array [-22 -21 -21 -33 -44])})))))

(t/deftest test-like-on-newline-str-regress
  (t/is (not (project1 '(like a b) {:a "\n", :b ""}))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec binary-like-is-equiv-to-string-like-on-utf8-prop
  (tcp/for-all [^String s tcg/string
                ^String ptn (tcg/fmap str/join (tcg/vector (tcg/elements [tcg/string (tcg/return "_") (tcg/return "%")])))]
    (= (project1 '(like a b) {:a s, :b ptn})
       (project1 '(like a b) {:a (.getBytes s "utf-8"), :b (.getBytes ptn "utf-8")}))))

(t/deftest test-trim
  (t/testing "leading trims of $"
    (t/are [s expected] (= expected (project1 '(trim-leading a b) {:a s, :b "$"}))

      "" ""
      " " " "
      "a" "a"
      "a$" "a$"
      "$a" "a"
      "$$a" "a"
      "$$$" ""
      "$a$" "a$"
      "a$a" "a$a"
      "$a$a$" "a$a$"

      nil nil))

  (t/testing "trailing trims of $"
    (t/are [s expected] (= expected (project1 '(trim-trailing a b) {:a s, :b "$"}))

      "" ""
      " " " "
      "a" "a"
      "$a" "$a"
      "a$" "a"
      "a$$" "a"
      "$$$" ""
      "$a$" "$a"
      "a$a" "a$a"
      "$a$a$" "$a$a"

      nil nil))

  (t/testing "both trims of $"
    (t/are [s expected]
        (= expected (project1 '(trim a b) {:a s, :b "$"}))

      "" ""
      " " " "
      "a" "a"
      "$a" "a"
      "a$" "a"
      "$$a" "a"
      "a$$" "a"
      "$$$" ""
      "$a$" "a"
      "a$a" "a$a"
      "$a$a$" "a$a"

      nil nil))

  (t/testing "null trim char returns null"
    (t/are [trim-fn s expected]
        (= expected (project1 (list trim-fn 'a 'b) {:a s, :b nil}))

      'trim "a" nil
      'trim nil nil

      'trim-leading "a" nil
      'trim-leading nil nil

      'trim-trailing "a" nil
      'trim-trailing nil nil))

  (t/testing "extended char plane trim"
    (t/are [s trim-char expected]
        (= expected (project1 '(trim a b) {:a s, :b trim-char}))
      "" "😎" ""
      "😎a" "😎" "a"
      "😎a" "😎" "a")))

(defn- all-whitespace-to-spaces
  "all whitespace to space, regex replace misses some stuff,
  there are java chars that are considered 'isWhitespace' not match by regex \\s."
  [s]
  (str/join (remove #(Character/isWhitespace ^Character %) s)))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec sql-trim-is-equiv-to-java-trim-on-space-prop
  (tcp/for-all [s (tcg/fmap (comp all-whitespace-to-spaces str/join) (tcg/vector (tcg/elements [tcg/string (tcg/return " ")])))]
    (and
     (= (str/trim s) (project1 '(trim a b) {:a s, :b " "}))
     (= (str/triml s) (project1 '(trim-leading a b) {:a s, :b " "}))
     (= (str/trimr s) (project1 '(trim-trailing a b) {:a s, :b " "})))))

(defn- btrim [trim-fn bin trim-octet]
  (some-> (project1 (list trim-fn 'a 'b) {:a (some-> bin byte-array), :b (some-> trim-octet vector byte-array)})
          expr/resolve-bytes
          vec))

(t/deftest test-binary-trim
  (t/testing "leading trims of 0"
    (t/are [bin expected]
        (= expected (btrim 'trim-leading bin 0))

      [] []
      ;; \space
      [32] [32]
      [42] [42]
      [42 0] [42 0]
      [0 42] [42]
      [0 0 42] [42]
      [0 0 0] []
      [0 42 0] [42 0]
      [42 0 42] [42 0 42]
      [0 42 0 42 0] [42 0 42 0]

      nil nil))

  (t/testing "trailing trims of 0"
    (t/are [bin expected]
        (= expected (btrim 'trim-trailing bin 0))

      [] []
      [32] [32]
      [42] [42]
      [0 42] [0 42]
      [42 0] [42]
      [42 0 0] [42]
      [0 0 0] []
      [0 42 0] [0 42]
      [42 0 42] [42 0 42]
      [0 42 0 42 0] [0 42 0 42]

      nil nil))

  (t/testing "both trims of 0"
    (t/are [bin expected]
        (= expected (btrim 'trim bin 0))

      [] []
      [32] [32]
      [42] [42]
      [0 42] [42]
      [42 0] [42]
      [0 0 42] [42]
      [42 0 0] [42]
      [0 0 0] []
      [0 42 0] [42]
      [42 0 42] [42 0 42]
      [0 42 0 42 0] [42 0 42]

      nil nil))

  (t/testing "null trim octet returns null"
    (t/are [trim-fn bin expected]
        (= expected (btrim trim-fn bin nil))

      'trim [42] nil
      'trim nil nil

      'trim-leading [42] nil
      'trim-leading nil nil

      'trim-trailing [42] nil
      'trim-trailing nil nil))

  (t/testing "numeric octet is permitted"
    ;; no defined behaviour for bigint / bigdec
    (t/are [trim-fn bin octet expected]
        (= expected (some-> (project1 (list trim-fn 'a 'b) {:a (some-> bin byte-array), :b octet})
                            expr/resolve-bytes
                            vec))

      'trim nil (byte 0) nil
      'trim nil (int 0) nil
      'trim nil (short 0) nil
      'trim nil (long 0) nil
      'trim nil (float 0) nil
      'trim nil (double 0) nil

      'trim-leading nil (byte 0) nil
      'trim-leading nil (int 0) nil
      'trim-leading nil (short 0) nil
      'trim-leading nil (long 0) nil
      'trim-leading nil (float 0) nil
      'trim-leading nil (double 0) nil

      'trim-trailing nil (byte 0) nil
      'trim-trailing nil (int 0) nil
      'trim-trailing nil (short 0) nil
      'trim-trailing nil (long 0) nil
      'trim-trailing nil (float 0) nil
      'trim-trailing nil (double 0) nil

      'trim [0 42 0] (byte 0) [42]
      'trim [0 42 0] (int 0) [42]
      'trim [0 42 0] (short 0) [42]
      'trim [0 42 0] (long 0) [42]
      'trim [0 42 0] (float 0) [42]
      'trim [0 42 0] (double 0) [42]

      'trim-leading [0 42 0] (byte 0) [42 0]
      'trim-leading [0 42 0] (int 0) [42 0]
      'trim-leading [0 42 0] (short 0) [42 0]
      'trim-leading [0 42 0] (long 0) [42 0]
      'trim-leading [0 42 0] (float 0) [42 0]
      'trim-leading [0 42 0] (double 0) [42 0]

      'trim-trailing [0 42 0] (byte 0) [0 42]
      'trim-trailing [0 42 0] (int 0) [0 42]
      'trim-trailing [0 42 0] (short 0) [0 42]
      'trim-trailing [0 42 0] (long 0) [0 42]
      'trim-trailing [0 42 0] (float 0) [0 42]
      'trim-trailing [0 42 0] (double 0) [0 42])))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec bin-trim-is-equiv-to-str-trim-on-utf8-prop
  (tcp/for-all [^String s (tcg/fmap (comp all-whitespace-to-spaces str/join) (tcg/vector (tcg/elements [tcg/string (tcg/return " ")])))]
    (and
     (= (str/trim s)
        (String. (byte-array (btrim 'trim (.getBytes s "utf-8") 32)) "utf-8"))
     (= (str/triml s)
        (String. (byte-array (btrim 'trim-leading (.getBytes s "utf-8") 32)) "utf-8"))
     (= (str/trimr s)
        (String. (byte-array (btrim 'trim-trailing (.getBytes s "utf-8") 32)) "utf-8")))))

(t/deftest test-upper
  (t/are [s expected]
      (= expected (project1 '(upper a) {:a s}))
    nil nil
    "" ""
    " " " "
    "a" "A"
    "aa" "AA"
    "AA" "AA"))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec upper-is-equiv-to-java-upper-prop
  (tcp/for-all [^String s tcg/string]
    (= (.toUpperCase s) (project1 '(upper a) {:a s}))))

(t/deftest test-lower
  (t/are [s expected]
      (= expected (project1 '(lower a) {:a s}))
    nil nil
    "" ""
    " " " "
    "A" "a"
    "AA" "aa"
    "aa" "aa"))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec lower-is-equiv-to-java-lower-prop
  (tcp/for-all [^String s tcg/string]
    (= (.toLowerCase s) (project1 '(lower a) {:a s}))))

(t/deftest concat-test
  (t/are [s1 s2 expected]
      (= expected (project1 '(concat a b) {:a s1, :b s2}))

    nil nil nil
    "" nil nil
    nil "" nil
    "" "" ""
    "a" "b" "ab")

  (t/is (= ["a1__" "a2__"] (project '(concat a "__") [{:a "a1"}, {:a "a2"}]))
        "resets position of literal buffer"))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec concat-equiv-to-str-prop
  (tcp/for-all [s1 tcg/string
                s2 tcg/string]
    (= (str s1 s2) (project1 '(concat a b) {:a s1 :b s2}))))

(defn- bconcat [b1 b2]
  (some-> (project1 '(concat a b) {:a (some-> b1 byte-array),
                                   :b (some-> b2 byte-array)})
          expr/resolve-bytes
          vec))

(t/deftest bin-concat-test
  (t/are [b1 b2 expected]
      (= expected (bconcat b1 b2))
    nil nil nil
    [] nil nil
    nil [] nil
    [] [] []
    [42] [32] [42 32]))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec bin-concat-equiv-to-str-concat-on-utf8-prop
  (tcp/for-all [^String s1 tcg/string
                ^String s2 tcg/string]
    (= (str s1 s2) (String. (byte-array (bconcat (.getBytes s1 "utf-8") (.getBytes s2 "utf-8"))) "utf-8"))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec variadic-str-concat-prop
  (tcp/for-all [^String strs (tcg/vector tcg/string 2 99)]
    (= (apply str strs) (project1 (list* 'concat strs) {}))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec variadic-bin-concat-prop
  (tcp/for-all [^bytes barrs (tcg/vector tcg/bytes 2 99)]
    (= (vec (apply concat barrs)) (vec (expr/resolve-bytes (project1 (list* 'concat barrs) {}))))))

(t/deftest position-test
  (t/are [pos-fn s1 s2 expected]
      (= expected (project1 (list pos-fn 'a 'b) {:a s1, :b s2}))

    'position nil nil nil
    'position nil "" nil
    'position "" nil nil

    'position "" "" 1
    'octet-position "" "" 1

    'position "a" "" 0
    'position "" "a" 1
    'position "a" "a" 1
    'position "b" "a" 0

    'octet-position "a" "" 0
    'octet-position "" "a" 1
    'octet-position "a" "a" 1
    'octet-position "b" "a" 0

    'position "😎" "😎" 1
    'position "😎" "a😎" 2
    'position "😎" "🌝😎" 2

    'octet-position "😎" "😎" 1
    'octet-position "😎" "a😎" 2
    'octet-position "😎" "aa😎" 3
    'octet-position "😎" "🌝😎" 5))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec position-is-codepoint-count-from-idx-prop
  (tcp/for-all [s1 tcg/string
                s2 tcg/string]
    (let [pos (project1 '(position a b) {:a s2, :b s1})]
      (if-some [i (str/index-of s1 s2)]
        (= pos (inc (Character/codePointCount (str s1) (int 0) (int i))))
        (zero? pos)))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec position-is-equiv-to-idx-of-on-ascii-prop
  (tcp/for-all [s1 tcg/string-ascii
                s2 tcg/string-ascii]
    (let [pos (project1 '(position a b) {:a s2, :b s1})]
      (if-some [i (str/index-of s1 s2)]
        (= pos (inc i))
        (zero? pos)))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec position-on-octet-is-equiv-to-idx-of-on-ascii-prop
  (tcp/for-all [s1 tcg/string-ascii
                s2 tcg/string-ascii]
    (let [pos (project1 '(octet-position a b) {:a s2, :b s1})]
      (if-some [i (str/index-of s1 s2)]
        (= pos (inc i))
        (zero? pos)))))

(t/deftest binary-position-test
  (t/are [b1 b2 expected]
      (= expected (project1 '(octet-position a b) {:a (some-> b1 byte-array), :b (some-> b2 byte-array)}))
    nil nil nil
    [] [] 1
    [42] [] 0
    [] [42] 1
    [42] [42] 1
    [43] [42] 0
    [42] [43] 0
    [-44 21] [-32 -44 -21] 0
    [-44 -21] [-32 -44 -21] 2))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec binary-position-equiv-to-octet-position-prop
  (tcp/for-all [^String s1 tcg/string
                ^String s2 tcg/string]
    (= (project1 '(octet-position a b) {:a s1, :b s2})
       (project1 '(octet-position a b) {:a (.getBytes s1 "utf-8"), :b (.getBytes s2 "utf-8")}))))

(t/deftest substring-test
  (t/are [s pos len expected]
      (= expected (project1 '(substring s pos len) {:s s, :pos pos, :len len}))

    "" -1 0 ""
    "" 0 0 ""
    "" 1 0 ""
    "" 1 1 ""
    "" 1 2 ""

    "a" -1 0 ""
    "a" -1 1 ""
    "a" -1 2 ""
    "a" -1 3 "a"

    "a" 1 0 ""
    "a" 1 1 "a"
    "a" 1 2 "a"

    "🌝😎😎" 2 2 "😎😎"
    "f😎😎bar" 1 1 "f"
    "f😎😎bar" 2 1 "😎"
    "f😎😎bar" 2 100 "😎😎bar"

    "1234567890" 3 8 "34567890"
    "1234567890" 4 3 "456"

    "string" 2 2147483646 "tring"
    "string" -10 2147483646 "string"))

(t/deftest negative-substring-length-test
  (t/is (anomalous? [:incorrect nil #"Negative substring length"] (project1 '(substring "" 0 -1) {}))))

(t/deftest substring-nils-test
  (doseq [a ["" nil]
          b [1 nil]
          c [1 nil]
          :when (not (and a b c))]
    (t/is (nil? (project1 '(substring a b c) {:a a, :b b, :c c})))))

(defn- utf8len [^String s] (StringUtil/utf8Length (ByteBuffer/wrap (.getBytes s "utf-8"))))

(defn- substring-args-gen [string-gen]
  (tcg/bind string-gen
            (fn [s] (tcg/tuple (tcg/return s)
                               (tcg/choose 1 (inc (utf8len s)))
                               (tcg/choose 0 (utf8len s))))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec substring-with-no-len-is-equiv-to-remaining-str-prop
  (tcp/for-all [[s i] (substring-args-gen tcg/string)]
    (= (project1 '(substring a b c) {:a s, :b i, :c (- (utf8len s) (dec i))})
       (project1 '(substring a b) {:a s, :b i}))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec substring-is-equiv-to-clj-on-ascii-when-idx-within-bounds-prop
  (tcp/for-all [[s i len] (substring-args-gen tcg/string-ascii)]
    (= (subs s (dec i) (min (+ (dec i) len) (count s)))
       (project1 '(substring a b c) {:a s, :b i, :c len}))))

(t/deftest bin-substring-test
  (t/are [s pos len expected]
      (= expected (vec (expr/resolve-bytes (project1 '(substring a b c) {:a (some-> s byte-array), :b pos, :c len}))))

    [] -1 0 []
    [] 0 0 []
    [] 1 0 []
    [] 1 1 []
    [] 1 2 []

    [0] -1 0 []
    [0] -1 1 []
    [0] -1 2 []
    [0] -1 3 [0]

    [0] 1 0 []
    [0] 1 1 [0]
    [0] 1 2 [0]

    [1 2 3 4 5 6 7 8 9 0] 3 8 [3 4 5 6 7 8 9 0]
    [1 2 3 4 5 6 7 8 9 0] 4 3 [4 5 6]

    [1 2 3 4 5] 2 2147483646 [2 3 4 5]
    [1 2 3 4 5] -10 2147483646 [1 2 3 4 5]))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec bin-substring-is-equiv-to-substring-on-ascii-prop
  (tcp/for-all [[s i len] (substring-args-gen tcg/string-ascii)]
    (= (vec (expr/resolve-bytes (project1 '(substring a b c) {:a (.getBytes ^String s "ascii"), :b i, :c len})))
       (vec (.getBytes ^String (project1 '(substring a b c) {:a s, :b i, :c len}) "ascii")))))

(t/deftest overlay-test
  (t/are [s1 s2 from len expected]
      (= expected (project1 '(overlay a b c d) {:a s1, :b s2, :c from, :d len}))

    "" "" 1 0 ""
    "" "" 1 1 ""
    "a" "b" 1 1 "b"
    "a" "b" 1 0 "ba"

    "foobar" "zzz" 1 0 "zzzfoobar"
    "foobar" "zzz" 1 1 "zzzoobar"
    "foobar" "zzz" 1 2 "zzzobar"
    "foobar" "zzz" 1 6 "zzz"
    "foobar" "zzz" 4 3 "foozzz"
    "foobar" "zzz" 4 4 "foozzz"

    "a" "bbb" 1 0 "bbba"
    "a" "bbb" 2 0 "abbb"

    "aaa" "" 1 1 "aa"

    "a" "bbb" 1 1 "bbb"

    "😎" "🌝😎" 1 1 "🌝😎"
    "🌝😎" "😎" 1 1 "😎😎"
    "🌝😎" "😎" 2 0 "🌝😎😎"))

(t/deftest overlay-negative-substring-length-test
  (t/is (anomalous? [:incorrect nil #"Negative substring length"] (project1 '(overlay "" "" 0 0) {}))))

(t/deftest overlay-nils-test
  (doseq [a ["" nil]
          b ["" nil]
          c [1 nil]
          d [1 nil]
          :when (not (and a b c d))]
    (t/is (nil? (project1 '(overlay a b c d) {:a a, :b b, :c c, :d d})))))

(defn- overlay-args-gen [string-gen]
  (-> string-gen
      (tcg/bind (fn [s]
                  (tcg/tuple
                   (tcg/return s)
                   (tcg/choose 0 (count s)))))
      (tcg/bind (fn [[s i]]
                  (tcg/tuple
                   (tcg/return s)
                   string-gen
                   (tcg/return (inc i))
                   (tcg/choose 0 (- (count s) i)))))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(tct/defspec overlay-is-equiv-to-ss-concat-on-ascii-prop
  (tcp/for-all [[s1 s2 i len] (overlay-args-gen tcg/string-ascii)]
    (= (str (subs s1 0 (dec i)) s2 (subs s1 (+ (dec i) len) (count s1)))
       (project1 '(overlay a b c d) {:a s1, :b s2, :c i, :d len}))))

(t/deftest binary-overlay-test
  (t/are [s1 s2 from len expected]
      (= expected (vec (expr/resolve-bytes (project1 '(overlay a b c d) {:a (some-> s1 byte-array), :b (some-> s2 byte-array), :c from, :d len}))))

    [] [] 1 0 []
    [] [] 1 1 []
    [0] [1] 1 1 [1]
    [0] [1] 1 0 [1 0]

    [0 1 2 3 4] [5 5 5] 1 0 [5 5 5 0 1 2 3 4]
    [0 1 2 3 4] [5 5 5] 1 1 [5 5 5 1 2 3 4]
    [0 1 2 3 4] [5 5 5] 1 2 [5 5 5 2 3 4]
    [0 1 2 3 4] [5 5 5] 1 5 [5 5 5]
    [0 1 2 3 4] [5 5 5] 3 3 [0 1 5 5 5]

    [0] [1 1 1] 1 0 [1 1 1 0]
    [0] [1 1 1] 2 0 [0 1 1 1]

    [0 0 0] [] 1 1 [0 0]
    [0] [1 1 1] 1 1 [1 1 1]))

(t/deftest binary-overlay-nils-tset
  (doseq [a [[] nil]
          b [[] nil]
          c [1 nil]
          d [1 nil]
          :when (not (and a b c d))]
    (t/is (nil? (project1 '(overlay a b c d) {:a (some-> a byte-array), :b (some-> b byte-array), :c c, :d d})))))

(tct/defspec binary-overlay-is-equiv-to-str-overlay-on-ascii-prop
  (tcp/for-all [[s1 s2 i len] (overlay-args-gen tcg/string-ascii)]
    (= (project1 '(overlay a b c d) {:a s1, :b s2, :c i, :d len})
       (String. (expr/resolve-bytes (project1 '(overlay a b c d) {:a (.getBytes ^String s1 "ascii"),
                                                                  :b (.getBytes ^String s2 "ascii"),
                                                                  :c i,
                                                                  :d len}))
                "ascii"))))

(tct/defspec overlay-len-default-is-len-of-placing-prop
  (tcp/for-all [[s1 s2 i] (overlay-args-gen tcg/string)]
    (= (project1 '(overlay a b c d) {:a s1, :b s2, :c i, :d (project1 '(character-length a) {:a s2})})
       (project1 '(overlay a b c (default-overlay-length b)) {:a s1, :b s2, :c i}))))

(tct/defspec binary-overlay-len-default-is-len-of-placing-prop
  (tcp/for-all [[s1 s2 i] (overlay-args-gen tcg/bytes)]
    (= (tu/->clj (project1 '(overlay a b c d) {:a s1, :b s2, :c i, :d (project1 '(octet-length a) {:a s2})}))
       (tu/->clj (project1 '(overlay a b c (default-overlay-length b)) {:a s1, :b s2, :c i})))))

(t/deftest test-math-functions
  (t/is (= [1.4142135623730951 1.8439088914585775 nil]
           (project '(sqrt x) [{:x 2} {:x 3.4} {:x nil}])))
  (t/is (= [0.9092974268256817 -0.2555411020268312 nil]
           (project '(sin x) [{:x 2} {:x 3.4} {:x nil}])))
  (t/is (= [2 3.4 5.0 nil]
           (project '(abs x) [{:x -2} {:x -3.4} {:x 5.0} {:x nil}])))
  (t/is (= [4.0 11.559999999999999 nil nil nil]
           (project '(power x y) [{:x -2 :y 2} {:x -3.4 :y 2.0} {:x 5.0 :y nil} {:x nil :y 2} {:x nil :y nil}])))
  (t/is (= [2.1760912590556813 nil]
           (project '(log10 x) [{:x 150} {:x nil}])))
  (t/is (= [4.0 nil nil nil]
           (project '(log y x) [{:x 16 :y 2} {:x nil :y 2} {:x 16 :y nil} {:x nil :y nil}])))
  (t/is (= [2.772588722239781 nil]
           (project '(ln x) [{:x 16} {:x nil}]))))

(t/deftest test-least-greatest
  (letfn [(run-test [form x y]
            (with-open [rel (tu/open-rel [{:x x, :y y}])]
              (-> (run-projection rel form)
                  :res first)))]
    (t/is (= 9 (run-test '(greatest x y) 1 9)))
    (t/is (= 1.0 (run-test '(least x y) 1.0 9.0)))

    (t/is (= nil (run-test '(least x y) nil 9.0)))

    (t/is (= nil (run-test '(greatest x y) 1.0 nil)))

    (t/testing "mixed temporal types"
      (t/is (= #xt/date "2020-08-02"
               (run-test '(least x y) #xt/date-time "2020-08-02T15:09:00" #xt/date "2020-08-02")))

      (t/is (= #xt/date-time "2020-08-01T15:09:00"
               (run-test '(least x y) #xt/date-time "2020-08-01T15:09:00" #xt/date "2020-08-02"))))))

(t/deftest test-random
  (t/is (= [true] (project '(<= 0.0 (random)) [{}])))
  (t/is (= [true] (project '(< (random) 1.0) [{}]))))

(t/deftest can-return-string-multiple-times
  (with-open [rel (tu/open-rel {:x [1 2 3]})]
    (t/is (= {:res ["foo" "foo" "foo"]
              :res-type #xt/type :utf8}
             (run-projection rel "foo")))))

(t/deftest test-cond
  (letfn [(run-test [expr xs]
            (with-open [rel (tu/open-rel {:x xs})]
              (run-projection rel expr)))]

    (t/is (= {:res ["big" "small" "tiny" "tiny"]
              :res-type #xt/type :utf8}
             (run-test '(cond (> x 100) "big", (> x 10) "small", "tiny")
                       [500 50 5 nil])))

    (t/is (= {:res ["big" "small" nil nil]
              :res-type #xt/type [:? :utf8]}
             (run-test '(cond (> x 100) "big", (> x 10) "small")
                       [500 50 5 nil])))))

(t/deftest test-let
  (t/is (= {:res [6 9 12 nil]
            :res-type #xt/type [:? :i64]}
           (with-open [rel (tu/open-rel {:x [1 2 3 nil]})]
             (run-projection rel '(let [y (* x 2)
                                        y (+ y 3)]
                                    (+ x y)))))))

(t/deftest test-case
  (t/is (= {:res ["x=1" "x=2" "none of the above" "none of the above"]
            :res-type #xt/type :utf8}
           (with-open [rel (tu/open-rel {:x [1 2 3 nil]})]
             (run-projection rel '(case (* x 2)
                                    2 "x=1"
                                    (+ x 2) "x=2"
                                    "none of the above"))))))

(t/deftest test-coalesce
  (letfn [(run-test [expr]
            (with-open [rel (tu/open-rel {:x ["x" nil nil]
                                          :y ["y" "y" nil]})]
              (run-projection rel expr)))]

    (t/is (= {:res ["x" "y" nil]
              :res-type #xt/type [:? :utf8]}
             (run-test '(coalesce x y))))

    (t/is (= {:res ["x" "lit" "lit"]
              :res-type #xt/type :utf8}
             (run-test '(coalesce x "lit" y))))

    (t/is (= {:res ["x" "y" "default"]
              :res-type #xt/type :utf8}
             (run-test '(coalesce x y "default"))))))

(t/deftest test-nullif
  (letfn [(run-test [expr]
            (with-open [rel (tu/open-rel {:x ["x" "y" nil "x"]
                                          :y ["y" "y" nil nil]})]
              (run-projection rel expr)))]

    (t/is (= {:res ["x" nil nil "x"]
              :res-type #xt/type [:? :utf8]}
             (run-test '(nullif x y))))))

(t/deftest test-mixing-numeric-types
  (letfn [(run-test [f x y]
            (with-open [rel (tu/open-rel [{:x x, :y y}])]
              (-> (run-projection rel (list f 'x 'y))
                  (update :res first))))]

    (t/is (= {:res 6, :res-type #xt/type :i32}
             (run-test '+ (int 4) (int 2))))

    (t/is (= {:res 6, :res-type #xt/type :i64}
             (run-test '+ (int 2) (long 4))))

    (t/is (= {:res 6, :res-type #xt/type :i16}
             (run-test '+ (short 2) (short 4))))

    (t/is (= {:res 6.5, :res-type #xt/type :f32}
             (run-test '+ (byte 2) (float 4.5))))

    (t/is (= {:res 6.5, :res-type #xt/type :f32}
             (run-test '+ (float 2) (float 4.5))))

    (t/is (= {:res 6.5, :res-type #xt/type :f64}
             (run-test '+ (float 2) (double 4.5))))

    (t/is (= {:res 6.5, :res-type #xt/type :f64}
             (run-test '+ (int 2) (double 4.5))))

    (t/is (= {:res -2, :res-type #xt/type :i32}
             (run-test '- (short 2) (int 4))))

    (t/is (= {:res 8, :res-type #xt/type :i16}
             (run-test '* (byte 2) (short 4))))

    (t/is (= {:res 2, :res-type #xt/type :i16}
             (run-test '/ (short 4) (byte 2))))

    (t/is (= {:res 2.0, :res-type #xt/type :f32}
             (run-test '/ (float 4) (int 2))))))

(t/deftest test-decimal-arithmetic-and-coersion
  (letfn [(run-test [f x y]
            (with-open [rel (tu/open-rel [{:x x, :y y}])]
              (-> (run-projection rel (list f 'x 'y))
                  (update :res first))))]
    ;; standard ops
    (t/is (= {:res 2.0M, :res-type #xt/type [:decimal 32 1 128]}
             (run-test '+ (bigdec 1.0) (bigdec 1.0))))

    (t/is (= {:res 2.01M, :res-type #xt/type [:decimal 32 2 128]}
             (run-test '+  (bigdec 1.01) (bigdec 1.0)))
          "differnt scales take the larger")

    (t/is (= {:res 0.0M, :res-type #xt/type [:decimal 32 1 128]}
             (run-test '- (bigdec 1.0) (bigdec 1.0))))
    (t/is (= {:res 0.5M, :res-type #xt/type [:decimal 32 6 128]}
             (run-test '/ (bigdec 1.0) (bigdec 2.0))))
    (t/is (= {:res 2.00M, :res-type #xt/type [:decimal 32 2 128]}
             (run-test '* (bigdec 1.0) (bigdec 2.0))))
    (t/is (= {:res false, :res-type #xt/type :bool}
             (run-test '> (bigdec 1.0) (bigdec 2.0))))

    (t/is (= {:res 61954235709850086879078532699846656405640394575840079131297.39935M,
              :res-type #xt/type [:decimal 64 5 256]}
             (run-test '+ (bigdec 1.0)
                       61954235709850086879078532699846656405640394575840079131296.39935M)))

    ;; LUB
    (t/is (= {:res 2.0M, :res-type #xt/type [:decimal 32 1 128]}
             (run-test '* (byte 1) (bigdec 2.0))))
    (t/is (= {:res 2.0M, :res-type #xt/type [:decimal 32 1 128]}
             (run-test '* (short 1) (bigdec 2.0))))
    (t/is (= {:res 2.0M, :res-type #xt/type [:decimal 32 1 128]}
             (run-test '* (int 1) (bigdec 2.0))))
    (t/is (= {:res 2.0M, :res-type #xt/type [:decimal 32 1 128]}
             (run-test '* (bigdec 2.0) (int 1))))
    (t/is (= {:res true, :res-type #xt/type :bool}
             (run-test '< (int 1) (bigdec 2.0))))
    (t/is (= {:res false, :res-type #xt/type :bool}
             (run-test '> (int 1) (bigdec 2.0))))
    (t/is (= {:res 3.0, :res-type #xt/type :f32}
             (run-test '+ (float 1.0) (bigdec 2.0))))
    (t/is (= {:res 3.0, :res-type #xt/type :f64}
             (run-test '+ (double 1.0) (bigdec 2.0))))
    (t/is (= {:res (double 9.0) :res-type #xt/type :f64}
             (run-test 'power (double 3.0) (bigdec 2.0))))

    (t/is (= {:res (double 3.0) :res-type #xt/type :f64}
             (run-test 'log (double 2.0) (bigdec 8.0))))

    ;; least + greatest

    (t/is (= {:res 2.0, :res-type #xt/type #{[:decimal 32 1 128] :f64}}
             (run-test 'least (bigdec 3.0) (double 2.0))))
    (t/is (= {:res 3.0, :res-type #xt/type #{[:decimal 32 1 128] :f64}}
             (run-test 'greatest (double 3.0) (bigdec 2.0))))

    (t/is (= {:res-type #xt/type #{[:decimal 32 1 128] [:decimal 32 2 128]},
              :res 1.0M}
             (run-test 'least (bigdec 1.0M) (bigdec 2.02))))

    ;; some edge cases

    (t/is (= {:res 1.0000000000000000000000000000001E+32M,
              :res-type #xt/type [:decimal 32 -1 128]}
             (run-test '+ (bigdec 1E+1M) (bigdec 1E+32M))))

    (t/is (thrown? RuntimeException
                   (run-test '+ (bigdec 1E+1M) (bigdec 1E+33M))))

    (t/is (= {:res 1001E+125M, :res-type #xt/type [:decimal 32 -125 128]}
             (run-test '+  (bigdec 1E+128M)  (bigdec 1E+125M))))

    (t/is (= {:res 2E+128M, :res-type #xt/type [:decimal 32 -128 128]}
             (run-test '+ (bigdec 1E+128M) (bigdec 1E+128M)))
          "negative scale")

    (t/testing "boundary cases"
      (t/testing "overflow"
        ;; largest power of 2 with 32 digits
        (let [boundary (-> (BigDecimal/valueOf 2) (.pow 106))]
          (t/is (thrown? RuntimeException
                         (run-test '+ boundary boundary))))
        (let [boundary (-> (BigDecimal/valueOf 2) (.pow 212))]
          (t/is (thrown? RuntimeException
                         (run-test '+ boundary boundary)))))

      (t/testing "underflow"
        (let [boundary (/ 1.0M (-> (BigDecimal/valueOf 2) (.pow 91)))]
          (t/is (thrown? RuntimeException
                         (run-test '/ boundary 2.0M)))))

      (t/testing "out of precision"
        (t/is (thrown? RuntimeException
                       (run-test '+ (bigdec 1E+1M) (bigdec 1E+65M))))))))

(t/deftest test-multi-decimal-arithmetic
  (letfn [(run-test [f xs yz]
            (with-open [rel (tu/open-rel {:x xs, :y yz})]
              (run-projection rel (list f 'x 'y))))]

    (t/is (= {:res [2.001M 2.0101M],
              :res-type #xt/type #{[:decimal 32 4 128] [:decimal 32 3 128]}}
             (run-test '+
                       [(bigdec 1.0) (bigdec 1.01)]
                       [(bigdec 1.001) (bigdec 1.0001)])))

    (t/is (= #xt/type [:decimal 64 5 256]
             (-> (run-test '+
                           [(bigdec 1.0) (bigdec 1.01)]
                           (repeat 2 61954235709850086879078532699846656405640394575840079131296.39935M))
                 :res-type)))

    (t/is (= {:res [0.0 0.010000000000000009], :res-type #xt/type :f64}
             (run-test '-
                       [(bigdec 1.0) (bigdec 1.01)]
                       (repeat 2 (double 1.0)))))

    (t/is (= {:res-type #xt/type #{[:decimal 32 1 128] [:decimal 32 2 128]},
              :res [0.0M 0.01M]}
             (run-test '-
                       [(bigdec 1.0) (bigdec 1.01)]
                       (repeat 2 1))))))


(t/deftest test-throws-on-overflow
  (letfn [(run-unary-test [f x]
            (with-open [rel (tu/open-rel [{:x x}])]
              (-> (run-projection rel (list f 'x))
                  (update :res first))))

          (run-binary-test [f x y]
            (with-open [rel (tu/open-rel [{:x x, :y y}])]
              (-> (run-projection rel (list f 'x 'y))
                  (update :res first))))]

    (t/is (thrown? RuntimeException
                   (run-binary-test '+ Integer/MAX_VALUE (int 4))))

    (t/is (thrown? RuntimeException
                   (run-binary-test '- Integer/MIN_VALUE (int 4))))

    (t/is (thrown? RuntimeException
                   (run-unary-test '- Integer/MIN_VALUE)))

    (t/is (thrown? RuntimeException
                   (run-binary-test '* Integer/MIN_VALUE (int 2))))

    #_ ; TODO this one throws IAE because that's what clojure.lang.Numbers/shortCast throws
    ;; the others are thrown by java.lang.Math/*Exact, which throw ArithmeticException
    (t/is (thrown? ArithmeticException
                   (run-unary-test '- (Short/MIN_VALUE))))))

(t/deftest test-mod
  (letfn [(run-mod [xs ys]
            (with-open [rel (tu/open-rel {:x xs, :y ys})]
              (run-projection rel '(mod x y))))]

    (t/testing "integers take the divisor's sign and the wider argument type"
      (doseq [[->x ->y res-type] [[short short #xt/type :i16]
                                  [int int #xt/type :i32]
                                  [int long #xt/type :i64]
                                  [long int #xt/type :i64]
                                  [long long #xt/type :i64]]]
        (t/is (= {:res [1 2 -2 -1], :res-type res-type}
                 (run-mod (map ->x [7 -7 7 -7]) (map ->y [3 3 -3 -3])))
              (str res-type))))

    (t/testing "floating point takes the divisor's sign and the wider argument type"
      (doseq [[->x ->y res-type] [[double double #xt/type :f64]
                                  [float float #xt/type :f32]
                                  [float double #xt/type :f64]
                                  [long double #xt/type :f64]
                                  [long float #xt/type :f32]]]
        (t/is (= {:res [2.0 0.5 -0.5 -2.0], :res-type res-type}
                 (run-mod (map ->x [7 -7 7 -7]) (map ->y [2.5 2.5 -2.5 -2.5])))
              (str res-type)))

      (doseq [[->x res-type] [[double #xt/type :f64]
                              [float #xt/type :f32]]]
        (t/is (= {:res [1.5 0.5 -0.5 -1.5], :res-type res-type}
                 (run-mod (map ->x [7.5 -7.5 7.5 -7.5]) [2 2 -2 -2]))
              (str res-type))))

    (t/testing "a zero divisor raises division-by-zero, whatever the dividend"
      (doseq [[x y] [[(int 7) (int 0)] [7 0]
                     [7.5 0.0] [7.5 -0.0] [(float 7.5) (float 0.0)] [7.5 0] [7 0.0]
                     [0.0 0.0] [##NaN 0.0] [##Inf 0.0] [##-Inf -0.0]]]
        (t/is (anomalous? [:incorrect ::expr/division-by-zero]
                          (run-mod [x] [y]))
              (pr-str [x y]))))

    (letfn [(->bits [xs] (mapv #(Double/doubleToLongBits (double %)) xs))
            (res-bits [x y] (->bits (:res (run-mod x y))))]
      (t/testing "a NaN argument, or an infinite dividend, gives NaN"
        (doseq [[x y] [[##NaN 2.0] [7.0 ##NaN] [##NaN ##Inf] [##Inf 2.0] [##-Inf -2.0] [##Inf ##Inf]
                       [(unchecked-float ##NaN) (float 2.0)] [(unchecked-float ##Inf) (float 2.0)]]]
          (t/is (= (->bits [##NaN]) (res-bits [x] [y]))
                (pr-str [x y]))))

      (t/is (= (->bits [7.0 ##Inf ##-Inf -7.0 0.0 -0.0])
               (res-bits [7.0 -7.0 7.0 -7.0 0.0 0.0] [##Inf ##Inf ##-Inf ##-Inf ##Inf ##-Inf]))
            "a finite dividend over an infinite divisor takes the floored result")

      (t/is (= {:res [Float/POSITIVE_INFINITY], :res-type #xt/type :f32}
               (run-mod [(float -7.0)] [(unchecked-float ##Inf)]))
            "an infinite f32 result")

      (t/is (= (->bits [0.0 -0.0 0.0 -0.0])
               (res-bits [-4.0 4.0 -0.0 0.0] [2.0 -2.0 2.0 -2.0]))
            "a zero result takes the divisor's sign"))

    (t/testing "a mod result feeds a comparison"
      (doseq [x [(int 7) 7 (float 7.5) 7.5]]
        (with-open [rel (tu/open-rel {:x [x]})]
          (t/is (= {:res [true], :res-type #xt/type :bool}
                   (run-projection rel '(> (mod x 2) 0)))
                (pr-str x)))))))

(defn- floored-mod-ref
  "Python's float `%`: the exact floored remainder, rounded once, a zero taking the divisor's sign."
  ^double [^double x ^double y]
  (cond
    (zero? y) (throw (err/incorrect ::expr/division-by-zero "division by zero"))
    (or (Double/isNaN x) (Double/isNaN y) (Double/isInfinite x)) Double/NaN
    (Double/isInfinite y) (cond (zero? x) (Math/copySign 0.0 y)
                                (= (pos? x) (pos? y)) x
                                :else y)
    :else (let [bx (BigDecimal. x)
                by (BigDecimal. y)
                r (.subtract bx (.multiply by (.divide bx by 0 RoundingMode/FLOOR)))]
            (if (zero? (.signum r))
              (Math/copySign 0.0 y)
              (.doubleValue r)))))

(defn- double-outcome [f x y]
  (try
    (Double/doubleToLongBits (f x y))
    (catch Incorrect e (::err/code (ex-data e)))))

(tct/defspec mod-double-is-the-floored-remainder-prop
  (tcp/for-all [x tcg/double, y tcg/double]
    (= (double-outcome floored-mod-ref x y)
       (double-outcome #(expr/mod-double %1 %2) x y))))

(defn- int-arg-gen [->int lo hi]
  (tcg/fmap ->int (tcg/one-of [(tcg/large-integer* {:min lo, :max hi})
                               (tcg/elements [lo hi -1 0 1])])))

(def ^:private mod-arg-types
  "In widening order: the LUB of any two is the later of them."
  [[:i8 (int-arg-gen byte Byte/MIN_VALUE Byte/MAX_VALUE)]
   [:i16 (int-arg-gen short Short/MIN_VALUE Short/MAX_VALUE)]
   [:i32 (int-arg-gen int Integer/MIN_VALUE Integer/MAX_VALUE)]
   [:i64 (int-arg-gen long Long/MIN_VALUE Long/MAX_VALUE)]
   [:f32 (tcg/fmap unchecked-float tcg/double)]
   [:f64 tcg/double]])

(tct/defspec mod-is-equiv-to-its-reference-cast-to-lub-prop
  (tcp/for-all [[x-idx y-idx x y] (tcg/let [x-idx (tcg/choose 0 5)
                                            y-idx (tcg/choose 0 5)
                                            x (second (nth mod-arg-types x-idx))
                                            y (second (nth mod-arg-types y-idx))]
                                    [x-idx y-idx x y])]
    (let [lub-k (first (nth mod-arg-types (max x-idx y-idx)))
          ->bits (fn [v]
                   (case lub-k
                     (:i8 :i16 :i32 :i64) (long v)
                     (:f32 :f64) (Double/doubleToLongBits (double v))))
          expected (try
                     {:res (->bits (case lub-k
                                     (:i8 :i16 :i32 :i64) (mod (long x) (long y))
                                     :f32 (unchecked-float (floored-mod-ref (double x) (double y)))
                                     :f64 (floored-mod-ref (double x) (double y))))
                      :res-type (case lub-k
                                  :i8 #xt/type :i8, :i16 #xt/type :i16, :i32 #xt/type :i32
                                  :i64 #xt/type :i64, :f32 #xt/type :f32, :f64 #xt/type :f64)}
                     (catch ArithmeticException _ ::expr/division-by-zero)
                     (catch Incorrect e (::err/code (ex-data e))))
          actual (try
                   (with-open [rel (tu/open-rel {:x [x], :y [y]})]
                     (-> (run-projection rel '(mod x y))
                         (update :res (comp ->bits first))))
                   (catch Incorrect e (::err/code (ex-data e))))]
      (= expected actual))))

(t/deftest test-polymorphic-columns
  (t/is (= {:res [1.2 1 3.4]
            :res-type #xt/type #{:f64 :i64}}
           (with-open [rel (tu/open-rel {:x [1.2 1 3.4]})]
             (run-projection rel 'x))))

  (t/is (= {:res [4.4 9.75]
            :res-type #xt/type #{:f64 :f32}}
           (with-open [rel (tu/open-rel {:x [1 1.5]
                                         :y [3.4 (float 8.25)]})]
             (run-projection rel '(+ x y)))))

  (t/is (= {:res [(float 4.4) nil nil nil]
            :res-type #xt/type #{:f64 :f32 :null}}
           (with-open [rel (tu/open-rel {:x [1 12 nil nil]
                                         :y [(float 3.4) nil 4.8 nil]})]
             (run-projection rel '(+ x y))))))

(t/deftest test-ternary-booleans
  (t/is (= [{:res [true false nil false false false nil false nil]
             :res-type #xt/type [:? :bool]}
            {:res [true true true true false nil true nil nil]
             :res-type #xt/type [:? :bool]}]
           (with-open [rel (tu/open-rel {:x [true true true false false false nil nil nil]
                                         :y [true false nil true false nil true false nil]})]
             [(run-projection rel '(and x y))
              (run-projection rel '(or x y))])))

  (t/is (= [{:res [false true nil]
             :res-type #xt/type [:? :bool]}
            {:res [true false false]
             :res-type #xt/type :bool}
            {:res [false true false]
             :res-type #xt/type :bool}
            {:res [false false true]
             :res-type #xt/type :bool}]
           (with-open [rel (tu/open-rel {:x [true false nil]})]
             [(run-projection rel '(not x))
              (run-projection rel '(true? x))
              (run-projection rel '(false? x))
              (run-projection rel '(nil? x))]))))

(t/deftest test-mixing-timestamp-types
  (letfn [(->ts-vec [time-unit, ^long value]
            (doto (tu/open-vec (types/->type [:timestamp-tz time-unit "UTC"]) [])
              (.writeLong value)))

          (->dur-vec [^TimeUnit time-unit, ^long value]
            (doto (tu/open-vec (types/->type [:duration time-unit]) [])
              (.writeLong value)))

          (test-projection [f-sym ->x-vec ->y-vec]
            (with-open [^Vector x-vec (->x-vec)
                        ^Vector y-vec (->y-vec)]
              (run-projection (vr/keyed-rel-reader {"x" x-vec, "y" y-vec} 1)
                              (list f-sym 'x 'y))))]

    (t/testing "ts/dur"
      (t/is (= {:res [(time/->zdt #inst "2021-01-01T00:02:03Z")]
                :res-type #xt/type [:timestamp-tz :second "UTC"]}
               (test-projection '+
                                #(->ts-vec :second (.getEpochSecond (time/->instant #inst "2021")))
                                #(->dur-vec :second 123))))

      (t/is (= {:res [(time/->zdt #inst "2021-01-01T00:00:00.123Z")]
                :res-type #xt/type [:timestamp-tz :milli "UTC"]}
               (test-projection '+
                                #(->ts-vec :second (.getEpochSecond (time/->instant #inst "2021")))
                                #(->dur-vec :milli 123))))

      (t/is (= {:res [(ZonedDateTime/parse "1970-01-01T00:02:34.000001234Z[UTC]")]
                :res-type #xt/type [:timestamp-tz :nano "UTC"]}
               (test-projection '+
                                #(->dur-vec :second 154)
                                #(->ts-vec :nano 1234))))

      (t/is (thrown-with-msg? RuntimeException  #"data exception - overflow error"
                              (test-projection '+
                                               #(->ts-vec :milli (- Long/MAX_VALUE 500))
                                               #(->dur-vec :second 1))))

      (t/is (= {:res [(time/->zdt #inst "2020-12-31T23:59:59.998Z")]
                :res-type #xt/type [:timestamp-tz :micro "UTC"]}
               (test-projection '-
                                #(->ts-vec :micro (time/instant->micros (time/->instant #inst "2021")))
                                #(->dur-vec :milli 2)))))

    (t/is (t/is (= {:res [(Duration/parse "PT23H59M59.999S")]
                    :res-type #xt/type [:duration :milli]}
                   (test-projection '-
                                    #(->ts-vec :milli (.toEpochMilli (time/->instant #inst "2021-01-02")))
                                    #(->ts-vec :milli (.toEpochMilli (time/->instant #inst "2021-01-01T00:00:00.001Z")))))))

    (t/testing "durations"
      (letfn [(->bigint-vec [^long value]
                (tu/open-vec [value]))

              (->float8-vec [^double value]
                (tu/open-vec [value]))]

        (t/is (= {:res [(Duration/parse "PT0.002001S")]
                  :res-type #xt/type [:duration :micro]}
                 (test-projection '+
                                  #(->dur-vec :micro 1)
                                  #(->dur-vec :milli 2))))

        (t/is (= {:res [(Duration/parse "PT-1.999S")]
                  :res-type #xt/type [:duration :milli]}
                 (test-projection '-
                                  #(->dur-vec :milli 1)
                                  #(->dur-vec :second 2))))

        (t/is (= {:res [(Duration/parse "PT0.002S")]
                  :res-type #xt/type [:duration :milli]}
                 (test-projection '*
                                  #(->dur-vec :milli 1)
                                  #(->bigint-vec 2))))

        (t/is (= {:res [(Duration/parse "PT10S")]
                  :res-type #xt/type [:duration :second]}
                 (test-projection '*
                                  #(->bigint-vec 2)
                                  #(->dur-vec :second 5))))

        (t/is (= {:res [(Duration/parse "PT0.000012S")]
                  :res-type #xt/type [:duration :micro]}
                 (test-projection '*
                                  #(->float8-vec 2.4)
                                  #(->dur-vec :micro 5))))

        (t/is (= {:res [(Duration/parse "PT3S")]
                  :res-type #xt/type [:duration :second]}
                 (test-projection '/
                                  #(->dur-vec :second 10)
                                  #(->bigint-vec 3))))))))

(t/deftest cast-duration-test
  (letfn [(run-cast [s col-type]
            (with-open [rel (tu/open-rel [{:x s}])]
              (run-projection rel (list 'cast 'x col-type))))]

    (t/is (= [(Duration/ofMillis 1000)]
             (:res (run-cast "1 SECOND" #xt/type [:duration :milli]))))

    (t/is (= [(Duration/ofNanos 15e8)]
             (:res (run-cast "1.5 SECOND" #xt/type [:duration :nano]))))

    (t/is (= [(Duration/ofMillis 990)]
             (:res (run-cast "0.99 second" #xt/type [:duration :micro]))))

    (t/is (= [(Duration/ofMillis (* 2 1000))]
             (:res (run-cast "PT2S" #xt/type [:duration :micro]))))

    (t/is (= [(Duration/ofMillis (* 1000 60))]
             (:res (run-cast "PT1M" #xt/type [:duration :milli]))))))

(t/deftest test-struct-literals
  (with-open [rel (tu/open-rel {:x [1.2 3.4]
                                :y [3.4 8.25]})]
    (t/is (= {:res [{:x 1.2, :y 3.4}
                    {:x 3.4, :y 8.25}]
              :res-type #xt/type [:struct {"x" :f64, "y" :f64}]}
             (run-projection rel '{:x x, :y y})))

    (t/is (= {:res [3.4 8.25], :res-type #xt/type :f64}
             (run-projection rel '(. {:x x, :y y} y))))

    (t/is (= {:res [nil nil], :res-type #xt/type :null}
             (run-projection rel '(. {:x x, :y y} z))))))

(t/deftest test-namespaced-struct-literals
  ;; everything's normalised by the time it hits the EE now
  (with-open [rel (tu/open-rel {:x$x [1.2 3.4]
                                :y$y [3.4 8.25]})]
    (t/is (= {:res [{:x/x 1.2, :y/y 3.4}
                    {:x/x 3.4, :y/y 8.25}]
              :res-type #xt/type [:struct {"x$x" :f64, "y$y" :f64}]}
             (run-projection rel '{:x$x x$x, :y$y y$y})))))

(t/deftest test-nested-structs
  (with-open [rel (tu/open-rel {:y [1.2 3.4]})]
    (t/is (= {:res [{:x {:y 1.2}}
                    {:x {:y 3.4}}]
              :res-type #xt/type [:struct {"x" [:struct {"y" :f64}]}]}
             (run-projection rel '{:x {:y y}})))

    (t/is (= {:res [{:y 1.2} {:y 3.4}]
              :res-type #xt/type [:struct {"y" :f64}]}
             (run-projection rel '(. {:x {:y y}} x))))

    (t/is (= {:res [1.2 3.4]
              :res-type #xt/type :f64}
             (run-projection rel '(.. {:x {:y y}} x y))))))

(t/deftest test-struct-equals
  (t/is (= true (project1 '(== {} {}) {})))
  (t/is (= false (project1 '(== {:a 1, :b 2} {:a 1, :b 2, :c 3}) {})))
  (t/is (= false (project1 '(== {:a 1, :b 2, :c 3} {:a 1, :b 2} ) {})))

  (t/is (= true (project1 '(== {:a 1, :b 2, :c 3} {:a 1, :b 2, :c 3}) {})))
  (t/is (= false (project1 '(== {:a 1, :b 2, :c 4} {:a 1, :b 2, :c 3}) {})))
  (t/is (= true (project1 '(== {:a 1, :b 2, :c 3} {:a 1, :b 2, :c 3.0}) {})))
  (t/is (= false (project1 '(== {:a 1, :b 2, :c 2.5} {:a 1, :b 2, :c 3.0}) {})))

  (t/is (= nil (project1 '(== {:a 1, :b 2, :c nil} {:a 1, :b 2, :c 3.0}) {})))
  (t/is (= false (project1 '(== {:a 1, :b 3, :c nil} {:a 1, :b 2, :c 3.0}) {}))))


(t/deftest test-struct-not-equals
  (t/is (= false (project1 '(<> {} {}) {})))
  (t/is (= true (project1 '(<> {:a 1, :b 2} {:a 1, :b 2, :c 3}) {})))
  (t/is (= true (project1 '(<> {:a 1, :b 2, :c 3} {:a 1, :b 2}) {})))

  (t/is (= false (project1 '(<> {:a 1, :b 2, :c 3} {:a 1, :b 2, :c 3}) {})))
  (t/is (= true (project1 '(<> {:a 1, :b 2, :c 4} {:a 1, :b 2, :c 3}) {})))
  (t/is (= false (project1 '(<> {:a 1, :b 2, :c 3} {:a 1, :b 2, :c 3.0}) {})))
  (t/is (= true (project1 '(<> {:a 1, :b 2, :c 2.5} {:a 1, :b 2, :c 3.0}) {})))

  (t/is (= nil (project1 '(<> {:a 1, :b 2, :c nil} {:a 1, :b 2, :c 3.0}) {})))
  (t/is (= true (project1 '(<> {:a 1, :b 3, :c nil} {:a 1, :b 2, :c 3.0}) {}))))

(t/deftest test-lists
  (t/testing "simple lists"
    (with-open [rel (tu/open-rel {:x [1.2 3.4]
                                  :y [3.4 8.25]})]
      (t/is (= {:res [[1.2 3.4 10.0]
                      [3.4 8.25 10.0]]
                :res-type #xt/type [:list :f64]}
               (run-projection rel '[x y 10.0])))

      (t/is (= {:res [[1.2 3.4] [3.4 8.25]]
                :res-type #xt/type [:list [:? :f64]]}
               (run-projection rel '[(nth [x y] 0)
                                     (nth [x y] 1)])))))

  (t/testing "nil idxs"
    (with-open [rel (tu/open-rel {:x [1.2 3.4]
                                  :y [0 nil]})]
      (t/is (= {:res [1.2 nil]
                :res-type #xt/type [:? :f64]}
               (run-projection rel '(nth [x] y))))))

  (t/testing "index out of bounds"
    (with-open [rel (tu/open-rel {:x [1.2 3.4]})]
      (t/is (= {:res [nil nil], :res-type #xt/type [:? :f64]}
               (run-projection rel '(nth [x] -1)))))

    (with-open [rel (tu/open-rel {:x [1.2 3.4]})]
      (t/is (= {:res [nil nil], :res-type #xt/type [:? :f64]}
               (run-projection rel '(nth [x] 1))))))

  (t/testing "might not be lists"
    (with-open [rel (tu/open-rel {:x [12.0
                                      [1 2 3]
                                      [4 5]
                                      "foo"]})]
      (t/is (= {:res [nil 2 5 nil]
                :res-type #xt/type [:? :i64]}
               (run-projection rel '(nth x 1))))))

  (t/testing "Nested expr"
    (t/is (= [42] (project1 '[(+ 1 a)] {:a 41})))))

(t/deftest a-column-of-empty-lists-compares-as-a-literal-does-5948
  (with-open [rel (tu/open-rel {:xs [[] []]})]
    (t/is (= #xt/type [:list :nothing]
             (.getType (.vectorForOrNull rel "xs")))
          "the column's element type is the lattice bottom, which is what makes this test cover anything")

    (t/are [form expected] (= expected (:res (run-projection rel form)))
      '(== xs [])     [true true]
      '(== xs [1])    [false false]
      '(<> xs [])     [false false]
      '(=== xs [])    [true true]
      '(=== xs [1])   [false false]
      '(== xs xs)     [true true]))

  (t/testing "an element written as null heals to `Null`, an empty list does not"
    (with-open [rel (tu/open-rel {:xs [[nil]]})]
      (t/is (= #xt/type [:list :null] (.getType (.vectorForOrNull rel "xs"))))
      (t/is (= [nil] (:res (run-projection rel '(== xs [nil])))))))

  (t/testing "a null list leaves the element type at the bottom"
    (with-open [rel (tu/open-rel {:xs [nil []]})]
      (t/is (= #xt/type [:? :list :nothing]
               (.getType (.vectorForOrNull rel "xs"))))
      (t/is (= [nil true] (:res (run-projection rel '(== xs []))))))))

(t/deftest a-null-struct-row-never-reaches-its-valueless-field-5948
  (with-open [rel (vr/keyed-rel-reader {"s" (tu/open-vec #xt/type [:struct {"a" :nothing}] [nil])} 1)]
    (t/is (= #xt/type [:? :struct {"a" :nothing}]
             (.getType (.vectorForOrNull rel "s")))
          "the field's type is the lattice bottom, which is what makes this test cover anything")

    (t/are [form expected-type expected-res] (= [expected-type expected-res]
                                                ((juxt :res-type :res) (run-projection rel form)))
      '(. s a) #xt/type :null [nil]
      '(== s s) #xt/type [:? :bool] [nil]
      '(=== s s) #xt/type :bool [true])))

(t/deftest indexing-a-column-of-empty-lists-yields-null-5948
  (with-open [rel (tu/open-rel {:xs [[] []]})]
    (t/are [form] (= [nil nil] (:res (run-projection rel form)))
      '(nth xs 0)
      '(nth xs 1)
      '(nth xs -1))))

(t/deftest a-struct-field-holding-an-empty-list-compares-5948
  (with-open [rel (tu/open-rel {:s [{:xs []}]})]
    (t/is (= [true] (:res (run-projection rel '(== s s))))
          "struct comparison recurses into the field, so the bottom is reached one level down")))

(t/deftest a-star-struct-cannot-carry-the-bottom-to-a-read-5948
  (with-open [inner (vr/keyed-rel-reader {"a" (doto (NullVector. false 0)
                                                (.writeUndefined)
                                                (.writeUndefined))}
                                         2)
              star (.open (ProjectionSpec$Star. #xt/type [:struct {"a" :nothing}])
                          tu/*allocator* {} vw/empty-args)
              s (.project star inner)
              out (Vector/open tu/*allocator* #xt/type [:struct {"a" :nothing}])]

    (t/is (= #xt/type [:struct {"a" :nothing}] (.getType s))
          "the premise: rows present, child still at the bottom")
    (t/is (= 2 (.getValueCount s)))
    (t/is (false? (.isNull s 0)))

    (let [copier (.rowCopier s out)]
      (dotimes [idx 2] (.copyRow copier idx)))

    (t/is (= #xt/type [:struct {"a" :null}] (.getType out))
          "copying is what heals it - the child's rowCopier writes a real null")

    (let [rel (vr/keyed-rel-reader {"s" out} 2)]
      (t/is (= [nil nil] (:res (run-projection rel '(== s s))))
            "3VL: the only field is null on both sides, so the comparison is unknown")
      (t/is (= [nil nil] (:res (run-projection rel '(. s a))))))))

(t/deftest test-list-equal
  (t/is (= true (project1 '(== [] []) {})))
  (t/is (= false (project1 '(== [1 2] [1 2 3]) {})))
  (t/is (= false (project1 '(== [1 2 3] [1 2]) {})))

  (t/is (= true (project1 '(== [1 2 3] [1 2 3]) {})))
  (t/is (= false (project1 '(== [1 2 4] [1 2 3]) {})))
  (t/is (= true (project1 '(== [1 2 3] [1 2 3.0]) {})))
  (t/is (= false (project1 '(== [1 2 2.5] [1 2 3.0]) {})))

  (t/is (= nil (project1 '(== [1 2 nil] [1 2 3.0]) {})))
  (t/is (= false (project1 '(== [1 3 nil] [1 2 3.0]) {})))

  (t/is (= true (project1 '(== [[1 2] [3 4]] [[1 2] [3 4]]) {})))

  (t/testing "strictly-typed list equality"
    (t/is (true? (project1 '(=== [nil] [nil]) {})))
    (t/is (false? (project1 '(=== [1 2 3] [1 2 3.0]) {})))))

(t/deftest test-list-diff
  (t/is (= false (project1 '(<> [] []) {})))
  (t/is (= true (project1 '(<> [1 2] [1 2 3]) {})))
  (t/is (= true (project1 '(<> [1 2 3] [1 2]) {})))

  (t/is (= false (project1 '(<> [1 2 3] [1 2 3]) {})))
  (t/is (= true (project1 '(<> [1 2 4] [1 2 3]) {})))
  (t/is (= false (project1 '(<> [1 2 3] [1 2 3.0]) {})))
  (t/is (= true (project1 '(<> [1 2 2.5] [1 2 3.0]) {})))

  (t/is (= nil (project1 '(<> [1 2 nil] [1 2 3.0]) {})))
  (t/is (= true (project1 '(<> [1 3 nil] [1 2 3.0]) {})))

  (t/is (= false (project1 '(<> [[1 2] [3 4]] [[1 2] [3 4]]) {}))))

(t/deftest test-sets
  (t/is (= #{1 2 3}
           (project1 'a
                     {:a #{1 2 3}})))

  #_ ; TODO `=` on sets
  (t/is (= true
           (project1 '(== #{1 2 3} a)
                     {:a #{1 2 3}})))

  (t/is (= {:roles #{:a :b :c}}
           (project1 '{:roles roles} {:roles #{:a :b :c}})))

  (t/is (= {:roles #{:a :b :c}}
           (project1 '{:roles #{:a role :c}} {:role :b}))))

(t/deftest test-mixing-prims-with-non-prims
  (with-open [rel (tu/open-rel {:x [{:a 42, :b 8}, {:a 12, :b 5}]})]
    (t/is (= {:res [{:a 42, :b 8, :sum 50}
                    {:a 12, :b 5, :sum 17}]
              :res-type #xt/type [:struct {"a" :i64, "b" :i64, "sum" :i64}]}
             (run-projection rel '{:a (. x a)
                                   :b (. x b)
                                   :sum (+ (. x a) (. x b))})))))

(t/deftest test-multiple-struct-legs
  (with-open [rel (tu/open-rel {:x [{:a 42}
                                    {:a 12, :b 5}
                                    {:b 10}
                                    {:a nil, :b 12}
                                    {:a 15, :b 25.0}
                                    10.0]})]
    (t/is (= {:res [{:a 42}
                    {:a 12, :b 5}
                    {:b 10}
                    {:b 12}
                    {:a 15, :b 25.0}
                    10.0]
              :res-type #xt/type #{:f64 [:struct {"a" [:? :i64],
                                                        "b" #{:i64 :null :f64}}]}}
             (run-projection rel 'x)))

    (t/is (= {:res [42 12 nil nil 15 nil]
              :res-type #xt/type [:? :i64]}
             (run-projection rel '(. x a))))

    (t/is (= {:res [{:xa 42}
                    {:xa 12, :xb 5}
                    {:xb 10}
                    {:xb 12}
                    {:xa 15, :xb 25.0}
                    {}],
              :res-type #xt/type [:struct {"xa" [:? :i64],
                                           "xb" #{:f64 :i64 :null}}]}
             (run-projection rel '{:xa (. x a),
                                   :xb (. x b)})))))

#_ ; FIXME #2448
(t/deftest test-least-upper-bound-upcast
  ;; when we have nested polymorphic values, two different types may live in the same key of a DUV
  ;; e.g. when we take the union of `[:list :i64]` and `[:list :f64]`, we get `[:list [:union #{:i64 :f64}]]`

  ;; (n.b. we could have opted for `[:union #{[:list :i64] [:list :f64]}]`, which is a stronger type,
  ;;  but this would lead to bigger type explosions)

  (t/is (= [[1] [1.5]]
           (project1 '[[1] [1.5]] {})))

  (t/is (= [[1 nil] [1.5 "foo"]]
           (project1 '[[1 nil] [1.5 "foo"]] {})))

  (with-open [rel (tu/open-rel {:x [true false]})]
    (t/is (= {:res [[1] [1.5]],
              :res-type '[:list [:union #{:i64 :f64}]]}
             (run-projection rel '(if x [1] [1.5])))))

  (with-open [rel (tu/open-rel {:x [{:a 5, :b 1}
                                    {:a "foo", :b 1}
                                    {:a 12.0, :b 5, :c 1}
                                    {:b 1.5}]})]
    (t/is (= {:res [5 "foo" 12.0 nil],
              :res-type '[:union #{:i64 :f64 :utf8 :null}]}
             (run-projection rel '(. x a)))))

  (with-open [rel (tu/open-rel {:x [{:a [5], :b 1}
                                    {:a [12.0], :b 5, :c 1}
                                    {:b 1.5}]})]
    (t/is (= {:res [[5] [12.0] nil],
              :res-type '[:union #{[:list [:union #{:i64 :f64}]] :null}]}
             (run-projection rel '(. x a))))))

(t/deftest test-mixing-composite-types
  (with-open [rel (tu/open-rel {:x [{:a 42}
                                    {:a 12.0, :b 5, :c [1 2 3]}
                                    {:b 10, :c [8 1.5]}
                                    {:a 15, :b 25}
                                    10.0]})]

    (t/is (= {:res [{:a 42, :sums [nil nil]}
                    {:a 12.0, :sums [17.0 7]}
                    {:sums [nil 11.5]}
                    {:a 15, :sums [40 nil]}
                    {:sums [nil nil]}],
              :res-type #xt/type [:struct {"a" #{:f64 :i64 :null},
                                           "sums" [:list #{:f64 :i64 :null}]}]}
             (run-projection rel '{:a (. x a),
                                   :sums [(+ (. x a) (. x b))
                                          (+ (. x b) (nth (. x c) 1))]})))))

(t/deftest absent-handling-2944
  (with-open [rel (vr/keyed-rel-reader {"x" (tu/open-vec #xt/type [:struct {"maybe-float" [:? :f64],
                                                                             "maybe-str" [:? :utf8]}]
                                                    [{}])}
                                       1)]

    (t/is (= {:res [nil], :res-type #xt/type [:? :f64]}
             (run-projection rel '(+ 42.0 (. x maybe-float)))))
    (t/is (= {:res [nil], :res-type #xt/type [:? :utf8]}
             (run-projection rel '(lower (. x maybe-str)))))
    (t/is (= {:res [nil], :res-type #xt/type [:? :utf8]}
             (run-projection rel '(upper (. x maybe-str)))))))

(t/deftest test-current-times-111
  (let [inst (Instant/parse "2022-01-01T01:23:45.678912345Z")
        utc-tz (ZoneId/of "UTC")
        utc-zdt (ZonedDateTime/ofInstant inst utc-tz)
        utc-zdt-micros (-> utc-zdt (.truncatedTo ChronoUnit/MICROS))
        la-tz (ZoneId/of "America/Los_Angeles")
        la-zdt (.withZoneSameInstant utc-zdt la-tz)
        la-zdt-micros (-> la-zdt (.truncatedTo ChronoUnit/MICROS))]
    (binding [expr/*clock* (InstantSource/fixed inst)]
      (letfn [(project-fn [form]
                (run-projection (vr/keyed-rel-reader {} 1) form))]
        (binding [expr/*default-tz* utc-tz]
          (t/testing "UTC"
            (t/is (= {:res [utc-zdt-micros]
                      :res-type #xt/type [:timestamp-tz :micro "UTC"]}
                     (project-fn '(current-timestamp)))
                  "current-timestamp")

            (t/is (= {:res [(.toLocalDate utc-zdt-micros)]
                      :res-type #xt/type [:date :day]}
                     (project-fn '(current-date)))
                  "current-date")

            (t/is (= {:res [(.toLocalTime utc-zdt-micros)]
                      :res-type #xt/type [:time-local :micro]}
                     (project-fn '(current-time)))
                  "current-time")

            (t/is (= {:res [(.toLocalTime utc-zdt-micros)]
                      :res-type #xt/type [:time-local :micro]}
                     (project-fn '(local-time)))
                  "local-time")

            (t/is (= {:res [(.toLocalDateTime utc-zdt-micros)]
                      :res-type #xt/type [:timestamp-local :micro]}
                     (project-fn '(local-timestamp)))
                  "local-timestamp")))

        (binding [expr/*default-tz* la-tz]
          (t/testing "LA"
            (t/is (= {:res [la-zdt-micros]
                      :res-type #xt/type [:timestamp-tz :micro "America/Los_Angeles"]}
                     (run-projection (vr/keyed-rel-reader {} 1) '(current-timestamp)))
                  "current-timestamp")

            ;; these two are where we may differ from the spec, due to Type's Date and Time types not supporting a TZ.
            ;; I've opted to return these as UTC to differentiate them from `local-date`, `local-time` and `local-timestamp` below.
            (t/is (= {:res [(.toLocalDate utc-zdt-micros)]
                      :res-type #xt/type [:date :day]}
                     (project-fn '(current-date)))
                  "current-date")

            (t/is (= {:res [(.toLocalTime utc-zdt-micros)]
                      :res-type #xt/type [:time-local :micro]}
                     (project-fn '(current-time)))
                  "current-time")

            (t/is (= {:res [(.toLocalDate la-zdt-micros)]
                      :res-type #xt/type [:date :day]}
                     (project-fn '(local-date)))
                  "local-date")

            (t/is (= {:res [(.toLocalTime la-zdt-micros)]
                      :res-type #xt/type [:time-local :micro]}
                     (project-fn '(local-time)))
                  "local-time")

            (t/is (= {:res [(.toLocalDateTime la-zdt-micros)]
                      :res-type #xt/type [:timestamp-local :micro]}
                     (project-fn '(local-timestamp)))
                  "local-timestamp")))

        (binding [expr/*default-tz* la-tz]
          (t/testing "timestamp precision"
            (t/is (= {:res [(-> la-zdt (.minusNanos 45))]
                      :res-type #xt/type [:timestamp-tz :nano "America/Los_Angeles"]}
                     (run-projection (vr/keyed-rel-reader {} 1) '(current-timestamp 7)))
                  "current-timestamp")

            (t/is (= {:res [(-> la-zdt-micros (.truncatedTo ChronoUnit/SECONDS) (.toLocalDateTime))]
                      :res-type #xt/type [:timestamp-local :second]}
                     (project-fn '(local-timestamp 0)))
                  "local-timestamp"))

          (t/testing "time precision"
            (t/is (= {:res [(-> utc-zdt (.truncatedTo ChronoUnit/MILLIS) (.toLocalTime))]
                      :res-type #xt/type [:time-local :milli]}
                     (project-fn '(current-time 3)))
                  "current-time")

            (t/is (= {:res [(-> la-zdt (.truncatedTo ChronoUnit/MILLIS) (.minusNanos 8e6) (.toLocalTime))]
                      :res-type #xt/type [:time-local :milli]}
                     (project-fn '(local-time 2)))
                  "local-time"))))))

  (t/deftest test-trim-array
    (t/are [expected expr variables]
        (= expected (project1 expr variables))

      nil '(trim-array nil nil) {}
      nil '(trim-array nil 42) {}
      nil '(trim-array [42] nil) {}

      [] '(trim-array [] 0) {}
      [42] '(trim-array [42] 0) {}
      [] '(trim-array [42] 1) {}
      [42] '(trim-array [42, 43] 1) {}
      [] '(trim-array [42, 43] 2) {}

      [] '(trim-array a 0) {:a []}
      nil '(trim-array a 0) {:a nil}
      [42] '(trim-array a 1) {:a [42, 43]})))

(t/deftest test-trim-array-offset-over-trim-exception
  (t/is (thrown-with-msg? RuntimeException #"Data exception - array element error\." (project1 '(trim-array [1 2 3] 4) {}))))

(t/deftest test-cast-numerics
  (letfn [(test-cast
            ([src tgt-type] (test-cast src tgt-type {}))
            ([src tgt-type opts] (project1 (list 'cast src tgt-type) opts)))]
    (t/is (= nil (test-cast nil #xt/type :i32)))

    (t/is (= nil (test-cast nil #xt/type :i64)))
    (t/is (= nil (test-cast nil #xt/type :i16)))
    (t/is (= nil (test-cast nil #xt/type :f32)))
    (t/is (= nil (test-cast nil #xt/type :f64)))

    (t/is (= 42 (test-cast 42 #xt/type :i32)))

    (t/is (= 42 (test-cast 42.0 #xt/type :i32)))
    (t/is (= 42 (test-cast 42.0 #xt/type :i16)))
    (t/is (= 42 (test-cast 42.0 #xt/type :i64)))

    (t/is (= 42.0 (test-cast 42 #xt/type :f32)))
    (t/is (= 42.0 (test-cast 42 #xt/type :f64)))

    (t/is (= 42 (test-cast 'a #xt/type :i32 {:a 42.0})))

    (t/is (= "42" (test-cast 42 #xt/type :utf8)))

    (t/is (= (byte 42) (test-cast "42" #xt/type :i8)))
    (t/is (= (short 42) (test-cast "42" #xt/type :i16)))
    (t/is (= (int 42) (test-cast "42" #xt/type :i32)))
    (t/is (= (long 42) (test-cast "42" #xt/type :i64)))
    (t/is (= (float 42) (test-cast "42" #xt/type :f32)))
    (t/is (= (double 42) (test-cast "42" #xt/type :f64)))

    (t/is (= true (test-cast 42 #xt/type :bool)))
    (t/is (= false (test-cast 0 #xt/type :bool)))))

(t/deftest test-numeric-cast-errors
  (letfn [(test-cast [v tgt-type] (project1 (list 'cast 'a tgt-type) {:a v}))]
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"128 is out of range for :i8"]
                      (test-cast 128 #xt/type :i8)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"40000 is out of range for :i16"]
                      (test-cast 40000 #xt/type :i16)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"3000000000 is out of range for :i32"]
                      (test-cast 3000000000 #xt/type :i32)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"1.0E20 is out of range for :i64"]
                      (test-cast 1e20 #xt/type :i64)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"9.223372036854776E18 is out of range for :i64"]
                      (test-cast 9.223372036854775807E18 #xt/type :i64)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"NaN is out of range for :i32"]
                      (test-cast Double/NaN #xt/type :i32)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"Infinity is out of range for :i64"]
                      (test-cast Double/POSITIVE_INFINITY #xt/type :i64)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"1.0E300 is out of range for :f32"]
                      (test-cast 1e300 #xt/type :f32)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"99999999999999999999 is out of range for :i64"]
                      (test-cast 99999999999999999999M #xt/type :i64)))

    (t/is (= 127 (test-cast 127.9 #xt/type :i8)) "a fractional double truncates, and only the truncated value has to fit")
    (t/is (= 9007199254740993 (test-cast 9007199254740993M #xt/type :i64)) "a decimal narrows without going through a double")
    (t/is (Double/isInfinite (test-cast Double/POSITIVE_INFINITY #xt/type :f32)))
    (t/is (Double/isNaN (test-cast Double/NaN #xt/type :f32)))

    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"\"300\" is out of range for :i8"]
                      (test-cast "300" #xt/type :i8)))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"\"99999999999999999999\" is out of range for :i64"]
                      (test-cast "99999999999999999999" #xt/type :i64)))
    (t/is (anomalous? [:incorrect :xtdb.expression/number-format-error #"invalid input for :i32: \"abc\""]
                      (test-cast "abc" #xt/type :i32)))
    (t/is (anomalous? [:incorrect :xtdb.expression/number-format-error #"invalid input for :f64: \"abc\""]
                      (test-cast "abc" #xt/type :f64)))
    (t/is (anomalous? [:incorrect :xtdb.expression/number-format-error #"invalid input for :decimal: \"abc\""]
                      (test-cast "abc" #xt/type [:decimal 64 9 256])))
    (t/is (anomalous? [:incorrect :xtdb.expression/numeric-out-of-range #"NaN is out of range for :decimal"]
                      (test-cast Double/NaN #xt/type [:decimal 64 9 256])))))

(t/deftest test-cast-null
  (letfn [(test-null-cast [tgt-type]
            (let [{:keys [res types]} (tu/query-ra [:project {:projections [{'res (list 'cast nil tgt-type)}]}
                                                    [:table {:rows [{}]}]]
                                                   {:with-types? true})]
              {:res (:res (first res))
               :type (get types 'res)}))]
    (let [exp {:res nil, :type #xt/type :null}]
      (t/is (= exp (test-null-cast #xt/type :i32)))
      (t/is (= exp (test-null-cast #xt/type :i64)))
      (t/is (= exp (test-null-cast #xt/type :utf8)))
      (t/is (= exp (test-null-cast #xt/type [:timestamp-local :milli]))))))

(t/deftest test-uuids
  (t/is (= true
           (project1 '(== #uuid "00000000-0000-0000-0000-000000000000" a)
                     {:a #uuid "00000000-0000-0000-0000-000000000000"}))))

(t/deftest test-cast-uuids
  (t/is (= #uuid "123e4567-e89b-12d3-a456-426614174000"
           (project1 '(cast "123e4567-e89b-12d3-a456-426614174000" #xt/type :uuid) {})))

  (t/is (= "123e4567-e89b-12d3-a456-426614174000"
           (project1 '(cast #uuid "123e4567-e89b-12d3-a456-426614174000" #xt/type :utf8) {})))

  (t/is (= #uuid "123e4567-e89b-12d3-a456-426614174000"
           (project1 '(cast (cast #uuid "123e4567-e89b-12d3-a456-426614174000" #xt/type :utf8) #xt/type :uuid) {}))))

(t/deftest test-cast-any-to-text
  (t/testing "primitives"
    (t/is (= "42" (project1 '(cast 42 #xt/type :utf8) {})))
    (t/is (= "3.14" (project1 '(cast 3.14 #xt/type :utf8) {})))
    (t/is (= "true" (project1 '(cast true #xt/type :utf8) {})))
    (t/is (= "false" (project1 '(cast false #xt/type :utf8) {}))))

  (t/testing "strings pass through"
    (t/is (= "hello" (project1 '(cast "hello" #xt/type :utf8) {}))))

  (t/testing "lists"
    (t/is (= "[1 2 3]" (project1 '(cast [1 2 3] #xt/type :utf8) {})))
    (t/is (= "[\"a\" \"b\"]" (project1 '(cast ["a" "b"] #xt/type :utf8) {})))
    (t/is (= "[[1 2] [3 4]]" (project1 '(cast [[1 2] [3 4]] #xt/type :utf8) {}))))

  (t/testing "list elements read from a vector print as their logical values"
    (t/is (= "[:foo :bar]" (project1 '(cast x #xt/type :utf8) {:x [:foo :bar]})))
    (t/is (= "[#uuid \"123e4567-e89b-12d3-a456-426614174000\"]"
             (project1 '(cast x #xt/type :utf8) {:x [#uuid "123e4567-e89b-12d3-a456-426614174000"]})))
    (t/is (= "[#{1}]" (project1 '(cast x #xt/type :utf8) {:x [#{1}]})))
    (t/is (= "[{\"a\" 1} {\"b\" 2}]" (project1 '(cast x #xt/type :utf8) {:x [{:a 1} {:b 2}]}))))

  (t/testing "structs"
    (t/is (= "{\"a\" 1}" (project1 '(cast {:a 1} #xt/type :utf8) {})))
    (t/is (= "{\"x\" \"hello\", \"y\" 42}" (project1 '(cast {:x "hello" :y 42} #xt/type :utf8) {}))))

  (t/testing "nested structures"
    (t/is (= "{\"arr\" [1 2], \"obj\" {\"z\" 3}}"
             (project1 '(cast {:arr [1 2] :obj {:z 3}} #xt/type :utf8) {}))))

  (t/testing "sets"
    (let [result (project1 '(cast #{1 2 3} #xt/type :utf8) {})]
      (t/is (re-matches #"\[\d \d \d\]" result))))

  (t/testing "null"
    (t/is (= nil (project1 '(cast nil #xt/type :utf8) {}))))

  (t/testing "uri"
    (t/is (= "https://example.com/path?q=1"
             (project1 '(cast x #xt/type :utf8) {:x (java.net.URI. "https://example.com/path?q=1")}))))

  (t/testing "varbinary"
    (t/is (= "\\xdeadbeef"
             (project1 '(cast x #xt/type :utf8) 
                       {:x (byte-array [(unchecked-byte 0xde) (unchecked-byte 0xad)
                                        (unchecked-byte 0xbe) (unchecked-byte 0xef)])}))))

  (t/testing "from variables"
    (t/is (= "[1 2 3]" (project1 '(cast x #xt/type :utf8) {:x [1 2 3]})))
    (t/is (= "{\"a\" 1}" (project1 '(cast x #xt/type :utf8) {:x {:a 1}})))))

(t/deftest test-truthy-if
  (t/is (= :true (project1 '(if 42 :true :false) {})))
  (t/is (= :true (project1 '(if true :true :false) {})))
  (t/is (= :false (project1 '(if false :true :false) {})))
  (t/is (= :false (project1 '(if nil :true :false) {}))))

(t/deftest test-type-mismatch-throws-xtdb-error-3183
  (t/is (anomalous? [:incorrect nil
                     #"\+ not applicable to types i64 and utf8"]
                    (project1 '(+ 1 "2") {}))))

(t/deftest test-kw-fns
  (t/is (nil? (project1 '(namespace :bar) {})))
  (t/is (= "foo" (project1 '(namespace :foo/bar) {})))
  (t/is (= "bar" (project1 '(local-name :bar) {})))
  (t/is (= "bar" (project1 '(local-name :foo/bar) {})))

  (t/is (= :bar (project1 '(keyword "bar") {})))
  (t/is (= :foo/bar (project1 '(keyword "foo/bar") {})))

  (t/is (= ":bar" (project1 '(cast :bar #xt/type :utf8) {})))
  (t/is (= ":foo/bar" (project1 '(cast :foo/bar #xt/type :utf8) {}))))

(t/deftest test-str
  (t/is (= "" (project1 '(str) {})))

  (t/is (= "hello" (project1 '(str "hello") {})))
  (t/is (= "42" (project1 '(str 42) {})))

  (t/is (= "hello world" (project1 '(str "hello" " " "world") {})))
  (t/is (= "helloworld" (project1 '(str "hello" nil "world") {})))

  (t/is (= "number: 42.0" (project1 '(str "number: " 42.0) {})))
  (t/is (= "keyword: :foo/bar" (project1 '(str "keyword: " :foo/bar) {}))))

(t/deftest test-patch
  (t/is (= {} (project1 '(_patch {} {}) {})))
  (t/is (= {:a 1} (project1 '(_patch nil {:a 1}) {})))
  (t/is (= {:a 1} (project1 '(_patch {:a 2} {:a 1}) {})))
  (t/is (= {:a 1, :b 2} (project1 '(_patch {:a 2, :b 2} {:a 1}) {})))
  (t/is (= {:a 1, :b 1} (project1 '(_patch {:a 2} {:a 1, :b 1}) {})))
  (t/is (= {:a 2} (project1 '(_patch {:a 2} {}) {})))

  (t/is (= {:a 1} (project1 '(_patch {:a 2.4} {:a 1}) {})))
  (t/is (= {:a 2.4} (project1 '(_patch {:a 1} {:a 2.4}) {})))

  (t/is (= [{:a 2.4}, {:a 1}, {:a "3"}]
           (project '(_patch {:a a1} {:a a2})
                    [{:a1 1.0, :a2 2.4}
                     {:a1 1, :a2 nil}
                     {:a1 3, :a2 "3"}]))))

(t/deftest list-equality-batch-bindings-5047
  (t/is (false? (->> (tu/query-ra '[:project {:projections [{ret (== [#xt/instant "1970-01-01T00:00:00Z"]
                                                                     [#xt/ldt "1970-01-01T00:00"])}]}
                                    [:table {:rows [{}]}]]
                                  {:default-tz #xt/zone "America/New_York"})
                     first :ret))))

(t/deftest test-type-strict-equality
  (t/is (true? (project1 '(=== 3 3) {})) "int === int")
  (t/is (true? (project1 '(=== 3.0 3.0) {})) "float === float")
  (t/is (false? (project1 '(=== 3 3.0) {})) "int !== float")
  (t/is (true? (project1 '(== 3 3.0) {})) "int == float (cross-type coercion)")
  (t/is (true? (project1 '(=== "foo" "foo") {})))
  (t/is (false? (project1 '(=== "foo" "bar") {})))
  (t/is (true? (project1 '(=== a a) {:a nil})) "null === null")
  (t/is (nil? (project1 '(== a a) {:a nil})) "null == null returns null"))

(t/deftest test-struct-equality
  (t/testing "non-strict equality (==)"
    (t/is (true? (project1 '(== {} {}) {})))
    (t/is (true? (project1 '(== {:a 1, :b 2} {:a 1, :b 2}) {})))
    (t/is (false? (project1 '(== {:a 1, :b 2} {:a 1, :b 3}) {})))
    (t/is (false? (project1 '(== {:a 1} {:a 1, :b 2}) {})))
    (t/is (false? (project1 '(== {:a 1, :b 2} {:a 1}) {})))
    (t/is (true? (project1 '(== {:a 1, :b 2, :c 3} {:a 1, :b 2, :c 3.0}) {})) "int == float"))

  (t/testing "strict equality (===)"
    (t/is (true? (project1 '(=== {} {}) {})))
    (t/is (true? (project1 '(=== {:a 1, :b 2} {:a 1, :b 2}) {})))
    (t/is (false? (project1 '(=== {:a 1, :b 2} {:a 1, :b 3}) {})))
    (t/is (false? (project1 '(=== {:a 1} {:a 1, :b 2}) {})))
    (t/is (false? (project1 '(=== {:a 1, :b 2} {:a 1}) {})))
    (t/is (false? (project1 '(=== {:a 1, :b 2, :c 3} {:a 1, :b 2, :c 3.0}) {})) "int !== float")))

(t/deftest test-format
  (t/testing "basic string formatting"
    (t/is (= "Hello World" (project1 '(format "Hello %s" a) {:a "World"})))
    (t/is (= "Testing one, two, three, %" (project1 '(format "Testing %s, %s, %s, %%" a b c) {:a "one" :b "two" :c "three"}))))

  (t/testing "identifier quoting (%I)"
    (t/is (= "INSERT INTO \"Foo bar\" VALUES('O''Reilly')"
             (project1 '(format "INSERT INTO %I VALUES(%L)" a b) {:a "Foo bar" :b "O'Reilly"})))
    (t/is (= "INSERT INTO locations VALUES('C:\\Program Files')"
             (project1 '(format "INSERT INTO %I VALUES(%L)" a b) {:a "locations" :b "C:\\Program Files"}))))

  (t/testing "width specifiers"
    (t/is (= "|       foo|" (project1 '(format "|%10s|" a) {:a "foo"})))
    (t/is (= "|foo       |" (project1 '(format "|%-10s|" a) {:a "foo"}))))

  (t/testing "width from argument (*)"
    (t/is (= "|       foo|" (project1 '(format "|%*s|" w a) {:w 10 :a "foo"})))
    (t/is (= "|foo       |" (project1 '(format "|%*s|" w a) {:w -10 :a "foo"})))
    (t/is (= "|foo       |" (project1 '(format "|%-*s|" w a) {:w 10 :a "foo"})))
    (t/is (= "|foo       |" (project1 '(format "|%-*s|" w a) {:w -10 :a "foo"}))))

  (t/testing "position specifiers"
    (t/is (= "Testing three, two, one" (project1 '(format "Testing %3$s, %2$s, %1$s" a b c) {:a "one" :b "two" :c "three"}))))

  (t/testing "positional width from argument (*n$)"
    (t/is (= "|       bar|" (project1 '(format "|%*2$s|" a w b) {:a "foo" :w 10 :b "bar"})))
    (t/is (= "|       foo|" (project1 '(format "|%1$*2$s|" a w b) {:a "foo" :w 10 :b "bar"}))))

  (t/testing "mixed positional and sequential"
    (t/is (= "Testing three, two, three" (project1 '(format "Testing %3$s, %2$s, %s" a b c) {:a "one" :b "two" :c "three"}))))

  (t/testing "null handling"
    (t/is (= "value: " (project1 '(format "value: %s" a) {:a nil})))
    (t/is (= "value: NULL" (project1 '(format "value: %L" a) {:a nil}))))

  (t/testing "identifier null throws"
    (t/is (thrown-with-msg? Exception #"null values cannot be formatted as an SQL identifier"
                            (project1 '(format "%I" a) {:a nil})))))

(t/deftest test-cast-list-elementwise
  (t/is (= [1 2 3] (project1 '(cast [1 2 3] #xt/type [:list :i64]) {})))
  (t/is (= [1 2] (project1 '(cast x #xt/type [:list :i64]) {:x [1 2]})) "i64 -> i64 identity")
  (t/is (= ["1" "2"] (project1 '(cast [1 2] #xt/type [:list :utf8]) {})))
  (t/is (= [1.0 2.5] (project1 '(cast [1 2.5] #xt/type [:list :f64]) {})) "mixed numeric elements")
  (t/is (= [1 nil 3] (project1 '(cast [1 nil 3] #xt/type [:list :i64]) {})) "nullable elements")
  (t/is (= [1 2] (project1 '(cast ["1" "2"] #xt/type [:list :i64]) {})))
  (t/is (= [[1 2] [3]] (project1 '(cast [[1.0 2.0] [3.0]] #xt/type [:list [:list :i64]]) {})) "nested")
  (t/is (= [] (project1 '(cast [] #xt/type [:list :i64]) {})))
  (t/is (nil? (project1 '(cast nil #xt/type [:list :i64]) {}))))

(t/deftest test-cast-pg-array-text-to-list
  (t/is (= [1 2 3] (project1 '(cast "{1,2,3}" #xt/type [:list :i64]) {})))
  (t/is (= [1 nil] (project1 '(cast x #xt/type [:list :i64]) {:x "{1,NULL}"})))
  (t/is (= ["a,b" "c"] (project1 '(cast "{\"a,b\",c}" #xt/type [:list :utf8]) {})))
  (t/is (= [] (project1 '(cast "{}" #xt/type [:list :i64]) {})))

  (t/is (thrown-with-msg? Exception #"Malformed array literal"
                          (project1 '(cast "abc" #xt/type [:list :utf8]) {})))
  (t/is (thrown-with-msg? Exception #"Multi-dimensional array literals"
                          (project1 '(cast "{{1,2},{3,4}}" #xt/type [:list [:list :i64]]) {}))))

(t/deftest test-cast-list-applies-element-cast-opts
  (t/is (= [2]
           (->> (project1 '(cast (cast [1.5] #xt/type [:list [:decimal 64 9 256]])
                                 #xt/type [:list [:decimal 64 9 256]] {:precision 10, :scale 2})
                          {})
                (mapv #(.scale ^BigDecimal %))))
        "an element type equal to the source's still takes the cast's precision and scale"))

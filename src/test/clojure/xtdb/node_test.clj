(ns xtdb.node-test
  (:require [clojure.java.io :as io]
            [clojure.test :as t :refer [deftest]]
            [next.jdbc :as jdbc]
            [xtdb.api :as xt]
            [xtdb.basis :as basis]
            [xtdb.compactor :as c]
            [xtdb.db-catalog :as db]
            [xtdb.error :as err]
            [xtdb.log :as xt-log]
            [xtdb.logging :as logging]
            [xtdb.next.jdbc :as xt-jdbc]
            [xtdb.node :as xtn]
            [xtdb.node.impl] ;;TODO probably move internal methods to main node interface
            [xtdb.object-store :as os]
            [xtdb.serde :as serde]
            [xtdb.test-util :as tu]
            [xtdb.time :as time]
            [xtdb.util :as util]
            [xtdb.vector.writer :as vw])
  (:import [java.nio.file Path]
           [java.time ZoneId ZonedDateTime]
           [java.util LinkedHashMap]
           [xtdb.api ServerConfig Xtdb Xtdb$Config Xtdb$Connection]
           [xtdb.arrow Relation UriVector Utf8Vector Vector]
           [xtdb.tx TxOp$PutDocs TxOpts]
           xtdb.api.query.QueryOpts
           xtdb.types.RegClass))

(t/use-fixtures :each tu/with-allocator tu/with-mock-clock tu/with-node)

(t/deftest test-multi-value-insert-423
  (letfn [(expected [tt]
            {[(time/->zdt #inst "2024-01-01") (time/->zdt #inst "2025-01-01"), tt nil]
             "Happy 2024!"

             [(time/->zdt #inst "2025-01-01") (time/->zdt #inst "2026-01-01"), tt nil]
             "Happy 2025!",

             [(time/->zdt #inst "2026-01-01") nil, tt nil]
             "Happy 2026!"})

          (q [table]
            (->> (xt/q tu/*node* (format "
SELECT p._id, p.body,
       p._valid_from, p._valid_to,
       p._system_from, p._system_to
FROM %s FOR ALL SYSTEM_TIME FOR ALL VALID_TIME AS p"
                                         table))
                 (into {} (map (juxt (juxt :xt/valid-from :xt/valid-to
                                           :xt/system-from :xt/system-to)
                                     :body)))))]

    (xt/submit-tx tu/*node* [[:sql "
INSERT INTO posts (_id, body, _valid_from)
VALUES (1, 'Happy 2024!', TIMESTAMP '2024-01-01Z'),
       (1, 'Happy 2025!', TIMESTAMP '2025-01-01Z'),
       (1, 'Happy 2026!', TIMESTAMP '2026-01-01Z')"]])

    (t/is (= (expected (time/->zdt #inst "2020-01-01"))
             (q "posts")))

    (xt/submit-tx tu/*node* [[:sql "INSERT INTO posts2 (_id, body, _valid_from) VALUES (1, 'Happy 2024!', TIMESTAMP '2024-01-01Z')"]
                             [:sql "INSERT INTO posts2 (_id, body, _valid_from) VALUES (1, 'Happy 2025!', TIMESTAMP '2025-01-01Z')"]
                             [:sql "INSERT INTO posts2 (_id, body, _valid_from) VALUES (1, 'Happy 2026!', TIMESTAMP '2026-01-01Z')"]])

    (t/is (= (expected (time/->zdt #inst "2020-01-02"))
             (q "posts2")))))

(t/deftest test-dml-sees-in-tx-docs
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO foo (_id, v) VALUES ('foo', 0)"]
                            [:sql "UPDATE foo SET v = 1"]])

  (t/is (= [{:xt/id "foo", :v 1}]
           (xt/q tu/*node* "SELECT foo._id, foo.v FROM foo"))))

(t/deftest test-delete-without-search-315
  (letfn [(q []
            (xt/q tu/*node* "SELECT foo._id, foo._valid_from, foo._valid_to FROM foo FOR ALL VALID_TIME"))]
    (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES ('foo')"]])

    (t/is (= [{:xt/id "foo",
               :xt/valid-from (time/->zdt #inst "2020")}]
             (q)))

    (xt/submit-tx tu/*node* [[:sql "DELETE FROM foo"]])

    (t/is (= [{:xt/id "foo"
               :xt/valid-from (time/->zdt #inst "2020")
               :xt/valid-to (time/->zdt #inst "2020-01-02")}]
             (q)))

    (xt/submit-tx tu/*node* [[:sql "DELETE FROM foo FOR ALL VALID_TIME"]])

    (t/is (= [] (q)))))

(t/deftest test-update-set-field-from-param-328
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO users (_id, first_name, last_name) VALUES (?, ?, ?)"
                            ["susan", "Susan", "Smith"]]])

  (xt/submit-tx tu/*node* [[:sql "UPDATE users FOR PORTION OF VALID_TIME FROM ? TO NULL AS u SET first_name = ? WHERE u._id = ?"
                            [#inst "2021", "sue", "susan"]]])

  (t/is (= #{["Susan" "Smith", (time/->zdt #inst "2020") (time/->zdt #inst "2021")]
             ["sue" "Smith", (time/->zdt #inst "2021") nil]}
           (->> (xt/q tu/*node* "SELECT u.first_name, u.last_name, u._valid_from, u._valid_to FROM users FOR ALL VALID_TIME u")
                (into #{} (map (juxt :first-name :last-name :xt/valid-from :xt/valid-to)))))))

(t/deftest test-can-submit-same-id-into-multiple-tables-338
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO t1 (_id, foo) VALUES ('thing', 't1-foo')"]
                           [:sql "INSERT INTO t2 (_id, foo) VALUES ('thing', 't2-foo')"]])
  (xt/submit-tx tu/*node* [[:sql "UPDATE t2 SET foo = 't2-foo-v2' WHERE t2._id = 'thing'"]])

  (t/is (= [{:xt/id "thing", :foo "t1-foo"}]
           (xt/q tu/*node* "SELECT t1._id, t1.foo FROM t1"
                 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020"]})})))

  (t/is (= [{:xt/id "thing", :foo "t1-foo"}]
           (xt/q tu/*node* "SELECT t1._id, t1.foo FROM t1"
                 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-02"]})})))

  (t/is (= [{:xt/id "thing", :foo "t2-foo"}]
           (xt/q tu/*node* "SELECT t2._id, t2.foo FROM t2"
                 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020"]})})))

  (t/is (= [{:xt/id "thing", :foo "t2-foo-v2"}]
           (xt/q tu/*node* "SELECT t2._id, t2.foo FROM t2"
                 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-02"]})}))))

(t/deftest ensure-snapshot-token-has-been-indexed
  (t/is (anomalous? [:incorrect nil
                     #"system-time \(.+?\) is after the latest completed tx \(nil\)"]
                    (xt/q tu/*node* "SELECT 1"
                          {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020"]})})))

  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])

  (t/is (= [{:xt/id 1}]
           (xt/q tu/*node* "SELECT * FROM foo"
                 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020"]})})))

  (t/is (anomalous? [:incorrect nil
                     #"system-time \(.+?\) is after the latest completed tx \(#xt/tx-key \{.+?\}\)"]
                    (xt/q tu/*node* "SELECT * FROM foo"
                          {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2021"]})}))))

(t/deftest test-put-delete-with-implicit-tables-338
  (letfn [(foos []
            (->> (for [[tk tn] {:xt "docs"
                                :t1 "explicit_table1"
                                :t2 "explicit_table2"}]
                   [tk (->> (xt/q tu/*node* (format "SELECT t._id, t.v FROM %s t WHERE t._valid_to IS NULL" tn))
                            (into #{} (map :v)))])
                 (into {})))]

    (xt/submit-tx tu/*node*
                  [[:put-docs :docs {:xt/id :foo, :v "implicit table"}]
                   [:put-docs :explicit_table1 {:xt/id :foo, :v "explicit table 1"}]
                   [:put-docs :explicit_table2 {:xt/id :foo, :v "explicit table 2"}]])

    (t/is (= {:xt #{"implicit table"}, :t1 #{"explicit table 1"}, :t2 #{"explicit table 2"}}
             (foos)))

    (xt/submit-tx tu/*node* [[:delete-docs :docs :foo]])

    (t/is (= {:xt #{}, :t1 #{"explicit table 1"}, :t2 #{"explicit table 2"}}
             (foos)))

    (xt/submit-tx tu/*node* [[:delete-docs :explicit_table1 :foo]])

    (t/is (= {:xt #{}, :t1 #{}, :t2 #{"explicit table 2"}}
             (foos)))))

(t/deftest test-array-element-reference-is-one-based-336
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, arr) VALUES ('foo', ARRAY[9, 8, 7, 6])"]])

  (t/is (= [{:xt/id "foo", :arr [9 8 7 6], :fst 9, :snd 8, :lst 6}]
           (xt/q tu/*node* "SELECT foo._id, foo.arr, foo.arr[1] AS fst, foo.arr[2] AS snd, foo.arr[4] AS lst FROM foo"))))

(t/deftest test-interval-literal-cce-271
  (t/is (= [{:a #xt/interval "P1Y"}]
           (xt/q tu/*node* "select a.a from (values (INTERVAL '1' YEAR)) a (a)"))))

(t/deftest test-overrides-range
  (xt/submit-tx tu/*node* [[:sql "
INSERT INTO foo (_id, v, _valid_from, _valid_to)
VALUES (1, 1, TIMESTAMP '1998-01-01Z', TIMESTAMP '2000-01-01Z')"]])

  (xt/submit-tx tu/*node* [[:sql "
INSERT INTO foo (_id, v, _valid_from, _valid_to)
VALUES (1, 2, TIMESTAMP '1997-01-01Z', TIMESTAMP '2001-01-01Z')"]])

  (t/is (= #{{:xt/id 1, :v 1,
              :xt/valid-from (time/->zdt #inst "1998")
              :xt/valid-to (time/->zdt #inst "2000")
              :xt/system-from (time/->zdt #inst "2020-01-01")
              :xt/system-to (time/->zdt #inst "2020-01-02")}
             {:xt/id 1, :v 2,
              :xt/valid-from (time/->zdt #inst "1997")
              :xt/valid-to (time/->zdt #inst "2001")
              :xt/system-from (time/->zdt #inst "2020-01-02")}}

           (set (xt/q tu/*node* "
SELECT foo._id, foo.v,
       foo._valid_from, foo._valid_to,
       foo._system_from, foo._system_to
FROM foo FOR ALL SYSTEM_TIME FOR ALL VALID_TIME")))))

(t/deftest test-current-timestamp-in-temporal-constraint-409
  (xt/submit-tx tu/*node* [[:sql "
INSERT INTO foo (_id, v)
VALUES (1, 1)"]])

  (t/is (= [{:xt/id 1, :v 1,
             :xt/valid-from (time/->zdt #inst "2020")}]
           (xt/q tu/*node* "SELECT foo._id, foo.v, foo._valid_from, foo._valid_to FROM foo")))

  (t/is (= []
           (xt/q tu/*node* "
SELECT foo._id, foo.v, foo._valid_from, foo._valid_to
FROM foo FOR VALID_TIME AS OF DATE '1999-01-01'"
                 {:current-time (time/->instant #inst "1999")})))

  (t/is (= []
           (xt/q tu/*node* "
SELECT foo._id, foo.v, foo._valid_from, foo._valid_to
FROM foo FOR VALID_TIME AS OF CURRENT_TIMESTAMP"
                 {:current-time (time/->instant #inst "1999")}))))

(t/deftest test-repeated-row-id-scan-bug-also-409
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, v) VALUES (1, 1)"]])

  (letfn [(q1 [opts]
            (xt/q tu/*node* "
SELECT foo._id, foo.v, foo._valid_from, foo._valid_to
FROM foo FOR ALL VALID_TIME
ORDER BY foo._valid_from"
                  opts))
          (q1-now [opts]
            (xt/q tu/*node* "
SELECT foo._id, foo.v, foo._valid_from, foo._valid_to
FROM foo
ORDER BY foo._valid_from"
                  opts))
          (q2 [opts]
            (frequencies
             (xt/q tu/*node* "SELECT foo._id, foo.v FROM foo FOR ALL VALID_TIME" opts)))]

    (xt/submit-tx tu/*node* [[:sql "
UPDATE foo
FOR PORTION OF VALID_TIME FROM TIMESTAMP '2022-01-01Z' TO TIMESTAMP '2024-01-01Z'
SET v = 2
WHERE foo._id = 1"]])

    (xt/submit-tx tu/*node* [[:sql "
DELETE FROM foo
FOR PORTION OF VALID_TIME FROM TIMESTAMP '2023-01-01Z' TO TIMESTAMP '2025-01-01Z'
WHERE foo._id = 1"]])

    (t/is (= [{:xt/id 1, :v 1
               :xt/valid-from (time/->zdt #inst "2020")
               :xt/valid-to (time/->zdt #inst "2022")}
              {:xt/id 1, :v 2
               :xt/valid-from (time/->zdt #inst "2022")
               :xt/valid-to (time/->zdt #inst "2024")}
              {:xt/id 1, :v 1
               :xt/valid-from (time/->zdt #inst "2024")}]

             (q1 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-02"]})})))

    (t/is (= {{:xt/id 1, :v 1} 2, {:xt/id 1, :v 2} 1}
             (q2 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-02"]})})))

    (t/is (= [{:xt/id 1, :v 1
               :xt/valid-from (time/->zdt #inst "2020")
               :xt/valid-to (time/->zdt #inst "2022")}
              {:xt/id 1, :v 2
               :xt/valid-from (time/->zdt #inst "2022")
               :xt/valid-to (time/->zdt #inst "2023")}
              {:xt/id 1, :v 1
               :xt/valid-from (time/->zdt #inst "2025")}]

             (q1 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-03"]})})))

    (t/is (= [{:xt/id 1, :v 1
               :xt/valid-from (time/->zdt #inst "2025")}]

             (q1-now {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-03"]}),
                      :current-time (time/->instant #inst "2026")})))

    (t/is (= {{:xt/id 1, :v 1} 2, {:xt/id 1, :v 2} 1}
             (q2 {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-03"]})})))))

(t/deftest test-error-handling-inserting-strings-into-app-time-cols-397
  ;; this is now supported
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO foo (_id, _valid_from) VALUES (1, '2018-01-01')"]]
                 {:default-tz #xt/zone "Asia/Tokyo"})

  (t/is (= [{:xt/id 1, :xt/valid-from (.withZoneSameInstant #xt/zdt "2018-01-01+09:00[Asia/Tokyo]" (ZoneId/of "UTC"))}]
           (xt/q tu/*node* "SELECT _id, _valid_from FROM foo")))

  (t/is (anomalous? [:incorrect ::err/date-time-parse #"Text 'nope-01-01' could not be parsed"]
                    (xt/execute-tx tu/*node* [[:sql "INSERT INTO foo (_id, _valid_from) VALUES (1, 'nope-01-01')"]]))))

(t/deftest test-vector-type-mismatch-245
  (t/is (= [{:a [4 "2"]}]
           (xt/q tu/*node* "SELECT a.a FROM (VALUES (ARRAY [4, '2'])) a (a)")))

  (t/is (= [{:a [["hello"] "world"]}]
           (xt/q tu/*node* "SELECT a.a FROM (VALUES (ARRAY [['hello'], 'world'])) a (a)"))))

(t/deftest test-double-quoted-col-refs
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, \"kebab-case-col\") VALUES (1, 'kebab-case-value')"]])
  (t/is (= [{:xt/id 1, :kebab-case-col "kebab-case-value"}]
           (xt/q tu/*node* "SELECT foo._id, foo.\"kebab-case-col\" FROM foo WHERE foo.\"kebab-case-col\" = 'kebab-case-value'")))

  (xt/submit-tx tu/*node* [[:sql "UPDATE foo SET \"kebab-case-col\" = 'CamelCaseValue' WHERE foo.\"kebab-case-col\" = 'kebab-case-value'"]])
  (t/is (= [{:xt/id 1, :kebab-case-col "CamelCaseValue"}]
           (xt/q tu/*node* "SELECT foo._id, foo.\"kebab-case-col\" FROM foo")))

  (xt/submit-tx tu/*node* [[:sql "DELETE FROM foo WHERE foo.\"kebab-case-col\" = 'CamelCaseValue'"]])
  (t/is (= []
           (xt/q tu/*node* "SELECT foo._id, foo.\"kebab-case-col\" FROM foo"))))

(t/deftest test-select-left-join-2302
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, x) VALUES (1, 1), (2, 2)"]
                           [:sql "INSERT INTO bar (_id, x) VALUES (1, 1), (2, 3)"]])

  (t/is (= [{:foo 1, :x 1}, {:foo 2, :x 2}]
           (xt/q tu/*node* "SELECT _id foo, x FROM foo LEFT JOIN bar USING (_id, x) ORDER BY _id")))

  #_ ; FIXME #2302
  (t/is (= []
           (xt/q tu/*node* "SELECT foo._id foo, foo.x FROM foo LEFT JOIN bar USING (_id) WHERE foo.x = bar.x"))))

(t/deftest test-list-round-trip-2342
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO t3(_id, data) VALUES (1, [2, 3])"]
                           [:sql "INSERT INTO t3(_id, data) VALUES (2, [6, 7])"]])

  (t/is (= {{:t3-data [2 3], :t2-data [2 3]} 1
            {:t3-data [2 3], :t2-data [6 7]} 1
            {:t3-data [6 7], :t2-data [2 3]} 1
            {:t3-data [6 7], :t2-data [6 7]} 1}
           (frequencies (xt/q tu/*node* "SELECT t3.data AS t3_data, t2.data AS t2_data FROM t3, t3 AS t2")))))

(t/deftest test-mutable-data-buffer-bug
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO t1(_id) VALUES(1)"]])

  (t/is (= [{:col [{:foo 5} {:foo 5}]}]
           (xt/q tu/*node* "SELECT ARRAY [OBJECT(foo: 5), OBJECT(foo: 5)] AS col FROM t1"))))

(t/deftest test-differing-length-lists-441
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO t1(_id, data) VALUES (1, [2, 3])"]
                           [:sql "INSERT INTO t1(_id, data) VALUES (2, [5, 6, 7])"]])

  (t/is (= #{{:data [2 3]} {:data [5 6 7]}}
           (set (xt/q tu/*node* "SELECT t1.data FROM t1"))))

  (xt/submit-tx tu/*node* [[:sql "INSERT INTO t2(_id, data) VALUES (1, [2, 3])"]
                           [:sql "INSERT INTO t2(_id, data) VALUES (2, ['dog', 'cat'])"]])

  (t/is (= #{{:data [2 3]} {:data ["dog" "cat"]}}
           (set (xt/q tu/*node* "SELECT t2.data FROM t2")))))

(t/deftest test-cross-join-ioobe-2343
  (xt/submit-tx tu/*node* [[:sql "
INSERT INTO t2(_id, data)
VALUES(2, OBJECT (foo: OBJECT(bibble: false), bar: OBJECT(baz: 1002)))"]

                           [:sql "
INSERT INTO t1(_id, data)
VALUES(1, OBJECT (foo: OBJECT(bibble: true), bar: OBJECT(baz: 1001)))"]])

  (t/is (= [{:t2d {:foo {:bibble false}, :bar {:baz 1002}},
             :t1d {:foo {:bibble true}, :bar {:baz 1001}}}]
           (tu/query-ra '[:cross-join {}
                          [:project {:projections [{t2d data}]}
                           [:scan {:db-name "xtdb", :table #xt/table t2, :columns [data]}]]
                          [:project {:projections [{t1d data}]}
                           [:scan {:db-name "xtdb", :table #xt/table t1, :columns [data]}]]]
                        {:node tu/*node*})
           #_(xt/q tu/*node* "SELECT t2.data t2d, t1.data t1d FROM t2, t1"))))

(t/deftest test-txs-table-485
  (logging/with-log-level "xtdb.indexer.Indexer" :error
    (t/is (= (serde/->TxKey 0 #xt/instant "2020-01-01T00:00:00Z")
             (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id :foo}]])))

    (t/is (anomalous? [:conflict] (xt/execute-tx tu/*node* [["ASSERT 1 = 2"]])))

    (t/is (= (serde/->TxKey 2 #xt/instant "2020-01-03T00:00:00Z")
             (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id :bar}]])))

    (t/is (anomalous? [:conflict :xtdb/assert-failed "boom"]
                      (xt/execute-tx tu/*node* ["ASSERT 1 = 2, 'boom'"])))

    (t/is (= #{{:tx-id 0, :system-time (time/->zdt #inst "2020-01-01"), :committed? true}
               {:tx-id 1, :system-time (time/->zdt #inst "2020-01-02"), :committed? false}
               {:tx-id 2, :system-time (time/->zdt #inst "2020-01-03"), :committed? true}
               {:tx-id 3, :system-time (time/->zdt #inst "2020-01-04"), :committed? false}}
             (set (xt/q tu/*node*
                        '(from :xt/txs [{:xt/id tx-id, :system-time system-time, :committed committed?}])))))

    (t/is (= [{:committed? false}]
             (xt/q tu/*node*
                   ['#(from :xt/txs [{:xt/id %, :committed committed?}]) 1])))

    (t/is (= [{:err #xt/error [:conflict :xtdb/assert-failed "boom"
                               {:sql "ASSERT 1 = 2, 'boom'", :tx-op-idx 0
                                :tx-key #xt/tx-key {:tx-id 3, :system-time #xt/instant "2020-01-04T00:00:00Z"}}]}]
             (xt/q tu/*node* ['#(from :xt/txs [{:xt/id %, :error err}]) 3])))))

(t/deftest test-indexer-cleans-up-aborted-transactions-2489
  (t/testing "INSERT"
    (t/is (anomalous? [:incorrect nil
                       #"Errors planning SQL statement:\s*- Cannot parse date:"]
                      (xt/execute-tx tu/*node*
                                     [[:sql "INSERT INTO docs (_id, _valid_from, _valid_to)
                                                  VALUES (1, DATE '2010-01-01', DATE '2020-01-01'),
                                                         (1, DATE '2030- 01-01', DATE '2020-01-01')"]])))

    (t/is (= [{:committed? false}]
             (xt/q tu/*node*
                   ['#(from :xt/txs [{:xt/id %, :committed committed?}]) 0])))))

(t/deftest test-nulling-valid-time-columns-2504
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO docs (_id, _valid_from, _valid_to) VALUES (1, NULL, ?), (2, ?, NULL), (3, NULL, NULL)"
                            [#inst "3000" , #inst "3000"]]])
  (t/is (= #{{:id 1, :vf (time/->zdt #inst "2020"), :vt (time/->zdt #inst "3000")}
             {:id 2, :vf (time/->zdt #inst "3000")}
             {:id 3, :vf (time/->zdt #inst "2020")}}
           (set (xt/q tu/*node* '(from :docs {:bind [{:xt/id id, :xt/valid-from vf, :xt/valid-to vt}]
                                              :for-valid-time :all-time}))))))

(deftest test-select-star
  (xt/submit-tx tu/*node*
                [[:sql "INSERT INTO foo (_id, a) VALUES (1, 1)"]
                 [:sql "INSERT INTO foo (_id, b) VALUES (2, 2)"]
                 [:sql "INSERT INTO bar (_id, c) VALUES (1, 3)"]
                 [:sql "INSERT INTO bar (_id, d) VALUES (2, 4)"]])

  (t/is (= #{{:a 1, :xt/id 1} {:b 2, :xt/id 2}}
           (set (xt/q tu/*node* "SELECT * FROM foo"))))

  (t/is (= #{{:a 1, :xt/id 1} {:b 2, :xt/id 2}}
           (set (xt/q tu/*node* "FROM foo"))))

  (t/is (= #{{:a 1 :c 3} {:a 1 :d 4} {:b 2 :c 3} {:b 2 :d 4}}
           (set (xt/q tu/*node* "SELECT * EXCLUDE (_id) FROM foo, bar"))))

  ;; Thrown due to duplicate column projection in the query on `_id`
  (t/is (anomalous? [:incorrect nil
                     #"Duplicate column projection: _id"]
                    (xt/q tu/*node* "FROM foo, bar")))

  (t/is (anomalous? [:incorrect nil
                     #"Duplicate column projection: _id"]
                    (xt/q tu/*node* "SELECT bar.*, foo.* FROM foo, bar")))

  (t/is (= #{{:a 1 :c 3} {:a 1 :d 4} {:b 2 :c 3} {:b 2 :d 4}}
           (set (xt/q tu/*node* "SELECT bar.* EXCLUDE (_id), foo.* EXCLUDE (_id) FROM foo, bar"))))

  (t/is (= #{{:a 1 :c 3} {:a 1 :d 4} {:b 2 :c 3} {:b 2 :d 4}}
           (set (xt/q tu/*node* "SELECT * FROM (SELECT * EXCLUDE (_id) FROM foo, bar) AS baz"))))

  (t/is (= #{{:a 1 :c 3} {:a 1 :d 4} {:b 2 :c 3} {:b 2 :d 4}}
           (set (xt/q tu/*node* "FROM (SELECT * EXCLUDE (_id) FROM foo, bar) AS baz"))))

  (t/is (= #{{:xt/id 1 :a 1 :c 3} {:xt/id 1 :b 2 :c 3} {:xt/id 2 :a 1 :d 4} {:xt/id 2 :b 2 :d 4}}
           (set (xt/q tu/*node* "SELECT bar.*, foo.a, foo.b FROM foo, bar"))))

  (t/is (= #{{} {:b 2}}
           (set (xt/q tu/*node* "SELECT * EXCLUDE (_id, a) FROM foo"))))

  (t/is (= #{{:xt/id 1 :new 1} {:xt/id 2 :b 2}}
           (set (xt/q tu/*node* "SELECT * RENAME a AS new FROM foo"))))

  (t/is (= #{{:xt/id 1 :new 1} {:xt/id 2 :new2 2}}
           (set (xt/q tu/*node* "SELECT * RENAME (a AS new, b AS new2)  FROM foo"))))

  (t/is (= #{{} {:new 1}}
           (set (xt/q tu/*node* "SELECT * EXCLUDE (_id, b) RENAME a AS new FROM foo"))))

  (xt/execute-tx tu/*node*
                [[:sql "INSERT INTO bing (SELECT * FROM foo)"]])

  (t/is (= #{{:a 1, :xt/id 1} {:b 2, :xt/id 2}}
           (set (xt/q tu/*node* "SELECT * FROM bing"))))

  (t/is (= #{{:a 1, :xt/id 1} {:b 2, :xt/id 2}}
           (set (xt/q tu/*node* "FROM bing")))))

(deftest test-scan-all-table-col-names
  (t/testing "testing scan.allTableColNames combines table info from both live and past blocks"
    (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id "foo1" :a 1}]
                              [:put-docs :bar {:xt/id "bar1"}]
                              [:put-docs :bar {:xt/id "bar2" :b 2}]])

    (tu/flush-block! tu/*node*)

    (xt/submit-tx tu/*node* [[:put-docs :foo {:xt/id "foo2" :c 3}]
                             [:put-docs :baz {:xt/id "foo1" :a 4}]])

    (t/is (= #{{:xt/id "foo2", :c 3}}
             (set (xt/q tu/*node* "SELECT * FROM foo WHERE foo.c = 3"))))
    (t/is (= #{{:xt/id "foo2", :c 3}}
             (set (xt/q tu/*node* "FROM foo WHERE foo.c = 3"))))

    (t/is (= #{{:xt/id "bar1"} {:b 2, :xt/id "bar2"}}
             (set (xt/q tu/*node* "SELECT * FROM bar"))))
    (t/is (= #{{:xt/id "bar1"} {:b 2, :xt/id "bar2"}}
             (set (xt/q tu/*node* "FROM bar"))))

    (t/is (= #{{:a 4, :xt/id "foo1"}}
             (set (xt/q tu/*node* "SELECT * FROM baz"))))
    (t/is (= #{{:a 4, :xt/id "foo1"}}
             (set (xt/q tu/*node* "FROM baz"))))))

(deftest test-erase-after-delete-2607
  (t/testing "general case"
    (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, bar) VALUES (1, 1)"]])
    (xt/submit-tx tu/*node* [[:sql "DELETE FROM foo WHERE foo._id = 1"]])
    (xt/submit-tx tu/*node* [[:sql "ERASE FROM foo WHERE foo._id = 1"]])
    (t/is (= [] (xt/q tu/*node* "SELECT * FROM foo FOR ALL VALID_TIME")))
    (t/is (= [] (xt/q tu/*node* "SELECT * FROM foo FOR ALL SYSTEM_TIME"))))

  (t/testing "zero width case"
    (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, bar) VALUES (2, 1)"]
                             [:sql "DELETE FROM foo WHERE foo._id = 2"]])
    (xt/submit-tx tu/*node* [[:sql "ERASE FROM foo WHERE foo._id = 2"]])
    (t/is (= [] (xt/q tu/*node* "SELECT * FROM foo FOR ALL VALID_TIME")))
    ;; TODO if it doesn't show up in valid-time it won't get deleted
    #_(t/is (= [] (xt/q tu/*node* "SELECT * FROM foo FOR ALL SYSTEM_TIME")))))

(t/deftest test-explain-plan-sql
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO users (_id, foo, a, b) VALUES (1, 2, 3, 4)"]])

  (t/is (= [{:depth "->", :op :project
             :explain {:project "[{_id u.1/_id} {foo u.1/foo}]", :append? false}}
            {:depth "  ->", :op :rename
             :explain {:prefix "u.1"}}
            {:depth "    ->", :op :select
             :explain {:predicate "(== (+ a b) 12)"}}
            {:depth "      ->", :op :scan
             :explain {:table "xtdb.public.users"
                       :columns ["foo" "a" "b" "_id"]
                       :predicates ["(== b 1)"]}}]
           (xt/q tu/*node*
                 "EXPLAIN SELECT u._id, u.foo FROM users u WHERE u.a + u.b = 12 AND u.b = 1"))))

(t/deftest test-explain-plan-shows-a-selects-conjuncts-as-one-and
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO users (_id, a, b) VALUES (1, 3, 4)"]])

  (t/is (= [{:predicate "(and (== (+ a b) 7) (== (* a b) 12))"}]
           (->> (xt/q tu/*node* "EXPLAIN SELECT u._id FROM users u WHERE u.a + u.b = 7 AND u.a * u.b = 12")
                (filter #(= :select (:op %)))
                (mapv :explain)))))

(t/deftest test-explain-plan-shows-a-mark-joins-mark
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO x RECORDS {_id: 1, v: 5}"]
                            [:sql "INSERT INTO t RECORDS {_id: 1, z: 6}"]])

  (t/is (= [{:condition "[]", :mark "(and (== x.1/v z))"}]
           (->> (xt/q tu/*node* "EXPLAIN SELECT x.v IN (SELECT t.z FROM t) AS m FROM x")
                (filter #(= :mark-join (:op %)))
                (mapv :explain)))))

(t/deftest test-explain-plan-window-fn-5990
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO docs RECORDS {_id: 7, name: 'seven'}"]])

  (t/is (= [{:depth "->", :op :project
             :explain {:project "[{_id t.1/_id} {rk xt$row_number_2}]", :append? false}}
            {:depth "  ->", :op :window
             :explain {:partition-by ["t.1/_id"]
                       :order-by "[[_ob4 {:direction :desc, :null-ordering :nulls-first}]]"
                       :window-functions [["xt$row_number_2" "[:nullary {:f row-number}]"]]}}
            {:depth "    ->", :op :project
             :explain {:project "[{_ob4 t.1/_id}]", :append? true}}
            {:depth "      ->", :op :rename
             :explain {:prefix "t.1"}}
            {:depth "        ->", :op :scan
             :explain {:table "xtdb.public.docs", :columns ["_id"], :predicates []}}]
           (xt/q tu/*node*
                 "EXPLAIN SELECT t._id, row_number() OVER (PARTITION BY t._id ORDER BY t._id DESC) AS rk FROM docs t"))))

(t/deftest test-explain-plan-unnest-5990
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO arrs RECORDS {_id: 1, xs: [1, 2, 3]}"]])

  (t/is (= [{:depth "->", :op :project
             :explain {:project "[{_id a.1/_id} {x u.3/x}]", :append? false}}
            {:depth "  ->", :op :unnest
             :explain {:from "_unnest_0", :to "u.3/x", :ordinality "u.3/o"}}
            {:depth "    ->", :op :project
             :explain {:project "[{_unnest_0 a.1/xs}]", :append? true}}
            {:depth "      ->", :op :rename
             :explain {:prefix "a.1"}}
            {:depth "        ->", :op :scan
             :explain {:table "xtdb.public.arrs", :columns ["xs" "_id"], :predicates []}}]
           (xt/q tu/*node*
                 "EXPLAIN SELECT a._id, u.x FROM arrs a, UNNEST(a.xs) WITH ORDINALITY AS u(x, o)"))))

(t/deftest test-normalising-nested-cols-2483
  (xt/submit-tx tu/*node* [[:put-docs :docs {:xt/id 1 :foo {:a/b "foo"}}]])
  (t/is (= [{:foo {:a/b "foo"}}] (xt/q tu/*node* "SELECT docs.foo FROM docs")))
  (t/is (= [{:a/b "foo"}] (xt/q tu/*node* "SELECT (docs.foo).a$b FROM docs"))))

(t/deftest non-namespaced-keys-for-structs-2418
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo(_id, bar) VALUES (1, OBJECT(c$d: 'bar'))"]])
  (t/is (= [{:bar {:c/d "bar"}}]
           (xt/q tu/*node* '(from :foo [bar])))))

(t/deftest large-xt-stars-2484
  (letfn [(rand-str [l]
            (apply str (repeatedly l #(rand-nth "abcdefghijklmnopqrstuvwxyz0123456789"))))]
    (let [docs (for [id (range 100)]
                 (let [data (repeatedly 10 #(rand-str 10))]
                   (-> (zipmap (map keyword data) data)
                       (assoc :xt/id id))))]

      (xt/submit-tx tu/*node* (for [doc docs]
                                [:put-docs :docs doc]))

      #_ ; FIXME #2923
      (t/is (= (set docs)
               (->> (xt/q node '{:find [e] :where [(match :docs {:xt/* e})]})
                    (into #{} (map :e))))))))

(t/deftest non-existant-column-no-nil-rows-2898
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo(_id, bar) VALUES (1, 2)"]])
  (t/is (anomalous? [:incorrect nil #"Column not found: foo\.not_a_column"]
                    (xt/q tu/*node* "SELECT foo.not_a_column FROM foo"))
        "an undeclared column on an existing table is now an error, not a silent empty row (#4467)"))

(t/deftest test-nested-field-normalisation
  (jdbc/execute! tu/*node* ["INSERT INTO t1(_id, data)
                             VALUES(1, {field_name1: {field_name2: true},
                                        field_name3: {baz: -4113466}})"])

  (t/is (= [{:data {:field-name3 {:baz -4113466}, :field-name1 {:field-name2 true}}}]
           (jdbc/execute! tu/*node* ["SELECT t1.data FROM t1"]
                          {:builder-fn xt-jdbc/builder-fn}))
        "testing insert worked")

  (t/is (= [{:field-name2 true}]
           (xt/q tu/*node* "SELECT (t2.field_name1).field_name2
                            FROM (SELECT (t1.data).field_name1 FROM t1) AS t2"))
        "a nested field name normalises and resolves through a subquery")

  (t/is (= [{:field-name2 true}]
           (jdbc/execute! tu/*node*
                          ["SELECT (t2.field_name1).field_name2
                            FROM (SELECT (t1.data).field_name1 FROM t1) AS t2"]
                          {:builder-fn xt-jdbc/builder-fn}))
        "... and likewise over JDBC")

  ;; field$name4 isn't a field of `data`, so the inner projection doesn't surface it - referencing it
  ;; through the subquery is now an error rather than a silent null (#4467)
  (t/is (anomalous? [:incorrect nil #"Column not found"]
                    (xt/q tu/*node* "SELECT t2.field$name4.baz
                                     FROM (SELECT (t1.data).field$name4 FROM t1) AS t2"))))

(t/deftest test-get-field-on-duv-with-struct-2425
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO t2(_id, data) VALUES(1, 'bar')"]
                           [:sql "INSERT INTO t2(_id, data) VALUES(2, OBJECT(foo: 2))"]])

  (t/is (= [{:foo 2} {}]
           (xt/q tu/*node* "SELECT (t2.data).foo FROM t2"))))

(t/deftest distinct-null-2535
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO t1(_id, foo) VALUES(1, NULL)"]
                           [:sql "INSERT INTO t1(_id, foo) VALUES(2, NULL)"]])

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT DISTINCT NULL AS nil FROM t1")))

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT DISTINCT t1.foo FROM t1"))))

;; TODO move this to api-test once #2937 is in
(t/deftest throw-on-unknown-query-type
  (t/is (anomalous? [:incorrect nil "Unknown query type"]
                    (xt/q tu/*node* (Object.)))))

(t/deftest test-array-agg-2946
  (xt/submit-tx tu/*node*
                [[:put-docs :track {:xt/id :track-1 :name "foo1" :composer "bar" :album :album-1}]
                 [:put-docs :track {:xt/id :track-2 :name "foo2" :composer "bar" :album :album-1}]
                 [:put-docs :album {:xt/id :album-1 :name "foo-album"}]])


  (t/is (= {:name "foo-album", :tracks #{"foo1" "foo2"}}
           (-> (xt/q tu/*node*
                     "SELECT a.name, ARRAY_AGG(t.name) AS tracks
                  FROM track AS t, album AS a
                  WHERE t.album = a._id
                  GROUP BY a.name")
               first
               (update :tracks set)))
        "array-agg")

  #_ ;;TODO parser needs to be adpated #2948
  (t/is (= [{:name "foo-album", :tracks ["bar"]}]
           (xt/q tu/*node*
                 "SELECT a.name, ARRAY_AGG(DISTINCT t.composer) AS composer
                  FROM track AS t, album AS a
                  WHERE t.album = a._id
                  GROUP BY a.name"))
        "array-agg distinct"))

(t/deftest start-node-from-non-map-config
  (t/testing "directly using Xtdb$Config"
    (let [config-object (doto (Xtdb$Config.)
                          (.setServer (ServerConfig. nil 0 -1 42 nil)))]
      (with-open [node (xtn/start-node config-object)]
        (t/is node)
        (xt/submit-tx node [[:put-docs :docs {:xt/id :foo, :inst #inst "2021"}]])
        (t/is (= [{:e :foo, :inst (time/->zdt #inst "2021")}]
                 (xt/q node '(from :docs [{:xt/id e} inst])))))))

  (t/testing "using file based YAML config"
    (let [config-file (io/resource "test-config.yaml")]
      (with-open [node (xtn/start-node (io/file config-file))]
        (xt/submit-tx node [[:put-docs :docs {:xt/id :foo, :inst #inst "2021"}]])
        (t/is (= [{:e :foo, :inst (time/->zdt #inst "2021")}]
                 (xt/q node '(from :docs [{:xt/id e} inst]))))))))

(defn- random-maps [n]
  (let [nb-ks 5
        ks [:foo :bar :baz :toto :fufu]]
    (->> (repeatedly n #(zipmap ks (map str (repeatedly nb-ks random-uuid))))
         (map-indexed #(assoc %2 :xt/id %1)))))

(deftest resources-are-correctly-closed-on-interrupt-2800
  (let [node-dir (.toPath (io/file "target/incoming-puts-dont-cause-memory-leak"))
        node-opts {:node-dir node-dir
                   :rows-per-block 16}]
    (util/delete-dir node-dir)
    (dotimes [_ 5]
      (util/with-open [node (tu/->local-node node-opts)]
        (doseq [tx (->> (random-maps 32)
                        (map #(vector :put-docs :docs %))
                        (partition-all 16))]
          (xt/submit-tx node tx))))))

(deftest test-prepared-statements
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1 :a "one" :b 2}]
                            [:put-docs :unrelated-table {:xt/id 1 :a "a-string"}]])

  (with-open [conn (.connect tu/*node*)
              stmt (.prepareStatement ^Xtdb$Connection conn "SELECT foo.*, ? FROM foo")]
    (let [al (.getAllocator tu/*node*)
          column-fields [#xt/field {"_id" :i64}
                         #xt/field {"a" :utf8}
                         #xt/field {"b" :i64}]
          column-types {"_id" #xt/type :i64
                        "a" #xt/type :utf8
                        "b" #xt/type :i64}]

      (t/is (= (conj column-fields #xt/field {"_column_2" :i64})
               (.getFields (.executeSchema stmt [#xt/field {"?_0" :i64}])))
            "param type is assumed to be nullable")

      (with-open [args (vw/open-args al [42])]
        (.bind stmt args)
        (with-open [cursor (.openQuery stmt (QueryOpts.))]

          (t/is (= (assoc column-types "_column_2" #xt/type :i64)
                   (into {} (.getResultTypes cursor)))
                "now param value has been supplied we know its type is non-null")

          (t/is (= [[{:xt/id 1, :a "one", :b 2, :xt/column-2 42}]]
                   (tu/<-cursor cursor)))))

      (t/testing "rebound with different param types"
        (with-open [args (vw/open-args al ["fish"])]
          (.bind stmt args)
          (with-open [cursor (.openQuery stmt (QueryOpts.))]

            (t/is (= (assoc column-types "_column_2" #xt/type :utf8)
                     (into {} (.getResultTypes cursor)))
                  "now param value has been supplied we know its type is non-null")

            (t/is (= [[{:xt/id 1, :a "one", :b 2, :xt/column-2 "fish"}]]
                     (tu/<-cursor cursor))))))

      (t/testing "statement invalidation"
        (with-open [args (vw/open-args al [42])]
          (let [res [[{:xt/id 2, :a "two", :b 3, :xt/column-2 42}
                      {:xt/id 1, :a "one", :b 2, :xt/column-2 42}]]]

            (t/testing "relevant schema unchanged since preparing query"
              ;; Use conn directly so its await-token is updated and openQuery sees the new rows.
              ;; Use no-arg openQuery so queryOpts() supplies dbCat.snapshotToken(), which forces
              ;; a snapshot refresh to include the newly-committed tx.
              (xt/execute-tx conn [[:put-docs :foo {:xt/id 2 :a "two" :b 3}]])

              (.bind stmt args)
              (with-open [cursor (.openQuery stmt)]
                (t/is (= res (tu/<-cursor cursor)))))

            (t/testing "irrelevant schema changed since preparing query"

              (xt/execute-tx conn [[:put-docs :unrelated-table {:xt/id 2 :a 222}]])

              (.bind stmt args)
              (with-open [cursor (.openQuery stmt)]
                (t/is (= res (tu/<-cursor cursor)))))

            (t/testing "a column that didn't exist when the query was prepared"
              (xt/execute-tx conn [[:put-docs :bar {:xt/id 1}]])

              (with-open [bar-stmt (.prepareStatement ^Xtdb$Connection conn "SELECT * FROM bar ORDER BY _id")]
                (with-open [cursor (.openQuery bar-stmt)]
                  (t/is (= [[{:xt/id 1}]] (tu/<-cursor cursor))))

                (xt/execute-tx conn [[:put-docs :bar {:xt/id 2, :my-col "foo"}]])

                (with-open [cursor (.openQuery bar-stmt)]
                  (t/is (= [[{:xt/id 1} {:xt/id 2, :my-col "foo"}]]
                           (tu/<-cursor cursor))))))

            (t/testing "a -> union, but prepared query is still fine outside of pgwire"
              (xt/execute-tx conn [[:put-docs :foo {:xt/id 3 :a 1 :b 4}]])

              (.bind stmt args)
              (with-open [cursor (.openQuery stmt)]
                (t/is (= [[{:xt/id 2, :a "two", :b 3, :xt/column-2 42}
                           {:xt/id 1, :a "one", :b 2, :xt/column-2 42}
                           {:xt/id 3, :a 1, :b 4, :xt/column-2 42}]]
                         (tu/<-cursor cursor)))))))))))

(deftest test-prepared-statements-default-tz
  (t/testing "default-tz supplied at prepare"
    (let [ptz #xt/zone "America/New_York"]
      (with-open [conn (.connect tu/*node*)]
        (.setTimeZone ^Xtdb$Connection conn ptz)
        (with-open [stmt (.prepareStatement ^Xtdb$Connection conn "SELECT CURRENT_TIMESTAMP x")]

          (t/testing "and not at open"
            (with-open [cursor (.openQuery stmt (QueryOpts.))]
              (t/is (= ptz (.getZone ^ZonedDateTime (:x (ffirst (tu/<-cursor cursor))))))))

          (t/testing "and and also at open"
            (let [tz #xt/zone "Asia/Bangkok"]
              (with-open [cursor (.openQuery stmt (QueryOpts. nil tz))]
                (t/is (= tz (.getZone ^ZonedDateTime (:x (ffirst (tu/<-cursor cursor)))))))))))))

  (t/testing "default-tz not supplied at prepare"
    (with-open [conn (.connect tu/*node*)
                stmt (.prepareStatement ^Xtdb$Connection conn "SELECT CURRENT_TIMESTAMP x")]

      (t/testing "and not at open"
        (with-open [cursor (.openQuery stmt (QueryOpts.))]
          (t/is (= #xt/zone "Z" (.getZone ^ZonedDateTime (:x (ffirst (tu/<-cursor cursor))))))))

      (t/testing "but at open"
        (let [tz #xt/zone "Asia/Bangkok"]
          (with-open [cursor (.openQuery stmt (QueryOpts. nil tz))]
            (t/is (= tz (.getZone ^ZonedDateTime (:x (ffirst (tu/<-cursor cursor))))))))))))

(deftest test-default-param-types
  (with-open [conn (.connect tu/*node*)
              stmt (.prepareStatement conn "SELECT ? v")]
    (let [al (.getAllocator tu/*node*)]
      (t/testing "rebound with args matching the assumed type"

        (with-open [args (vw/open-args al ["42"])]
          (.bind stmt args)
          (with-open [cursor (.openQuery stmt (QueryOpts.))]
            (t/is (= [[{:v "42"}]]
                     (tu/<-cursor cursor)))))

        (t/testing "or can be rebound with a different type"
          (with-open [args (vw/open-args al [44])]
            (.bind stmt args)

            (with-open [cursor (.openQuery stmt (QueryOpts.))]
              (t/is (= [[{:v 44}]]
                       (tu/<-cursor cursor))))))))))

(deftest test-schema-ee-entry-points
  ;;test is using regclass to verify that expected EE entrypoints have access
  ;;to the new schema variable
  ;; bar's oid is allocated when the catalog first sees the table, so it can only be read back once
  ;; bar exists - hence the seed tx ahead of the rows that carry the oid as data
  (xt/execute-tx tu/*node* [[:put-docs :bar {:xt/id 0, :col 0}]])

  (let [oid (-> (xt/q tu/*node* "SELECT oid::int AS oid FROM pg_catalog.pg_class WHERE relname = 'bar'")
                first :oid)]
    (xt/execute-tx tu/*node* [[:put-docs :bar {:xt/id 1, :col oid}]
                              [:put-docs :bar {:xt/id 2, :col 1111}]])

    (t/is (= [{:v (RegClass. oid)}]
             (tu/query-ra
              '[:project {:projections [{v (cast "bar" #xt/type :regclass)}]}
                [:table {:rows [{}]}]]
              {:node tu/*node*}))
          "project")

    (t/is (= [{:v oid}]
             (tu/query-ra
              [:select {:conjuncts ['(== (cast "bar" #xt/type :regclass) v)]}
               [:table {:rows [{'v oid} {'v 111}]}]]
              {:node tu/*node*}))
          "select")

    (t/is (= [{:col oid}]
             (tu/query-ra
              '[:scan {:db-name "xtdb", :table #xt/table bar, :columns [{col (== col (cast "bar" #xt/type :regclass))}]}]
              {:node tu/*node*}))
          "scan pred")))

(t/deftest attach-and-detach-system-times-advance-past-the-latest-tx
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1}]] {:system-time #inst "2100-01-01"})
  (with-open [conn (jdbc/get-connection tu/*node*)]
    (jdbc/execute! conn ["ATTACH DATABASE new_db"])
    (jdbc/execute! conn ["DETACH DATABASE new_db"]))

  (t/is (= [#xt/zoned-date-time "2100-01-01Z[UTC]"
            #xt/zoned-date-time "2100-01-01T00:00:00.000001Z[UTC]"
            #xt/zoned-date-time "2100-01-01T00:00:00.000002Z[UTC]"]
           (mapv :system-time (xt/q tu/*node* "SELECT system_time FROM xt.txs FOR ALL VALID_TIME ORDER BY _id")))))

(t/deftest copes-with-log-time-going-backwards-3864
  (with-open [node (xtn/start-node {:log [:in-memory {:instant-src (tu/->mock-clock [#inst "2020" #inst "2019" #inst "2021"])}]})]
    (t/is (= {:tx-id 0} (xt/submit-tx node [[:put-docs :foo {:xt/id 1, :version 0}]])))
    (t/is (= {:tx-id 1} (xt/submit-tx node [[:put-docs :foo {:xt/id 1, :version 1}]])))
    (t/is (= {:tx-id 2} (xt/submit-tx node [[:put-docs :foo {:xt/id 1, :version 2}]])))

    (t/is (= [{:xt/id 0, :system-time #xt/zoned-date-time "2020-01-01Z[UTC]"}
              {:xt/id 1, :system-time #xt/zoned-date-time "2020-01-01T00:00:00.000001Z[UTC]"}
              {:xt/id 2, :system-time #xt/zoned-date-time "2021-01-01Z[UTC]"}]
             (xt/q node "SELECT _id, system_time FROM xt.txs ORDER BY _id")))))

(t/deftest startup-error-doesnt-output-integrant-system
  (t/is (thrown-with-msg? IllegalArgumentException
                          #"Port value out of range: 99999"
                          (xtn/start-node {:server {:port 99999}}))))

(t/deftest test-ts-tz-zone-first-wins-3723
  (xt/execute-tx tu/*node*
                 [[:put-docs :docs
                   {:xt/id 1 :ts #xt/zoned-date-time "2021-10-21T12:00+00:00[America/Los_Angeles]"}
                   {:xt/id 2 :ts #xt/zoned-date-time "2021-10-21T12:00+04:00"}
                   {:xt/id 3 :ts #xt/offset-date-time "2021-10-21T12:00+02:00"}]])

  (t/is (= [{:xt/id 1, :tz -7} {:xt/id 2, :tz 4} {:xt/id 3, :tz 2}]
           (xt/q tu/*node* "SELECT _id, EXTRACT(TIMEZONE_HOUR FROM ts) as tz from docs ORDER BY _id"))))

(t/deftest test-skip-txes
  (with-open [node (xtn/start-node {:indexer {:skip-txs [1]}})]
    (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :foo}]])
    (t/is (anomalous? [:fault :xtdb/skipped-tx "Transaction was skipped"]
                      (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :bar}]])))
    (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :baz}]])

    (t/testing "Can query two back out - skipped one"
      (t/is (= #{:foo :baz}
               (set (map :xt/id (xt/q node "SELECT * from xt_docs"))))))))

(t/deftest test-skipped-tx-stored-in-object-store
  (with-open [node (xtn/start-node {:indexer {:skip-txs [1]}})]
    (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :foo}]])
    (t/is (anomalous? [:fault :xtdb/skipped-tx "Transaction was skipped"]
                      (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :bar}]])))
    (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :baz}]])

    (t/testing "Verify skipped transaction is stored in object store"
      (let [buffer-pool (.getBufferPool (db/primary-db node))
            skipped-tx-path (util/->path (format "skipped-txs/%s" (util/->lex-dec-string 1)))
            stored-objects (.listAllObjects buffer-pool (util/->path "skipped-txs"))]
        (t/is (seq stored-objects) "skipped-txs directory should contain files")
        (t/is (some #(= skipped-tx-path (:key (os/<-StoredObject %))) stored-objects)
              "Skipped transaction should be stored in object store")))))

(t/deftest test-skip-txes-latest-submitted-tx-id
  (with-open [node (xtn/start-node {:indexer {:skip-txs [1]}
                                    :compactor {:threads 0}})]
    (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :foo}]])
    (t/is (anomalous? [:fault :xtdb/skipped-tx "Transaction was skipped"]
                      (xt/execute-tx node [[:put-docs :xt_docs {:xt/id :bar}]])))

    (t/testing "Can query one back out - skipped one"
      (t/is (= #{:foo} (set (map :xt/id (xt/q node "SELECT * from xt_docs"))))))

    (t/testing "Latest submitted tx id should be the one that was skipped"
      (t/is (= 1 (-> (xt/status node)
                     (get-in [:latest-completed-txs "xtdb" 0 :tx-id])))))))

(t/deftest null-to-duv-promotion-halts-ingestion-4153
  (xt/submit-tx tu/*node* ["INSERT INTO docs RECORDS {_id: 1, a: 1, b: 1.5}"])
  (xt/execute-tx tu/*node* ["INSERT INTO docs RECORDS {_id: 2, a: 2, b: 1}"])
  (tu/flush-block! tu/*node*)
  ;; on disk, b :: Union(f64,i64)

  (xt/submit-tx tu/*node* ["INSERT INTO docs RECORDS {_id: 3, b: null}"])
  ;; we don't read the disk here, so live index b :: null

  (xt/submit-tx tu/*node* ["UPDATE docs SET a = 0.1 WHERE _id = 2"])
  ;; this one promotes the null to DUV(f64,i64) but doesn't set the id=3 null correctly
  ;; setting b here instead fixes the issue because it promotes correctly before needing to read the null value out

  (xt/submit-tx tu/*node* ["UPDATE docs SET a = 0.1 WHERE _id = 3"])
  ;; we try to copy b out of the live index -> boom.
  ;; setting b here, again, fixes the issue because it doesn't need to read the null value out

  (t/is (= [{:xt/id 1, :a 1, :b 1.5} {:xt/id 2, :b 1, :a 0.1} {:xt/id 3, :a 0.1}]
           (xt/q tu/*node* ["SELECT * FROM docs ORDER BY _id"]))))

(deftest check-explicitly-for-l0-content-metadat-4185
  (with-open [node (xtn/start-node {:compactor {:threads 0}})]
    (xt/execute-tx node [[:put-docs :docs {:xt/id 1 :a #inst "2000-01-01"}]] )
    (tu/flush-block! node)

    (t/is (= [{:xt/id 1}]
             (xt/q node ["SELECT _id FROM docs WHERE a < ?" #xt/date "2500-01-01"])))))

(t/deftest able-to-override-valid-time-in-put-docs
  (xt/execute-tx tu/*node* [[:put-docs :docs
                             {:xt/id 1, :xt/valid-from #inst "2000-01-01"}
                             {:xt/id 1, :a 1}
                             {:xt/id 2, :xt/valid-from #inst "2000-01-01", :xt/valid-to #inst "2000-01-02"}]])

  (t/is (= [{:xt/id 1, :xt/valid-from (time/->zdt #inst "2000-01-01"), :xt/valid-to (time/->zdt #inst "2020-01-01")}
            {:xt/id 1, :a 1, :xt/valid-from (time/->zdt #inst "2020-01-01")}
            {:xt/id 2, :xt/valid-from (time/->zdt #inst "2000-01-01"), :xt/valid-to (time/->zdt #inst "2000-01-02")}]
           (xt/q tu/*node* "SELECT *, _valid_from, _valid_to FROM docs FOR ALL VALID_TIME ORDER BY _id, _valid_from")))

  (xt/execute-tx tu/*node* [[:put-docs {:into :docs2, :valid-from #inst "2025-01-01"}
                             {:xt/id 1, :xt/valid-from #inst "2000-01-01"}
                             {:xt/id 1, :a 1}
                             {:xt/id 2, :xt/valid-from #inst "2000-01-01", :xt/valid-to #inst "2000-01-02"}]])

  (t/is (= [{:xt/id 1, :xt/valid-from (time/->zdt #inst "2000-01-01"), :xt/valid-to (time/->zdt #inst "2025-01-01")}
            {:xt/id 1, :a 1, :xt/valid-from (time/->zdt #inst "2025-01-01")}
            {:xt/id 2, :xt/valid-from (time/->zdt #inst "2000-01-01"), :xt/valid-to (time/->zdt #inst "2000-01-02")}]
           (xt/q tu/*node* "SELECT *, _valid_from, _valid_to FROM docs2 FOR ALL VALID_TIME ORDER BY _id, _valid_from"))))

(t/deftest test-finish-block-bug
  (util/with-tmp-dirs #{path}
    (with-open [node (xtn/start-node {:log [:local {:path (.resolve path "log")}]
                                      :storage [:local {:path (.resolve path "objects")}]
                                      :compactor {:threads 0}})]
      (xt/execute-tx node [[:put-docs :docs {:xt/id :foo}]])
      (xt/execute-tx node [[:put-docs :docs {:xt/id :foo}]])
      (xt/execute-tx node [[:put-docs :docs {:xt/id :foo}]])
      (tu/flush-block! node)

      (t/is (= [{:xt/id :foo}]
               (xt/q node "SELECT * FROM docs"))))

    (with-open [node (xtn/start-node {:log [:local {:path (.resolve path "log")}]
                                      :storage [:local {:path (.resolve path "objects")}]
                                      :compactor {:threads 0}})]

      ;; FAILED - returned {:xt/id :foo} three times
      (t/is (= [{:xt/id :foo}]
               (xt/q node "SELECT * FROM docs")))

      (xt/execute-tx node [[:put-docs :docs {:xt/id :foo}]])

      ;; SUCCEEDED - returned {:xt/id :foo} once
      (t/is (= [{:xt/id :foo}]
               (xt/q node "SELECT * FROM docs"))))))

(t/deftest ingestion-stopped-on-null-col-ref-4259
  ;; "1" is a delimited column reference, not a string - it resolves to nothing, which is now a
  ;; hard error rather than a null _id (#4467)
  (t/is (anomalous? [:incorrect nil
                     #"Column not found: 1"]
                    (xt/execute-tx tu/*node* ["INSERT INTO docs RECORDS {_id: \"1\"}"]))))

(t/deftest test-field-mismatch-4271
  (xt/execute-tx tu/*node* ["INSERT INTO docs RECORDS {_id: 1, a: 1.5}"])

  (tu/flush-block! tu/*node*)

  (xt/execute-tx tu/*node* ["INSERT INTO docs RECORDS {_id: 2, a: 3, b: [2, 3, 4], c: {d: 1}}"])

  (xt/execute-tx tu/*node* ["UPDATE docs SET a = 'hello' WHERE _id = 1"])

  (t/is (= [{:xt/id 1, :a 1.5,
             :xt/valid-from (time/->zdt #inst "2020-01-01")
             :xt/valid-to (time/->zdt #inst "2020-01-03")}
            {:xt/id 1, :a "hello",
             :xt/valid-from (time/->zdt #inst "2020-01-03")}
            {:xt/id 2, :a 3, :b [2 3 4], :c {:d 1}
             :xt/valid-from (time/->zdt #inst "2020-01-02")}]

           (xt/q tu/*node* ["SELECT *, _valid_from, _valid_to
                             FROM docs FOR ALL VALID_TIME
                             ORDER BY _id, _valid_from"]))))

(t/deftest pushdown-bloom-col-renaming-at-cursor-build-time-4279
  (with-open [node (xtn/start-node)]
    (xt/execute-tx node ["INSERT INTO foo (_id) VALUES ('foo1')"
                         "INSERT INTO bar (_id, foo) VALUES ('bar1', 'foo1')"])
    (tu/flush-block! node)

    (c/compact-all! node #xt/duration "PT1S")

    (t/is (= [{:foo "foo1", :bar "bar1"}]
             (tu/query-ra '[:project {:projections [{bar _id} {foo foo/_id}]}
                            [:semi-join {:conditions [{_id vals/_column_1}]}
                             [:project {:projections [{_id bar/_id} foo/_id]}
                              [:join {:conditions [{foo/_id bar/foo}]}
                               [:rename {:prefix foo} [:scan {:db-name "xtdb", :table #xt/table foo, :columns [_id]}]]
                               [:rename {:prefix bar} [:scan {:db-name "xtdb", :table #xt/table bar, :columns [_id foo]}]]]]
                             [:rename {:prefix vals} [:table {:output-cols [_column_1], :rows [{:_column_1 "bar1"}]}]]]]
                          {:node node})))

    (t/is (= [{:xt/id "bar1"}]
             (xt/q node "FROM foo
                         JOIN bar ON bar.foo = foo._id
                         SELECT bar._id AS _id,
                         WHERE _id IN ('bar1')")))))

(t/deftest ^:integration log-backpressure-doesnt-halt-indexer-4285
  (doseq [batch (partition-all 1000 (range 400000))]
    (xt/submit-tx tu/*node* [(into [:put-docs :docs] (map (fn [idx] {:xt/id idx})) batch)]))
  (t/is (= [{:v 1 }] (xt/q tu/*node* "SELECT 1 AS v"))))

(deftest pushdown-blooms-not-working-for-l0
  (binding [c/*ignore-signal-block?* true]
    (xt/execute-tx tu/*node* [[:put-docs :xt-docs {:xt/id :foo, :col 1}]
                              [:put-docs :xt-docs {:xt/id :bar, :col 2}]])
    (tu/flush-block! tu/*node*)
    (xt/execute-tx tu/*node* [[:put-docs :xt-docs {:xt/id :toto, :col 3}]])
    (tu/flush-block! tu/*node*))

  (t/is (= [{:xt/id :toto, :col 3}]
           (tu/query-ra
            '[:join {:conditions [{col col}]}
              [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id {col (== col 3)}]}]
              [:scan {:db-name "xtdb", :table #xt/table xt_docs, :columns [_id col]}]]
            {:node tu/*node*}))))

(deftest test-decimal-support
  ;; different precisions same transactions
  (xt/execute-tx tu/*node* [[:put-docs :table
                             {:xt/id 1 :data 0.1M}
                             {:xt/id 2 :data 24580955505371094.000001M}]])
  (xt/execute-tx tu/*node* [[:put-docs :table {:xt/id 3 :data 1000000000000000000000000000000000000000000000000M}]])
  ;; different bitwidth
  (xt/execute-tx tu/*node* [[:put-docs :table
                             {:xt/id 4 :data (/ 1.0 1000000000000000000000000000000000000M)}
                             {:xt/id 5 :data 61954235709850086879078532699846656405640394575840079131296.39935M}]])

  (let [res [{:xt/id 1, :data 0.1M}
             {:xt/id 2, :data 24580955505371094.000001M}
             {:xt/id 3 :data 1000000000000000000000000000000000000000000000000M}
             {:xt/id 4 :data (/ 1.0 1000000000000000000000000000000000000M)}
             {:xt/id 5 :data 61954235709850086879078532699846656405640394575840079131296.39935M}]]

    (t/is (= res (xt/q tu/*node* "SELECT * FROM table ORDER BY _id")))

    (tu/flush-block! tu/*node*)
    (c/compact-all! tu/*node* #xt/duration "PT1S")

    (t/is (= res (xt/q tu/*node* "SELECT * FROM table ORDER BY _id")))))

(t/deftest test-erase-followed-by-join-4577
  (xt/execute-tx tu/*node* ["INSERT INTO foo (_id, name) VALUES (1, 'foo'), (2, 'bar')"])
  (xt/execute-tx tu/*node* ["INSERT INTO bar (_id, name, foo_id) VALUES (1, 'baz', 1), (2, 'qux', 1), (3, 'qux', 2)"])
  (tu/flush-block! tu/*node*)

  (xt/execute-tx tu/*node* ["ERASE FROM foo WHERE _id = 2"])
  (t/is (= [{:bar-name "baz", :name "foo", :xt/id 1}]
           (xt/q tu/*node* "SELECT f._id, f.name, b.name AS bar_name
                            FROM foo f
                            JOIN bar b ON f._id = b._id")))

  (tu/flush-block! tu/*node*)
  (c/compact-all! tu/*node* #xt/duration "PT2S")

  ;; threw Field type mismatch
  (t/is (= [{:bar-name "baz", :name "foo", :xt/id 1}]
           (xt/q tu/*node* "SELECT f._id, f.name, b.name AS bar_name
                               FROM foo f
                               JOIN bar b ON f._id = b._id"))))

(t/deftest test-field-mismatch-4595
  (binding [c/*ignore-signal-block?* true]
    (xt/execute-tx tu/*node* [[:put-docs :system {:xt/id 1}]])
    (xt/execute-tx tu/*node* [[:put-docs :device {:xt/id 2, :system_id 1, :foo "foo"}]])

    (tu/flush-block! tu/*node*)

    (xt/execute-tx tu/*node* [[:put-docs :device {:xt/id 3, :system_id 1, :bar "bar"}]])

    (tu/flush-block! tu/*node*)

    (t/is (= {:res [{:xt/id 2, :foo "foo"} {:xt/id 3, :bar "bar"}],
              :types '{_id #xt/type :i64
                       bar #xt/type [:? :utf8]
                       foo #xt/type [:? :utf8]}}
             (tu/query-ra '[:sort {:order-specs [[_id]]}
                            [:scan {:db-name "xtdb", :table #xt/table device, :columns [_id foo bar]}]]
                          {:node tu/*node*
                           :with-types? true})))

    (t/is (= [{:xt/id 1}]
             (xt/q tu/*node* "FROM system WHERE EXISTS(FROM device WHERE system._id = device.system_id)")))))

(t/deftest test-unconsumed-nodes-4675
  ;; a :: nullable i64
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :a 1}, {:xt/id 2}]])
  (tu/flush-block! tu/*node*)

  ;; a :: null in this block
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 3, :a nil}]])
  (tu/flush-block! tu/*node*)

  (c/compact-all! tu/*node* #xt/duration "PT1S")

  (t/is (= ["l00-rc-b00.arrow" "l00-rc-b01.arrow" "l01-rc-b00.arrow"

            ;; previously this one failed to compact with 'unconsumed nodes' error.
            "l01-rc-b01.arrow"]

           (->> (.listAllObjects (.getBufferPool (db/primary-db tu/*node*))
                                 (util/->path "tables/public$docs/meta/"))
                (mapv (comp str #(.getFileName ^Path %) :key os/<-StoredObject)))))

  (t/is (= [{:xt/id 1, :a 1} {:xt/id 2} {:xt/id 3}]
           (xt/q tu/*node* "SELECT * FROM docs ORDER BY _id"))))

(t/deftest test-unconsumed-nodes-struct-duv-4675
  ;; a :: DUV
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :a {:b 2}}, {:xt/id 2, :a {:b "test"}}]])
  (tu/flush-block! tu/*node*)

  ;; a :: null in this block
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 3, :a {}}]])
  (tu/flush-block! tu/*node*)

  (c/compact-all! tu/*node* #xt/duration "PT1S")

  (t/is (= ["l00-rc-b00.arrow" "l00-rc-b01.arrow" "l01-rc-b00.arrow"

            ;; previously this one failed to compact with 'unconsumed nodes' error.
            "l01-rc-b01.arrow"]

           (->> (.listAllObjects (.getBufferPool (db/primary-db tu/*node*))
                                 (util/->path "tables/public$docs/meta/"))
                (mapv (comp str #(.getFileName ^Path %) :key os/<-StoredObject)))))

  (t/is (= [{:xt/id 1, :a {:b 2}} {:xt/id 2, :a {:b "test"}} {:xt/id 3, :a {}}]
           (xt/q tu/*node* "SELECT * FROM docs ORDER BY _id"))))

(t/deftest test-unconsumed-nodes-nullable-into-duv-4675
  ;; a :: nullable i64
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :a 3}, {:xt/id 2}]])
  (tu/flush-block! tu/*node*)

  ;; a :: DUV
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 3, :a 4} {:xt/id 4, :a "hello"}]])
  (tu/flush-block! tu/*node*)

  (c/compact-all! tu/*node* #xt/duration "PT1S")

  (t/is (= ["l00-rc-b00.arrow" "l00-rc-b01.arrow" "l01-rc-b00.arrow"

            ;; previously this one failed to compact with 'unconsumed nodes' error.
            "l01-rc-b01.arrow"]

           (->> (.listAllObjects (.getBufferPool (db/primary-db tu/*node*))
                                 (util/->path "tables/public$docs/meta/"))
                (mapv (comp str #(.getFileName ^Path %) :key os/<-StoredObject)))))

  (t/is (= [{:xt/id 1, :a 3} {:xt/id 2} {:xt/id 3, :a 4} {:xt/id 4, :a "hello"}]
           (xt/q tu/*node* "SELECT * FROM docs ORDER BY _id"))))

(t/deftest test-log-processor-disabled
  (with-open [node (xtn/start-node {:indexer {:enabled? false}
                                    :compactor {:threads 0}})]
    (t/is (anomalous? [:fault nil "log processor not initialised"]
                      (xt/execute-tx node [[:put-docs :docs {:xt/id 1}]])))

    (t/is (= [{:v 1}] (xt/q node "SELECT 1 AS v")))))

(t/deftest test-merge-fields-npe-4721
  (xt/execute-tx tu/*node* [[:put-docs :docs {:h {:b #{}} :xt/id 1}]])
  (xt/execute-tx tu/*node* [[:put-docs :docs {:h {}, :xt/id 1} {:xt/id 1}]])
  (t/is (= [{:xt/id 1}] (xt/q tu/*node* "SELECT * FROM docs"))))

(t/deftest test-info-schema-with-empty-set-children-4774
  (xt/execute-tx tu/*node* [[:put-docs :docs {:h {:b #{}} :xt/id 1}]])
  (xt/execute-tx tu/*node* [[:put-docs :docs {:h {}, :xt/id 1} {:xt/id 1}]])
  (t/is (= [{:column-name "_id"}
            {:column-name "_system_from"}
            {:column-name "_system_to"}
            {:column-name "_valid_from"}
            {:column-name "_valid_to"}
            {:column-name "h"}]
           (xt/q tu/*node* "SELECT column_name FROM information_schema.columns WHERE table_name = 'docs'"))))

(t/deftest test-string-escaping-in-vectors
  (t/testing "curly braces - #4858"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1 :a ["}"]}]])
    (t/is (= [{:xt/id 1 :a ["}"]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 1"))))

  (t/testing "question mark and curly brace - #4859"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 2 :a ["?{"]}]])
    (t/is (= [{:xt/id 2 :a ["?{"]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 2"))))

  (t/testing "commas"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 3 :a ["," ",hello" "hello,world"]}]])
    (t/is (= [{:xt/id 3 :a ["," ",hello" "hello,world"]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 3"))))

  (t/testing "spaces"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 4 :a ["a " "b " " c " "hello world"]}]])
    (t/is (= [{:xt/id 4 :a ["a " "b " " c " "hello world"]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 4"))))

  (t/testing "quotes"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 5 :a ["\"quoted\""]}]])
    (t/is (= [{:xt/id 5 :a ["\"quoted\""]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 5"))))

  (t/testing "backslashes"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 6 :a ["a\\b\\c"]}]])
    (t/is (= [{:xt/id 6 :a ["a\\b\\c"]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 6"))))

  (t/testing "empty string"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 7 :a [""]}]])
    (t/is (= [{:xt/id 7 :a [""]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 7"))))

  (t/testing "literal NULL string"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 8 :a ["NULL"]}]])
    (t/is (= [{:xt/id 8 :a ["NULL"]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 8"))))
  
  (t/testing "escape characters"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 9 :a ["\n" "\t" "\r"]}]])
    (t/is (= [{:xt/id 9 :a ["\n" "\t" "\r"]}]
             (xt/q tu/*node* "SELECT * FROM docs WHERE _id = 9")))))

(t/deftest dml-mixed-record-id-types-4876
  (t/testing "xtql"
    (xt/execute-tx tu/*node* [[:put-docs :xtqldocs {:xt/id 0} {:xt/id "foo"} {:xt/id :bar} {:xt/id #uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"}]])
    (tu/flush-block! tu/*node*)
    (c/compact-all! tu/*node* #xt/duration "PT1S")
    (t/is (= (set [{:xt/id 0} {:xt/id "foo"} {:xt/id :bar} {:xt/id #uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"}])
             (set (xt/q tu/*node* "SELECT * FROM xtqldocs"))))
    (xt/execute-tx tu/*node* [[:delete-docs :xtqldocs 0 "foo" :bar #uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"]])
    (xt/execute-tx tu/*node* [[:erase-docs :xtqldocs 0 "foo" :bar #uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"]])
    (t/is (empty? (xt/q tu/*node* "SELECT * FROM xtqldocs"))))
  
  (t/testing "sql"
    (xt/execute-tx tu/*node* [[:sql "INSERT INTO sqldocs (_id) VALUES (?)" [0] ["foo"] [:bar] [#uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"]]])
    (tu/flush-block! tu/*node*)
    (c/compact-all! tu/*node* #xt/duration "PT1S")
    (xt/execute-tx tu/*node* [[:sql "UPDATE sqldocs SET foo = 'bar' WHERE _id = ?" [0] ["foo"] [:bar] [#uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"]]])
    (t/is (= (set [{:xt/id 0 :foo "bar"}
                   {:xt/id "foo" :foo "bar"}
                   {:xt/id :bar :foo "bar"}
                   {:xt/id #uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3" :foo "bar"}])
             (set (xt/q tu/*node* "SELECT * FROM sqldocs"))))
    (xt/execute-tx tu/*node* [[:sql "DELETE FROM sqldocs WHERE _id = ?" [0] ["foo"] [:bar] [#uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"]]])
    (xt/execute-tx tu/*node* [[:sql "ERASE FROM sqldocs WHERE _id = ?" [0] ["foo"] [:bar] [#uuid "a3a3690b-e3a7-4e62-b03e-69cf9982ebd3"]]])
    (t/is (empty? (xt/q tu/*node* "SELECT * FROM sqldocs")))))

(t/deftest tx-user-metadata-4781
  (with-open [conn (jdbc/get-connection tu/*node*)]
    (t/testing "as a literal"
      (jdbc/execute! conn ["BEGIN READ WRITE WITH (METADATA = {source: 'mobile-app', tags: ['tag1', 'tag2']})"])
      (jdbc/execute! conn ["INSERT INTO foo (_id) VALUES (42)"])
      (jdbc/execute! conn ["COMMIT"]))

    (t/testing "as a param"
      (jdbc/execute! conn ["BEGIN READ WRITE WITH (METADATA ?)" {:source "browser", :tags ["tag2" "tag3"]}])
      (jdbc/execute! conn ["INSERT INTO foo (_id) VALUES (43)"])
      (jdbc/execute! conn ["COMMIT"]))

    (t/testing "via Clojure API"
      (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 100}]]
                     {:metadata {:source "clojure-api"
                                 :tags ["api-test"]
                                 :request-id "req-12345"}}))

    (t/is (= [{:xt/id 42}, {:xt/id 43}, {:xt/id 100}]
             (xt/q conn ["SELECT _id from foo ORDER BY _id"])))

    (t/is (= [{:xt/id 0, :system-time #xt/zdt "2020-01-01T00:00Z[UTC]"
               :committed true,
               :user-metadata {:source "mobile-app", :tags ["tag1" "tag2"]}}
              {:xt/id 1, :system-time #xt/zdt "2020-01-02T00:00Z[UTC]",
               :committed true,
               :user-metadata {:source "browser", :tags ["tag2" "tag3"]}}
              {:xt/id 2, :system-time #xt/zdt "2020-01-03T00:00Z[UTC]"
               :committed true,
               :user-metadata {:source "clojure-api", :tags ["api-test"], :request-id "req-12345"}}]
             (xt/q conn ["SELECT * FROM xt.txs ORDER BY _id"])))))

(deftest uris-are-normalised-whichever-path-they-enter-by
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :u (java.net.URI. "HTTP://Example.COM/a/../b")}]
                            [:put-docs :docs {:xt/id 2, :u (java.net.URI. "http://example.com/b")}]
                            [:sql "INSERT INTO docs (_id, u) VALUES (3, URI 'Http://EXAMPLE.com/b')"]
                            [:sql "INSERT INTO docs (_id, u) VALUES (4, ?::uri)" ["HTTP://example.com/c/../b"]]])

  (t/is (= [{:xt/id 1, :u #xt/uri "http://example.com/b"}
            {:xt/id 2, :u #xt/uri "http://example.com/b"}
            {:xt/id 3, :u #xt/uri "http://example.com/b"}
            {:xt/id 4, :u #xt/uri "http://example.com/b"}]
           (xt/q tu/*node* "SELECT _id, u FROM docs ORDER BY _id")))

  (t/is (= [{:n 4, :u #xt/uri "http://example.com/b"}]
           (xt/q tu/*node* "SELECT count(*) AS n, u FROM docs GROUP BY u"))
        "one group")

  (t/is (= [{:n 4}]
           (xt/q tu/*node* ["SELECT count(*) AS n FROM docs WHERE u = ?" (java.net.URI. "HTTP://EXAMPLE.com/b")])))

  (t/is (= [{:u [#xt/uri "http://example.com/b"], :s {:k #xt/uri "http://example.com/b"}}]
           (xt/q tu/*node* ["SELECT [?] AS u, OBJECT(k: ?) AS s"
                            (java.net.URI. "HTTP://Example.com/x/../b") (java.net.URI. "HTTP://Example.com/x/../b")]))
        "in-process params, nested"))

(deftest uri-ordering-agrees-with-order-by
  (xt/execute-tx tu/*node* [[:put-docs :docs
                             {:xt/id 1, :u (java.net.URI. "http://h/😀")}
                             {:xt/id 2, :u (java.net.URI. "http://h/a")}
                             {:xt/id 3, :u (java.net.URI. "http://h/！")}]])
  (tu/flush-block! tu/*node*)

  (t/is (= [{:xt/id 2} {:xt/id 3} {:xt/id 1}]
           (xt/q tu/*node* "SELECT _id FROM docs ORDER BY u")))

  (t/is (= [{:l 2, :r 1} {:l 2, :r 3} {:l 3, :r 1}]
           (xt/q tu/*node* "SELECT a._id AS l, b._id AS r FROM docs a, docs b WHERE a.u < b.u ORDER BY l, r")))

  (t/is (= [{:xt/id 3}]
           (xt/q tu/*node* ["SELECT _id FROM docs WHERE u BETWEEN ? AND ?"
                            (java.net.URI. "http://h/b") (java.net.URI. "http://h/￿")]))
        "after a flush, so the scan's metadata is consulted"))

(deftest uri-equality-agrees-with-joins-on-a-non-normal-spelling
  (with-open [docs (Relation. tu/*allocator*
                              (doto (LinkedHashMap.)
                                (.put "_id" (Vector/fromList tu/*allocator* #xt/type :i64 [1 2]))
                                (.put "u" (UriVector. ^Utf8Vector (Vector/fromList tu/*allocator* #xt/type :utf8
                                                                                   ["HTTP://Example.com/b" "http://example.com/b"]))))
                              2)
              conn (.connect ^Xtdb tu/*node*)]
    (.executeTx conn [(TxOp$PutDocs. "public" "docs" nil nil docs)] (TxOpts.)))

  (t/is (= [{:l 1, :r 1} {:l 2, :r 2}]
           (xt/q tu/*node* "SELECT a._id AS l, b._id AS r FROM docs a JOIN docs b ON a.u = b.u ORDER BY l, r")))

  (t/is (= [{:l 1, :r 1, :eq true} {:l 1, :r 2, :eq false} {:l 2, :r 1, :eq false} {:l 2, :r 2, :eq true}]
           (xt/q tu/*node* "SELECT a._id AS l, b._id AS r, a.u = b.u AS eq FROM docs a, docs b ORDER BY l, r"))))

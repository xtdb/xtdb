(ns xtdb.pgwire-protocol-test
  (:require [clojure.test :as t :refer [deftest]]
            [jsonista.core :as json]
            [xtdb.authn-test :as authn-test]
            [xtdb.pgwire :as pgwire]
            [xtdb.pgwire.io :as pgio]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import [java.lang AutoCloseable]
           [java.nio.charset StandardCharsets]
           [java.time Clock InstantSource]
           xtdb.api.SingleRootUserAuthenticator
           xtdb.JsonLdSerde
           [xtdb.pgwire PgType]))

(def ^:dynamic ^:private *port* nil)

(defn with-port [f]
  (let [server (-> tu/*node* :system :xtdb.pgwire/server)]
    (binding [*port* (:port server)]
      (f))))

(t/use-fixtures :each tu/with-mock-clock tu/with-node with-port)

(defn bytes->str [^bytes arr]
  (String. arr StandardCharsets/UTF_8))

(defrecord RecordingFrontend [!in-msgs !out-msgs]
  pgio/Frontend
  (send-client-msg! [_ msg-def]
    (swap! !in-msgs conj [(:name msg-def)])
    nil)

  (send-client-msg! [_ msg-def data]
    (let [data (case (:name msg-def)
                 :msg-data-row (update data :vals (partial mapv bytes->str))
                 :msg-error-response (update-in data [:error-fields :detail]
                                                (fn [^String detail]
                                                  (try
                                                    (some-> detail (JsonLdSerde/decodeJsonLd))
                                                    (catch Exception e
                                                      (prn detail)
                                                      detail))))
                 data)]
      (swap! !in-msgs conj [(:name msg-def) data]))
    nil)

  ;; no wire framing here, so nothing to bound
  (read-client-msg! [_ _max-length]
    (let [msg (first @!out-msgs)]
      (swap! !out-msgs rest)
      (when-not msg (throw (Exception. "No more messages")))
      msg))

  (host-address [_] "127.0.0.1")

  AutoCloseable
  (close [_]))

(defn ->recording-frontend
  ([] (->recording-frontend []))
  ([out-msg] (->RecordingFrontend (atom []) (atom out-msg))))

(defn ->conn
  (^java.lang.AutoCloseable [frontend] (->conn frontend {} nil))
  (^java.lang.AutoCloseable [frontend startup-opts] (->conn frontend startup-opts nil))
  (^java.lang.AutoCloseable [frontend startup-opts root-password]
   (let [authn (SingleRootUserAuthenticator. root-password)
         conn (pgwire/map->Connection {:server {:server-state (atom {:parameters {"server_encoding" "UTF8"
                                                                                  "client_encoding" "UTF8"
                                                                                  "DateStyle" "ISO"
                                                                                  "IntervalStyle" "ISO_8601"}})
                                                :node (assoc tu/*node* :authn authn)}
                                       :allocator (util/->child-allocator (.getAllocator tu/*node*) "pgwire-test-conn")
                                       :frontend frontend
                                       :cid -1
                                       :!closing? (atom false)
                                       :conn-state (atom {:session {:clock (Clock/systemUTC)}})
                                       :default-db "xtdb"})]
     (try
       (pgwire/cmd-startup-pg30 conn startup-opts)
       (catch Exception e
         (if (::pgwire/error-code (ex-data e))
           (doto conn
             (pgwire/send-ex e)
             (pgwire/handle-msg* {:msg-name :msg-terminate}))

           (throw e)))))))

(deftest test-startup
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend [{:msg-name :msg-password :password "xtdb"}])]
    (with-open [_ (->conn frontend {"user" "xtdb", "database" "xtdb"} "xtdb")]
      (t/is (= [[:msg-auth {:result 3}]
                [:msg-auth {:result 0}]
                [:msg-parameter-status {:parameter "application_name", :value "XTDB PGWire"}]
                [:msg-parameter-status {:parameter "server_encoding", :value "UTF8"}]
                [:msg-parameter-status {:parameter "client_encoding", :value "UTF8"}]
                [:msg-parameter-status {:parameter "DateStyle", :value "ISO"}]
                [:msg-parameter-status {:parameter "IntervalStyle", :value "ISO_8601"}]
                [:msg-parameter-status {:parameter "user", :value "xtdb"}]
                [:msg-parameter-status {:parameter "database", :value "xtdb"}]
                [:msg-backend-key-data {:process-id -1, :secret-key 0}]
                [:msg-ready {:status :idle}]]
               @!in-msgs))

      (reset! !in-msgs []))))

(deftest test-auth-failure
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend [{:msg-name :msg-simple-query, :query "SELECT 1"}])]
    (with-open [_ (->conn frontend {"user" "xtdb", "database" "xtdb"} "xtdb")]

      (t/is (= [[:msg-auth {:result 3}]
                [:msg-error-response
                 {:error-fields
                  {:severity "ERROR",
                   :localized-severity "ERROR",
                   :sql-state "28000",
                   :message "password authentication failed for user: xtdb"
                   :detail nil}}]]
               @!in-msgs)))))

(deftest test-simple-query
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend {})]
    (with-open [conn (->conn frontend {"database" "xtdb"})]
      (reset! !in-msgs [])

      (pgwire/handle-msg conn {:msg-name :msg-simple-query, :query "SELECT 1"})

      (t/is (= [[:msg-row-description
                 {:columns
                  [{:column-name "_column_1",
                    :table-oid 0,
                    :column-attribute-number 0,
                    :column-oid 20,
                    :typlen 8,
                    :type-modifier -1,
                    :result-format :text}]}]
                [:msg-data-row {:vals ["1"]}]
                [:msg-command-complete {:command "SELECT 1"}]
                [:msg-ready {:status :idle}]]
               @!in-msgs)))))

(deftest an-oid-column-is-described-with-typlen-4
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend {})]
    (with-open [conn (->conn frontend {"database" "xtdb"})]
      (reset! !in-msgs [])

      (pgwire/handle-msg conn {:msg-name :msg-simple-query, :query "SELECT 16386::oid o"})

      (t/is (= [:msg-row-description
                {:columns [{:column-name "o", :table-oid 0, :column-attribute-number 0,
                            :column-oid 26, :typlen 4, :type-modifier -1, :result-format :text}]}]
               (first @!in-msgs))))))

(deftest test-dml-planning-warning-surfaces
  ;; DML executes by buffering (re-planned server-side); pgwire prepares it at prepare-time only to surface
  ;; planning warnings. A NULLS ordering inside an ordered-set aggregate is ignored-with-a-warning, so a DML
  ;; sourcing from one must still deliver a notice to the client.
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend {})]
    (with-open [conn (->conn frontend {"database" "xtdb"})]
      (reset! !in-msgs [])

      (pgwire/handle-msg conn {:msg-name :msg-simple-query
                               :query (str "INSERT INTO foo SELECT PERCENTILE_CONT(0.5) WITHIN GROUP "
                                           "(ORDER BY n NULLS FIRST) AS _id FROM (VALUES (1), (2)) AS t(n)")})

      (t/is (contains? (->> @!in-msgs
                            (keep (fn [[nm data]]
                                    (when (= :msg-notice-response nm) (:message (:notice-fields data)))))
                            set)
                       "NULL ordering is ignored for percentile_cont (nulls are excluded from ordered-set aggregates)")))))

(defn extended-query
  ([conn query] (extended-query conn query [] []))
  ([conn query param-oids args]
   (let [portal-name "pg-test"
         stmt-name "pg-test"]
     (pgwire/handle-msg conn {:msg-name :msg-parse :stmt-name stmt-name :query query :param-oids param-oids})
     (pgwire/handle-msg conn {:msg-name :msg-bind
                              :portal-name portal-name :stmt-name stmt-name
                              :arg-format (repeat (count args) :text)
                              ;; we are assuming strings for now
                              :args (map #(.getBytes ^String %) args)
                              ;; can be ommitted
                              :result-format nil})
     (pgwire/handle-msg conn {:msg-name :msg-describe :describe-type :prepared-stmt :describe-name stmt-name})
     (pgwire/handle-msg conn {:msg-name :msg-execute :portal-name portal-name :limit 0})
     (pgwire/handle-msg conn {:msg-name :msg-sync}))))

(deftest test-extended-query
  (let [insert "INSERT INTO docs (_id, name) VALUES ('aln', $1)"
        param-types [(.getOid PgType/PG_TEXT)]
        param-values ["alan"]
        query "SELECT * FROM docs"
        {:keys [!in-msgs] :as frontend} (->recording-frontend)]
    (with-open [conn (->conn frontend {"user" "xtdb"
                                       "database" "xtdb"})]
      (reset! !in-msgs [])
      (extended-query conn insert param-types param-values)


      (t/is (= [[:msg-parse-complete]
                [:msg-bind-complete]
                [:msg-parameter-description {:parameter-oids [25]}]
                [:msg-no-data]
                [:msg-command-complete {:command "INSERT 0 0"}]
                [:msg-ready {:status :idle}]]
               @!in-msgs))

      (reset! !in-msgs [])
      (extended-query conn query)

      (t/is (= [[:msg-parse-complete]
                [:msg-bind-complete]
                [:msg-parameter-description {:parameter-oids []}]
                [:msg-row-description
                 {:columns
                  [{:column-name "_id",
                    :table-oid 0,
                    :column-attribute-number 0,
                    :column-oid 25,
                    :typlen -1,
                    :type-modifier -1,
                    :result-format :text}
                   {:column-name "name",
                    :table-oid 0,
                    :column-attribute-number 0,
                    :column-oid 25,
                    :typlen -1,
                    :type-modifier -1,
                    :result-format :text}]}]
                [:msg-data-row {:vals ["aln" "alan"]}]
                [:msg-command-complete {:command "SELECT 1"}]
                [:msg-ready {:status :idle}]]
               @!in-msgs)))))

(deftest test-wrong-param-encoding-3653
  (let [param-types [(.getOid PgType/PG_TIMESTAMP)]
        param-values ["alan"]
        query "SELECT $1 as v"
        {:keys [!in-msgs] :as frontend} (->recording-frontend)]
    (with-open [conn (->conn frontend {"user" "xtdb"
                                       "database" "xtdb"})]
      (reset! !in-msgs [])
      (extended-query conn query param-types param-values)

      (t/is (= [[:msg-parse-complete]
                [:msg-error-response
                 {:error-fields
                  {:severity "ERROR",
                   :localized-severity "ERROR",
                   :sql-state "22P02",
                   :message "Text 'alan' could not be parsed at index 0"
                   :detail {"category" "incorrect"
                            "code" "xtdb.pgwire/invalid-arg-representation"
                            "message" "Text 'alan' could not be parsed at index 0"
                            "data" {"arg-idx" 0, "arg-format" "text"}}}}]
                [:msg-ready {:status :idle}]]
               @!in-msgs)))))

(deftest test-simple-query-with-params-fails-3605
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend)]
    (with-open [conn (->conn frontend {"user" "xtdb"
                                       "database" "xtdb"})]
      (reset! !in-msgs [])

      (pgwire/handle-msg conn {:msg-name :msg-simple-query, :query "SELECT $1"})

      (t/is (= [[:msg-error-response
                 {:error-fields
                  {:severity "ERROR",
                   :localized-severity "ERROR",
                   :sql-state "08P01",
                   :message "Parameters not allowed in simple queries"
                   :detail nil}}]
                [:msg-ready {:status :idle}]]
               @!in-msgs)))))

(defn ->utf8-col [col-name]
  {:column-name col-name,
   :table-oid 0,
   :column-attribute-number 0,
   :column-oid 20,
   :typlen 8,
   :type-modifier -1,
   :result-format :text})

(deftest test-multi-stmts
  ;; all of the tools try to be too helpful here, so we have to go low-level

  (letfn [(test [q]
            (let [{:keys [!in-msgs] :as frontend} (->recording-frontend)]
              (with-open [conn (->conn frontend {"user" "xtdb"
                                                 "database" "xtdb"})]
                (reset! !in-msgs [])
                (pgwire/handle-msg* conn {:msg-name :msg-simple-query, :query q})
                @!in-msgs)))]

    (t/testing "two selects"
      (t/is (= [[:msg-row-description {:columns [(->utf8-col "one")]}]
                [:msg-data-row {:vals ["1"]}]
                [:msg-command-complete {:command "SELECT 1"}]

                [:msg-row-description {:columns [(->utf8-col "two")]}]
                [:msg-data-row {:vals ["2"]}]
                [:msg-command-complete {:command "SELECT 1"}]
                [:msg-ready {:status :idle}]]

               (test "SELECT 1 one; SELECT 2 two;"))))

    (t/testing "with COMMIT"
      (t/is (= [[:msg-command-complete {:command "INSERT 0 0"}]
                [:msg-command-complete {:command "COMMIT"}]
                [:msg-row-description {:columns [(->utf8-col "_id")]}]
                [:msg-data-row {:vals ["1"]}]
                [:msg-command-complete {:command "SELECT 1"}]
                [:msg-ready {:status :idle}]]

               (test "INSERT INTO foo RECORDS {_id: 1}; COMMIT; SELECT * FROM foo;"))))

    (t/testing "query then DML fails"
      (t/is (= [[:msg-row-description {:columns [(->utf8-col "one")]}]
                [:msg-data-row {:vals ["1"]}]
                [:msg-command-complete {:command "SELECT 1"}]
                [:msg-error-response {:error-fields
                                      {:severity "ERROR", :localized-severity "ERROR", :sql-state "08P01",
                                       :message "DML is not allowed in a READ ONLY transaction"
                                       :detail {"category" "incorrect"
                                                "code" "xtdb/dml-in-read-only-tx"
                                                "message" "DML is not allowed in a READ ONLY transaction"
                                                "data" {"query" "INSERT INTO foo RECORDS {_id: 1}"}}}}]
                [:msg-ready {:status :idle}]]

               (test "SELECT 1 one; INSERT INTO foo RECORDS {_id: 1}"))))

    (t/testing "DML then query fails"
      (t/is (= [[:msg-command-complete {:command "INSERT 0 0"}]
                [:msg-row-description {:columns [(->utf8-col "one")]}]
                [:msg-error-response {:error-fields
                                      {:severity "ERROR", :localized-severity "ERROR", :sql-state "08P01",
                                       :message "Queries are unsupported in a DML transaction"
                                       :detail {"category" "incorrect"
                                                "code" "xtdb/queries-in-read-write-tx"
                                                "message" "Queries are unsupported in a DML transaction"
                                                "data" {"query" "SELECT 1 one"}}}}]
                [:msg-ready {:status :idle}]]

               (test "INSERT INTO foo RECORDS {_id: 1}; SELECT 1 one"))))

    (t/testing "leaves an explicit transaction open"
      (t/is (= [[:msg-command-complete {:command "BEGIN"}]
                [:msg-row-description {:columns [(->utf8-col "one")]}]
                [:msg-data-row {:vals ["1"]}]
                [:msg-command-complete {:command "SELECT 1"}]
                [:msg-ready {:status :transaction}]]
               (test "BEGIN; SELECT 1 one;"))))

    (t/testing "leaves an explicit transaction open even on failure"
      (t/is (= [[:msg-command-complete {:command "BEGIN"}]
                [:msg-row-description {:columns [(->utf8-col "boom")]}]
                [:msg-error-response {:error-fields
                                      {:severity "ERROR", :localized-severity "ERROR", :sql-state "08P01"
                                       :message "data exception - division by zero"
                                       :detail {"category" "incorrect"
                                                "code" "xtdb.expression/division-by-zero"
                                                "message" "data exception - division by zero"}}}]
                [:msg-ready {:status :failed-transaction}]]
               (test "BEGIN; SELECT 1/0 boom;"))))

    (t/testing "can't BEGIN after a query"
      (t/is (= [[:msg-row-description {:columns [(->utf8-col "one")]}]
                [:msg-data-row {:vals ["1"]}]
                [:msg-command-complete {:command "SELECT 1"}]
                [:msg-error-response {:error-fields
                                      {:severity "ERROR", :localized-severity "ERROR", :sql-state "08P01",
                                       :message "transaction already started"
                                       :detail {"category" "incorrect", "code" "xtdb/tx-already-open", "message" "transaction already started"}}}]
                [:msg-ready {:status :idle}]]
               (test "SELECT 1 one; BEGIN"))))))

(deftest test-cursor-protocol-messages-5131
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend)
        portal-name "cursor-test"
        stmt-name "cursor-stmt"]
    (with-open [conn (->conn frontend {"user" "xtdb" "database" "xtdb"})]
      (reset! !in-msgs [])
      (pgwire/handle-msg conn {:msg-name :msg-simple-query
                               :query "INSERT INTO foo RECORDS {_id: 1}, {_id: 2}, {_id: 3}"})

      (t/testing "Execute with limit returns portal-suspended"
        (reset! !in-msgs [])
        (pgwire/handle-msg conn {:msg-name :msg-simple-query
                                 :query "BEGIN"})
        (pgwire/handle-msg conn {:msg-name :msg-parse :stmt-name stmt-name
                                 :query "SELECT _id FROM foo ORDER BY _id" :param-oids []})
        (pgwire/handle-msg conn {:msg-name :msg-bind
                                 :portal-name portal-name :stmt-name stmt-name
                                 :arg-format [] :args [] :result-format nil})
        (pgwire/handle-msg conn {:msg-name :msg-describe :describe-type :portal :describe-name portal-name})
        (pgwire/handle-msg conn {:msg-name :msg-execute :portal-name portal-name :limit 2})
        (pgwire/handle-msg conn {:msg-name :msg-sync})

        (t/is (= [[:msg-command-complete {:command "BEGIN"}]
                  [:msg-ready {:status :transaction}]
                  [:msg-parse-complete]
                  [:msg-bind-complete]
                  [:msg-row-description {:columns [{:column-name "_id"
                                                    :table-oid 0 :column-attribute-number 0
                                                    :column-oid 20 :typlen 8
                                                    :type-modifier -1 :result-format :text}]}]
                  [:msg-data-row {:vals ["1"]}]
                  [:msg-data-row {:vals ["2"]}]
                  [:msg-portal-suspended]
                  [:msg-ready {:status :transaction}]]
                 @!in-msgs)))

      (t/testing "Subsequent Execute returns remaining rows and command-complete"
        (reset! !in-msgs [])
        (pgwire/handle-msg conn {:msg-name :msg-execute :portal-name portal-name :limit 2})
        (pgwire/handle-msg conn {:msg-name :msg-sync})
        (pgwire/handle-msg conn {:msg-name :msg-terminate})

        (t/is (= [[:msg-data-row {:vals ["3"]}]
                  [:msg-command-complete {:command "SELECT 3"}]
                  [:msg-ready {:status :transaction}]]
                 @!in-msgs))))))

;; When result-size = limit, we require one extra Execute round-trip to discover the cursor is exhausted.
;; We could avoid this by augmenting cursors with a 'hasMore' check, but accepting this for now.
(deftest test-cursor-row-count-equals-limit-5131
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend)
        portal-name "cursor-test"
        stmt-name "cursor-stmt"]
    (with-open [conn (->conn frontend {"user" "xtdb" "database" "xtdb"})]
      (reset! !in-msgs [])
      (pgwire/handle-msg conn {:msg-name :msg-simple-query
                               :query "INSERT INTO bar RECORDS {_id: 1}, {_id: 2}"})

      (t/testing "First Execute: row count = limit, returns portal-suspended"
        (reset! !in-msgs [])
        (pgwire/handle-msg conn {:msg-name :msg-simple-query :query "BEGIN"})
        (pgwire/handle-msg conn {:msg-name :msg-parse :stmt-name stmt-name
                                 :query "SELECT _id FROM bar ORDER BY _id" :param-oids []})
        (pgwire/handle-msg conn {:msg-name :msg-bind
                                 :portal-name portal-name :stmt-name stmt-name
                                 :arg-format [] :args [] :result-format nil})
        (pgwire/handle-msg conn {:msg-name :msg-execute :portal-name portal-name :limit 2})
        (pgwire/handle-msg conn {:msg-name :msg-sync})

        (t/is (= [[:msg-command-complete {:command "BEGIN"}]
                  [:msg-ready {:status :transaction}]
                  [:msg-parse-complete]
                  [:msg-bind-complete]
                  [:msg-data-row {:vals ["1"]}]
                  [:msg-data-row {:vals ["2"]}]
                  [:msg-portal-suspended]
                  [:msg-ready {:status :transaction}]]
                 @!in-msgs)))

      (t/testing "Second Execute: cursor exhausted, returns command-complete (not portal-suspended)"
        (reset! !in-msgs [])
        (pgwire/handle-msg conn {:msg-name :msg-execute :portal-name portal-name :limit 2})
        (pgwire/handle-msg conn {:msg-name :msg-sync})
        (pgwire/handle-msg conn {:msg-name :msg-terminate})

        (t/is (= [[:msg-command-complete {:command "SELECT 2"}]
                  [:msg-ready {:status :transaction}]]
                 @!in-msgs))))))

(deftest test-statement-and-portal-lifecycle
  (let [frontend (->recording-frontend)
        stmt-name "my-stmt"]
    (with-open [conn (->conn frontend {"user" "xtdb" "database" "xtdb"})]

      (t/testing "parsed statement persists across multiple bind/execute/sync cycles"
        (pgwire/handle-msg conn {:msg-name :msg-parse :stmt-name stmt-name
                                 :query "SELECT 1 AS x" :param-oids []})

        (dotimes [_ 3]
          (pgwire/handle-msg conn {:msg-name :msg-bind
                                   :portal-name "p1" :stmt-name stmt-name
                                   :arg-format [] :args [] :result-format nil})
          (pgwire/handle-msg conn {:msg-name :msg-execute :portal-name "p1" :limit 0})
          (pgwire/handle-msg conn {:msg-name :msg-sync}))

        (let [{:keys [prepared-statements portals]} @(:conn-state conn)]
          (t/is (contains? prepared-statements stmt-name)
                "prepared statement should persist until explicitly closed")
          (t/is (empty? portals)
                "portals should be cleaned up after sync")))

      (t/testing "explicit close removes the prepared statement"
        (pgwire/handle-msg conn {:msg-name :msg-close :close-type :prepared-stmt :close-name stmt-name})
        (pgwire/handle-msg conn {:msg-name :msg-sync})

        (t/is (not (contains? (:prepared-statements @(:conn-state conn)) stmt-name))
              "prepared statement should be removed after explicit close")))))

(deftest test-single-arg-format-applies-to-all-params-5174
  ;; Per PostgreSQL wire protocol, when format code count = 1, that format applies to ALL parameters.
  ;; https://www.postgresql.org/docs/current/protocol-message-formats.html
  (let [{:keys [!in-msgs] :as frontend} (->recording-frontend)
        uuid-oid (.getOid PgType/PG_UUID)
        uuid1 (random-uuid)
        uuid2 (random-uuid)
        portal-name "test-portal"
        stmt-name "test-stmt"]
    (with-open [conn (->conn frontend {"user" "xtdb" "database" "xtdb"})]
      (reset! !in-msgs [])

      ;; Parse with two UUID parameters
      (pgwire/handle-msg conn {:msg-name :msg-parse
                               :stmt-name stmt-name
                               :query "INSERT INTO test (_id, other_uuid) VALUES ($1, $2)"
                               :param-oids [uuid-oid uuid-oid]})

      ;; Bind with ONE format code (binary) - should apply to BOTH parameters
      (pgwire/handle-msg conn {:msg-name :msg-bind
                               :portal-name portal-name
                               :stmt-name stmt-name
                               :arg-format [:binary]  ; single format applies to all
                               :args [(util/uuid->bytes uuid1)
                                      (util/uuid->bytes uuid2)]
                               :result-format nil})

      (pgwire/handle-msg conn {:msg-name :msg-execute :portal-name portal-name :limit 0})
      (pgwire/handle-msg conn {:msg-name :msg-sync})

      (t/is (= [[:msg-parse-complete]
                [:msg-bind-complete]
                [:msg-command-complete {:command "INSERT 0 0"}]
                [:msg-ready {:status :idle}]]
               @!in-msgs)
            "Both binary-encoded UUIDs should be parsed correctly when single format code is provided"))))

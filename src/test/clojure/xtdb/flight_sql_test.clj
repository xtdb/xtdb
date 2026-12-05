(ns xtdb.flight-sql-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.test-util :as tu])
  (:import (org.apache.arrow.adbc.core AdbcConnection)
           org.apache.arrow.adbc.driver.flightsql.FlightSqlDriver
           (org.apache.arrow.flight CallOption FlightCallHeaders FlightClient FlightEndpoint FlightInfo HeaderCallOption Location)
           (org.apache.arrow.flight.client ClientCookieMiddleware$Factory)
           (org.apache.arrow.flight.sql FlightSqlClient)
           (org.apache.arrow.vector ExtensionTypeVector VarCharVector VectorLoader VectorSchemaRoot)
           org.apache.arrow.vector.types.pojo.Schema
           xtdb.api.Xtdb
           xtdb.XtdbInternal
           xtdb.arrow.Relation
           xtdb.arrow.extensions.UriType))

(def ^:private ^:dynamic ^FlightSqlClient *client* nil)
(def ^:private ^:dynamic ^AdbcConnection *adbc-conn* nil)

(t/use-fixtures :each
  tu/with-allocator
  tu/with-node

  (fn [f]
    (let [port (.getFlightSqlPort ^Xtdb tu/*node*)]
      (with-open [flight-client (-> (FlightClient/builder tu/*allocator* (Location/forGrpcInsecure "127.0.0.1" port))
                                    (.intercept (ClientCookieMiddleware$Factory.))
                                    (.build))
                  client (FlightSqlClient. flight-client)
                  adbc-db (-> (FlightSqlDriver. tu/*allocator*)
                              (.open {"uri" (str "grpc+tcp://127.0.0.1:" port)
                                      "adbc.flight.sql.rpc.with_cookie_middleware" true}))
                  adbc-conn (.connect adbc-db)]

        (binding [*client* client, *adbc-conn* adbc-conn]
          (f))))))

(def ^:private ^"[Lorg.apache.arrow.flight.CallOption;"
  empty-call-opts
  (make-array CallOption 0))

(defn- db-call-opts ^"[Lorg.apache.arrow.flight.CallOption;" [db-name]
  (into-array CallOption
              [(HeaderCallOption.
                (doto (FlightCallHeaders.)
                  (.insert "x-xtdb-database" db-name)))]))

(defn- flight-info->rows [^FlightInfo flight-info]
  (let [ticket (.getTicket ^FlightEndpoint (first (.getEndpoints flight-info)))]
    (with-open [stream (.getStream *client* ticket empty-call-opts)]
      (let [root (.getRoot stream)
            !res (atom [])]
        (with-open [rel (Relation/fromRoot tu/*allocator* root)]
          (while (.next stream)
            ;; if this were a real client chances are they wouldn't just
            ;; eagerly turn the roots into Clojure maps...
            (.loadFromArrow rel root)
            (swap! !res into (.getAsMaps rel))))

        @!res))))

(t/deftest test-client
  (t/is (= -1 (.executeUpdate *client* "INSERT INTO users (_id, name) VALUES ('jms', 'James'), ('hak', 'Håkan')" empty-call-opts)))

  (t/is (= #{{:xt/id "jms", :name "James"}
             {:xt/id "hak", :name "Håkan"}}
           (set (-> (.execute *client* "SELECT _id, name FROM users" empty-call-opts)
                    (flight-info->rows))))))

(t/deftest test-transaction
  (.executeUpdate *client* "CREATE TABLE users (_id, name)" empty-call-opts)
  (let [fsql-tx (.beginTransaction *client* empty-call-opts)]
    (t/is (= -1 (.executeUpdate *client* "INSERT INTO users (_id, name) VALUES ('jms', 'James'), ('hak', 'Håkan')" fsql-tx empty-call-opts)))
    (t/is (= []
             (-> (.execute *client* "SELECT users._id, users.name FROM users" empty-call-opts)
                 (flight-info->rows))))
    (.commit *client* fsql-tx empty-call-opts)

    (t/is (= #{{:xt/id "jms", :name "James"}
               {:xt/id "hak", :name "Håkan"}}
             (set (-> (.execute *client* "SELECT users._id, users.name FROM users" empty-call-opts)
                      (flight-info->rows)))))))

(defn populate-root ^org.apache.arrow.vector.VectorSchemaRoot [^VectorSchemaRoot root rows]
  (with-open [rel (Relation. tu/*allocator* (.getSchema root))]
    (doseq [row rows]
      (.writeRow rel row))

    (with-open [rb (.openArrowRecordBatch rel)]
      (let [ldr (VectorLoader. root)]
        (.load ldr rb)))))

(t/deftest test-prepared-stmts
  (with-open [ps (.prepare *client* "INSERT INTO users (_id, name) VALUES (?, ?)" empty-call-opts)
              param-root (VectorSchemaRoot/create (Schema. [#xt/field {"$1" :utf8} #xt/field {"$2" :utf8}]) tu/*allocator*)]
    (.setParameters ps param-root)

    (populate-root param-root [{:$1 "jms", :$2 "James"}
                               {:$1 "mat", :$2 "Matt"}])
    (.executeUpdate ps empty-call-opts)

    (populate-root param-root [{:$1 "hak", :$2 "Håkan"}
                               {:$1 "wot", :$2 "Dan"}])
    (.executeUpdate ps empty-call-opts))

  (with-open [ps (.prepare *client* "SELECT users.name FROM users WHERE users._id >= ?" empty-call-opts)
              param-root (VectorSchemaRoot/create (Schema. [#xt/field {"$1" :utf8}]) tu/*allocator*)]
    (.setParameters ps param-root)

    (populate-root param-root [{:$1 "l"}])
    (t/is (= #{{:name "Matt"}
               {:name "Dan"}}
             (set (-> (.execute ps empty-call-opts)
                      (flight-info->rows)))))

    (populate-root param-root [{:$1 "j"}])
    (t/is (= #{{:name "James"}
               {:name "Matt"}
               {:name "Dan"}}
             (set (-> (.execute ps empty-call-opts)
                      (flight-info->rows)))))))

(t/deftest test-prepared-stmts-in-tx
  (letfn [(q []
            (set (-> (.execute *client* "SELECT users.name FROM users" empty-call-opts)
                     (flight-info->rows))))]
    (.executeUpdate *client* "CREATE TABLE users (_id, name)" empty-call-opts)
    (let [fsql-tx (.beginTransaction *client* empty-call-opts)]
      (with-open [ps (.prepare *client* "INSERT INTO users (_id, name) VALUES (?, ?)" fsql-tx empty-call-opts)
                  param-root (VectorSchemaRoot/create (Schema. [#xt/field {"$1" :utf8} #xt/field {"$2" :utf8}]) tu/*allocator*)]
        (.setParameters ps param-root)

        (populate-root param-root [{:$1 "jms", :$2 "James"}
                                   {:$1 "mat", :$2 "Matt"}])
        (.executeUpdate ps empty-call-opts)

        (t/is (= #{} (q)))

        (populate-root param-root [{:$1 "hak", :$2 "Håkan"}
                                   {:$1 "wot", :$2 "Dan"}])
        (.executeUpdate ps empty-call-opts)

        (t/is (= #{} (q))))

      (.commit *client* fsql-tx empty-call-opts)

      (t/is (= #{{:name "James"} {:name "Matt"} {:name "Håkan"} {:name "Dan"}}
               (q))))))

(t/deftest test-prepared-stmt-no-params
  (xt/execute-tx tu/*node* [[:put-docs :users {:xt/id "jms", :name "James"}]])

  (with-open [ps (.prepare *client* "SELECT users.name FROM users" empty-call-opts)]
    (t/is (= [{:name "James"}]
             (-> (.execute ps empty-call-opts)
                 (flight-info->rows))))))

(t/deftest test-prepared-stmt-explicit-close-mid-session
  (xt/execute-tx tu/*node* [[:put-docs :users {:xt/id "jms", :name "James"}]])

  (t/testing "close after execute, before streaming — queryResult populated"
    (let [ps (.prepare *client* "SELECT users.name FROM users" empty-call-opts)]
      (.execute ps empty-call-opts)
      (.close ps)))

  (t/testing "close after streaming — queryResult cleared"
    (let [ps (.prepare *client* "SELECT users.name FROM users" empty-call-opts)]
      (-> (.execute ps empty-call-opts) flight-info->rows)
      (.close ps))))

(t/deftest test-dml-via-query-path-writes-its-row-5082
  (t/is (= [] (-> (.execute *client* "INSERT INTO users (_id, name) VALUES ('jms', 'James')" empty-call-opts)
                  (flight-info->rows))))

  (t/is (= [{:xt/id "jms", :name "James"}]
           (-> (.execute *client* "SELECT _id, name FROM users" empty-call-opts)
               (flight-info->rows)))))

(t/deftest test-anomaly-propagates-through-query-5812
  (let [ex (t/is (thrown? org.apache.arrow.flight.FlightRuntimeException
                          (.execute *client* "SELECT DATE 'not-a-date'" empty-call-opts)))]
    (t/is (= org.apache.arrow.flight.FlightStatusCode/INVALID_ARGUMENT (.code (.status ex))))
    (t/is (re-find #"Cannot parse date" (.getMessage ex)))))

(t/deftest test-anomaly-propagates-through-prepare-5812
  (let [ex (t/is (thrown? org.apache.arrow.flight.FlightRuntimeException
                          (.prepare *client* "SELECT DATE 'not-a-date'" empty-call-opts)))]
    (t/is (= org.apache.arrow.flight.FlightStatusCode/INVALID_ARGUMENT (.code (.status ex))))
    (t/is (re-find #"Cannot parse date" (.getMessage ex)))))

(t/deftest test-dml-anomaly-propagates-through-update-5812
  (.executeUpdate *client* "CREATE TABLE users (_id, name)" empty-call-opts)
  (let [ex (t/is (thrown? org.apache.arrow.flight.FlightRuntimeException
                          (.executeUpdate *client* "INSERT INTO users (_id, name) VALUES ('jms', DATE 'not-a-date')" empty-call-opts)))]
    (t/is (= org.apache.arrow.flight.FlightStatusCode/INVALID_ARGUMENT (.code (.status ex))))
    (t/is (re-find #"Cannot parse date" (.getMessage ex)))))

(t/deftest test-adbc
  (with-open [stmt (.createStatement *adbc-conn*)]
    (.setSqlQuery stmt "
       INSERT INTO foo RECORDS
       {
         -- https://xkcd.com/221/
         _id: UUID 'b82ae7b2-13cf-4828-858d-cd992fec9aa7',

         name: 'foo',
         created_at: TIMESTAMP '2020-01-01T12:34:00Z'
       }")
    (.executeUpdate stmt)

    (.setSqlQuery stmt "SELECT * FROM foo")

    (with-open [rdr (.getReader (.executeQuery stmt))]
      (with-open [root (.getVectorSchemaRoot rdr)]
        (t/is (true? (.loadNextBatch rdr)))

        (with-open [rel (Relation/fromRoot tu/*allocator* root)]
          (t/is (= [{:xt/id #uuid "b82ae7b2-13cf-4828-858d-cd992fec9aa7"
                     :name "foo"
                     :created-at #xt/zoned-date-time "2020-01-01T12:34Z"}]
                   (.getAsMaps rel))))

        (t/is (false? (.loadNextBatch rdr)))))))

(t/deftest test-adbc-multi-db
  (let [db-cat (.getDbCatalog ^XtdbInternal tu/*node*)]
    (.attach db-cat "other-db" nil)

    (with-open [conn (.connect ^Xtdb tu/*node*)]
      (t/testing "setCurrentCatalog / getCurrentCatalog"
        (t/is (= "xtdb" (.getCurrentCatalog conn)))
        (.setCurrentCatalog conn "other-db")
        (t/is (= "other-db" (.getCurrentCatalog conn))))

      (t/testing "data isolation between databases"
        ;; insert into other-db
        (with-open [stmt (.createStatement conn)]
          (.setSqlQuery stmt "INSERT INTO users (_id, name) VALUES ('jms', 'James')")
          (.executeUpdate stmt))

        ;; query other-db — should see the row
        (with-open [stmt (.createStatement conn)]
          (.setSqlQuery stmt "SELECT _id, name FROM users")
          (with-open [rdr (.getReader (.executeQuery stmt))
                      root (.getVectorSchemaRoot rdr)]
            (t/is (true? (.loadNextBatch rdr)))
            (with-open [rel (Relation/fromRoot tu/*allocator* root)]
              (t/is (= [{:xt/id "jms", :name "James"}] (.getAsMaps rel))))))

        ;; switch back to xtdb — should not see the row
        (.setCurrentCatalog conn "xtdb")
        (with-open [stmt (.createStatement conn)]
          (.setSqlQuery stmt "CREATE TABLE users (_id, name)")
          (.executeUpdate stmt))
        (with-open [stmt (.createStatement conn)]
          (.setSqlQuery stmt "SELECT _id, name FROM users")
          (with-open [rdr (.getReader (.executeQuery stmt))
                      root (.getVectorSchemaRoot rdr)]
            (t/is (false? (.loadNextBatch rdr)))))))))

(t/deftest test-flightsql-multi-db
  (let [db-cat (.getDbCatalog ^XtdbInternal tu/*node*)
        other-db-opts (db-call-opts "other-db")]
    (.attach db-cat "other-db" nil)
    (.executeUpdate *client* "CREATE TABLE users (_id, name)" empty-call-opts)

    (t/testing "insert and query on non-default database via header"
      (t/is (= -1 (.executeUpdate *client* "INSERT INTO users (_id, name) VALUES ('jms', 'James')" other-db-opts)))

      ;; query other-db — should see the row
      (t/is (= [{:xt/id "jms", :name "James"}]
               (-> (.execute *client* "SELECT _id, name FROM users" other-db-opts)
                   (flight-info->rows))))

      ;; query default (xtdb) — should not see the row
      (t/is (= []
               (-> (.execute *client* "SELECT _id, name FROM users" empty-call-opts)
                   (flight-info->rows)))))

    (t/testing "transaction on non-default database"
      (let [fsql-tx (.beginTransaction *client* other-db-opts)]
        (.executeUpdate *client* "INSERT INTO users (_id, name) VALUES ('hak', 'Håkan')" fsql-tx other-db-opts)
        (.commit *client* fsql-tx other-db-opts))

      (t/is (= #{{:xt/id "jms", :name "James"}
                  {:xt/id "hak", :name "Håkan"}}
               (set (-> (.execute *client* "SELECT _id, name FROM users" other-db-opts)
                        (flight-info->rows)))))

      ;; still empty on default db
      (t/is (= [] (-> (.execute *client* "SELECT _id, name FROM users" empty-call-opts)
                       (flight-info->rows)))))))

(t/deftest set-time-zone-sets-the-session-zone
  (with-open [stmt (.createStatement *adbc-conn*)]
    (.setSqlQuery stmt "SET TIME ZONE 'America/New_York'")
    (.executeUpdate stmt)

    (.setSqlQuery stmt "SELECT CAST(DATE '2020-08-01' AS TIMESTAMP WITH TIME ZONE) AS tstz")

    (with-open [rdr (.getReader (.executeQuery stmt))]
      (with-open [root (.getVectorSchemaRoot rdr)]
        (t/is (true? (.loadNextBatch rdr)))

        (with-open [rel (Relation/fromRoot tu/*allocator* root)]
          (t/is (= [#xt/instant "2020-08-01T04:00:00Z"]
                   (->> (.getAsMaps rel)
                        (mapv (comp #(.toInstant ^java.time.ZonedDateTime %) :tstz))))
                "the DATE is read at midnight in the session's zone"))))))

(defn- raw-uri-param-root
  ^VectorSchemaRoot [^String s]
  (let [root (VectorSchemaRoot/create (Schema. [#xt/field {"$1" :uri}]) tu/*allocator*)]
    (.allocateNew root)
    (.setSafe ^VarCharVector (.getUnderlyingVector ^ExtensionTypeVector (.getVector root 0)) 0 (.getBytes s "UTF-8"))
    (.setRowCount root 1)
    root))

(t/deftest test-uri-param-is-normalised
  (with-open [ps (.prepare *client* "SELECT ? AS v" empty-call-opts)
              param-root (raw-uri-param-root "HTTP://Example.COM/a/../b%2f")]
    (.setParameters ps param-root)

    (let [info (.execute ps empty-call-opts)]
      (t/is (= UriType/INSTANCE (-> info .getSchemaOptional .get .getFields first .getType)))
      (t/is (= [{:v #xt/uri "http://example.com/b%2F"}]
               (flight-info->rows info)))))

  (with-open [stmt (.createStatement *adbc-conn*)
              param-root (raw-uri-param-root "HTTP://Example.COM/a/../b")]
    (.setSqlQuery stmt "SELECT ? AS v")
    (.prepare stmt)
    (.bind stmt param-root)
    (with-open [rdr (.getReader (.executeQuery stmt))
                rel (Relation/fromRoot tu/*allocator* (.getVectorSchemaRoot rdr))]
      (.loadNextBatch rdr)
      (.loadFromArrow rel (.getVectorSchemaRoot rdr))
      (t/is (= [{:v #xt/uri "http://example.com/b"}] (.getAsMaps rel))
            "via ADBC"))))

(t/deftest test-uri-param-as-id-6601
  (with-open [stmt (.createStatement *adbc-conn*)
              param-root (raw-uri-param-root "HTTPS://Example.org/x/../alice")]
    (.setSqlQuery stmt "INSERT INTO docs (_id, v) VALUES (?, 1)")
    (.prepare stmt)
    (.bind stmt param-root)
    (.executeUpdate stmt))

  (t/is (= [{:xt/id #xt/uri "https://example.org/alice", :v 1}]
           (xt/q tu/*node* "SELECT * FROM docs WHERE _id = URI 'https://example.org/alice'"))))

(t/deftest test-malformed-uri-param-is-incorrect
  (with-open [ps (.prepare *client* "SELECT ? AS v" empty-call-opts)
              param-root (raw-uri-param-root "http://a b")]
    (.setParameters ps param-root)

    (let [ex (t/is (thrown? org.apache.arrow.flight.FlightRuntimeException
                            (flight-info->rows (.execute ps empty-call-opts))))]
      (t/is (= org.apache.arrow.flight.FlightStatusCode/INVALID_ARGUMENT (.code (.status ex))))
      (t/is (re-find #"Cannot parse uri: http://a b" (.getMessage ex))))))

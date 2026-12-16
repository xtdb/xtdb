(ns xtdb.sql.multi-db-test
  (:require [clojure.java.io :as io]
            [clojure.test :as t]
            [next.jdbc :as jdbc]
            [xtdb.api :as xt]
            [xtdb.basis :as basis]
            [xtdb.check-pbuf :as pbuf]
            [xtdb.db-catalog :as db]
            [xtdb.log :as xt-log]
            [xtdb.node :as xtn]
            [xtdb.pgwire :as pgw]
            [xtdb.pgwire-test :as pgw-test]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import [java.nio.file Path]
           (org.postgresql.util PSQLException)
           xtdb.database.DatabaseCatalog
           xtdb.storage.LocalStorage))

(t/deftest test-resolves-other-db
  (with-open [pg (pgw/open-playground)
              xtdb-conn (.build (.createConnectionBuilder pg))
              new-db-conn (.build (-> (.createConnectionBuilder pg)
                                      (.database "new_db")))]
    (jdbc/execute! xtdb-conn ["INSERT INTO foo RECORDS {_id: 'xtdb'}"])
    (t/is (= {:_id "xtdb"} (jdbc/execute-one! xtdb-conn ["SELECT * FROM foo"])))
    (jdbc/execute! new-db-conn ["INSERT INTO foo RECORDS {_id: 'new-db'}"])

    (t/is (= [{:_id "new-db"} {:_id "xtdb"}]
             (jdbc/execute! new-db-conn ["SELECT _id FROM foo UNION ALL SELECT _id FROM xtdb.foo"])))

    (t/is (= [{:_id "new-db"} {:_id "xtdb"}]
             (jdbc/execute! new-db-conn ["SELECT _id FROM new_db.foo UNION ALL SELECT _id FROM xtdb.foo"])))

    (t/is (= [{:_id "new-db"} {:_id "xtdb"}]
             (jdbc/execute! xtdb-conn ["SELECT _id FROM new_db.foo UNION ALL SELECT _id FROM xtdb.foo"])))

    (t/is (= [{:_id "new-db"} {:_id "xtdb"}]
             (jdbc/execute! xtdb-conn ["SELECT _id FROM new_db.foo UNION ALL SELECT _id FROM foo"])))))

(t/deftest cross-db-refs-in-dml-5831
  (with-open [pg (pgw/open-playground)
              xtdb-conn (.build (.createConnectionBuilder pg))
              new-db-conn (.build (-> (.createConnectionBuilder pg)
                                      (.database "new_db")))]
    (jdbc/execute! new-db-conn ["INSERT INTO bar RECORDS {_id: 'remote-bar'}"])

    (t/is (= [{:_id "remote-bar"}]
             (jdbc/execute! xtdb-conn ["SELECT _id FROM new_db.bar"]))
          "a query resolves the two-part name as a database")

    (let [tx-scope-msg #"Table not found: new_db\.bar - a transaction resolves tables only within its own database \('xtdb'\), reading a two-part name as schema\.table"]
      (t/is (thrown-with-msg? PSQLException tx-scope-msg
                              (jdbc/execute! xtdb-conn ["INSERT INTO dst SELECT _id FROM new_db.bar"]))
            "the same name in a DML source doesn't, and says so rather than claiming the table is missing")

      (t/is (thrown-with-msg? PSQLException tx-scope-msg
                              (jdbc/execute! xtdb-conn ["UPDATE new_db.bar SET x = 1"]))))

    (let [{:keys [message]} (pgw-test/reading-ex
                             (jdbc/execute! xtdb-conn ["UPDATE nope SET x = 1"]))]
      (t/is (re-find #"Table not found: nope" message))
      (t/is (not (re-find #"a transaction resolves tables" message))
            "an unqualified miss is an ordinary missing table, with nothing to explain"))

    (t/testing "a two-part DML target is schema.table"
      (jdbc/execute! new-db-conn ["INSERT INTO foo RECORDS {_id: 'remote-foo'}"])
      (jdbc/execute! xtdb-conn ["INSERT INTO new_db.foo RECORDS {_id: 'local-schema-foo'}"])

      (t/is (= [{:_id "remote-foo"}]
               (jdbc/execute! new-db-conn ["SELECT _id FROM foo"]))
            "the other database is untouched")

      (t/is (= [{:_id "local-schema-foo"}]
               (jdbc/execute! xtdb-conn ["SELECT _id FROM xtdb.new_db.foo"]))
            "the write lands in schema new_db of the connection's own database")

      (t/is (thrown-with-msg? PSQLException #"Ambiguous table reference: new_db\.foo"
                              (jdbc/execute! xtdb-conn ["SELECT _id FROM new_db.foo"]))
            "having created it, the two-part read that used to reach the other database is now ambiguous"))))

(t/deftest two-databases-with-same-files
  (let [node-dir (util/->path "target/multi-db/overlapping-caches")]
    (util/delete-dir node-dir)
    (with-open [node (xtn/start-node {:log [:local {:path (.resolve node-dir "xtdb/log")}]
                                      :storage [:local {:path (.resolve node-dir "xtdb/objects")}]})
                xtdb-conn (.build (.createConnectionBuilder node))]

      (jdbc/execute! xtdb-conn ["
         ATTACH DATABASE new_db WITH $$
           log: !Local
             path: 'target/multi-db/overlapping-caches/new_db/log'
           storage: !Local
             path: 'target/multi-db/overlapping-caches/new_db/objects'
         $$"])

      (with-open [new-db-conn (.build (-> (.createConnectionBuilder node)
                                          (.database "new_db")))]
        (jdbc/execute! xtdb-conn ["INSERT INTO foo RECORDS {_id: 'xtdb'}"])
        (jdbc/execute! new-db-conn ["INSERT INTO foo RECORDS {_id: 'new-db'}"])
        (tu/flush-block! node)
        (t/is (= [{:xt/id "new-db"}] (xt/q new-db-conn "SELECT * FROM foo")))
        (t/is (= [{:xt/id "xtdb"}] (xt/q xtdb-conn "SELECT * FROM foo")))))))

(t/deftest deals-with-table-ref-ambiguities
  (with-open [pg (pgw/open-playground)
              xtdb-conn (.build (.createConnectionBuilder pg))
              public-conn (.build (-> (.createConnectionBuilder pg)
                                      (.database "public")))]

    (t/testing "public schema vs public database"
      (jdbc/execute! xtdb-conn ["INSERT INTO foo RECORDS {_id: 'xtdb'}"])
      (t/is (= {:_id "xtdb"} (jdbc/execute-one! xtdb-conn ["SELECT * FROM foo"])))
      (jdbc/execute! public-conn ["INSERT INTO foo RECORDS {_id: 'public'}"])

      (t/is (= [{:_id "public"} {:_id "xtdb"}]
               (jdbc/execute! public-conn ["SELECT _id FROM foo UNION ALL SELECT _id FROM xtdb.foo"])))

      (t/is (= [{:_id "public"} {:_id "xtdb"}]
               (jdbc/execute! public-conn ["SELECT _id FROM public.foo UNION ALL SELECT _id FROM xtdb.foo"])))

      (t/is (thrown-with-msg? PSQLException
                              #"Ambiguous table reference: public\.foo"
                              (jdbc/execute! xtdb-conn ["SELECT _id FROM public.foo UNION ALL SELECT _id FROM xtdb.foo"])))

      (t/is (thrown-with-msg? PSQLException
                              #"Ambiguous table reference: public\.foo"
                              (jdbc/execute! xtdb-conn ["SELECT _id FROM public.foo UNION ALL SELECT _id FROM foo"])))

      (t/is (= [{:_id "public"} {:_id "xtdb"}]
               (jdbc/execute! xtdb-conn ["SELECT _id FROM public.public.foo UNION ALL SELECT _id FROM xtdb.public.foo"]))
            "fully qualified"))

    (t/testing "xtdb schema in public database"
      (jdbc/execute! public-conn ["INSERT INTO xtdb.bar RECORDS {_id: 'public-bar'}"])
      (jdbc/execute! public-conn ["INSERT INTO xtdb.baz RECORDS {_id: 'public-baz'}"])
      (jdbc/execute! xtdb-conn ["INSERT INTO bar RECORDS {_id: 'xtdb-bar'}"])

      (t/is (= [{:_id "public-baz"}]
               (jdbc/execute! public-conn ["SELECT _id FROM xtdb.baz"]))
            "there's no baz in the xtdb database")

      (t/is (= [{:_id "xtdb-bar"}]
               (jdbc/execute! xtdb-conn ["SELECT _id FROM xtdb.bar"])))

      (t/is (thrown-with-msg? PSQLException
                              #"Ambiguous table reference: xtdb\.bar"
                              (jdbc/execute! public-conn ["SELECT _id FROM xtdb.bar"])))

      (t/testing "fully qualified"
        (t/is (= [{:_id "xtdb-bar"}]
                 (jdbc/execute! public-conn ["SELECT _id FROM xtdb.public.bar"])))

        (t/is (= [{:_id "public-bar"}]
                 (jdbc/execute! public-conn ["SELECT _id FROM public.xtdb.bar"])))

        (t/is (= [{:_id "xtdb-bar"}]
                 (jdbc/execute! xtdb-conn ["SELECT _id FROM xtdb.public.bar"])))

        (t/is (= [{:_id "public-bar"}]
                 (jdbc/execute! xtdb-conn ["SELECT _id FROM public.xtdb.bar"])))))))

(t/deftest attach-database
  (let [node-dir (util/->path "target/multi-db/attach-db")]
    (util/delete-dir node-dir)
    (util/delete-dir (util/->path "target/multi-db/attach-new-db"))

    (with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0})]
      (jdbc/execute! node ["
ATTACH DATABASE new_db WITH $$
  log: !Local
    path: 'target/multi-db/attach-new-db/log'
  storage: !Local
    path: 'target/multi-db/attach-new-db/storage'
  $$"])

      (t/is (= [{:_id 0, :committed true}]
               (jdbc/execute! node ["SELECT _id, committed FROM xt.txs"])))

      (with-open [conn (-> (.createConnectionBuilder node)
                           (.database "new_db")
                           (.build))]
        (jdbc/execute! conn ["INSERT INTO foo RECORDS {_id: 'new-db'}"])
        (t/is (= {:_id "new-db"} (jdbc/execute-one! conn ["SELECT * FROM foo"])))))

    (t/testing "restart node"
      (let [^Path root-path (util/with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0})]
                              (xt-log/sync-node node #xt/duration "PT5S")
                              (with-open [conn (-> (.createConnectionBuilder node)
                                                   (.database "new_db")
                                                   (.build))]
                                (t/is (= {:_id "new-db"} (jdbc/execute-one! conn ["SELECT * FROM foo"]))))

                              (tu/flush-block! node)

                              (-> ^LocalStorage (.getBufferPool (db/primary-db node))
                                  (.getRootPath)))]

        (pbuf/check-pbuf (.toPath (io/as-file (io/resource "xtdb/multi-db/attach-db")))
                         (.resolve root-path "blocks")
                         {:update-fn #(dissoc % :latest-completed-tx)})))

    (t/testing "restart node with flushed block"
      (util/with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0})]
        (with-open [conn (-> (.createConnectionBuilder node)
                             (.database "new_db")
                             (.build))]
          (t/is (= {:_id "new-db"} (jdbc/execute-one! conn ["SELECT * FROM foo"]))))))))

(t/deftest disallow-attach-db-in-tx
  (with-open [node (xtn/start-node)
              conn (jdbc/get-connection node)]
    (jdbc/execute! conn ["BEGIN"])

    (try
      (t/is (= {:sql-state "08P01",
                :message "Cannot attach a database in a transaction.",
                :detail #xt/error [:incorrect :xtdb.pgwire/attach-db-in-tx
                                   "Cannot attach a database in a transaction."
                                   {:db-name "new_db"}]}
               (pgw-test/reading-ex
                (jdbc/execute! conn ["ATTACH DATABASE new_db"]))))
      (finally
        (jdbc/execute! conn ["ROLLBACK"])))))

(t/deftest disallow-duplicate-db-names
  (with-open [node (xtn/start-node)]
    (t/is (= {:sql-state "XX000",
              :message "Database already exists",
              :detail #xt/error [:conflict :xtdb/db-exists "Database already exists"
                                 {:db-name "xtdb"}]}
             (pgw-test/reading-ex
              (jdbc/execute! node ["ATTACH DATABASE xtdb"]))))

    (jdbc/execute! node ["ATTACH DATABASE new_db"])

    (t/is (= {:sql-state "XX000",
              :message "Database already exists",
              :detail #xt/error [:conflict :xtdb/db-exists "Database already exists"
                                 {:db-name "new_db"}]}
             (pgw-test/reading-ex
              (jdbc/execute! node ["ATTACH DATABASE new_db"]))))))

(t/deftest dodgy-yaml
  (with-open [node (xtn/start-node)]
    (t/is (= {:sql-state "08P01"
              :message "Invalid database config in `ATTACH DATABASE`: Unknown property 'somethingElse'. Known properties are: critical, externalSource, log, mode, partitions, storage" ,
              :detail #xt/error [:incorrect :xtdb/invalid-database-config
                                 "Invalid database config in `ATTACH DATABASE`: Unknown property 'somethingElse'. Known properties are: critical, externalSource, log, mode, partitions, storage"
                                 {:sql "ATTACH DATABASE new_db WITH $$ somethingElse: $$"}]},

             (pgw-test/reading-ex
              (jdbc/execute! node ["ATTACH DATABASE new_db WITH $$ somethingElse: $$ "]))))))

(t/deftest connected-to-secondary-db
  (with-open [node (pgw/open-playground)
              conn (-> (.createConnectionBuilder node)
                       (.database "new_db")
                       (.build))]

    (t/is (= {:sql-state "08P01",
              :message "Can only attach databases when connected to the primary 'xtdb' database.",
              :detail #xt/error [:incorrect :xtdb.pgwire/attach-db-on-secondary
                                 "Can only attach databases when connected to the primary 'xtdb' database."
                                 {:db "new_db"}]}
             (pgw-test/reading-ex
              (jdbc/execute! conn ["ATTACH DATABASE nope"]))))))

(t/deftest detach-database
  (with-open [node (xtn/start-node)
              xtdb-conn (.build (.createConnectionBuilder node))]

    (jdbc/execute! xtdb-conn ["ATTACH DATABASE test_db"])

    (with-open [test-conn (.build (-> (.createConnectionBuilder node)
                                      (.database "test_db")))]
      (jdbc/execute! test-conn ["INSERT INTO foo RECORDS {_id: 'test'}"])
      (t/is (= {:_id "test"} (jdbc/execute-one! test-conn ["SELECT * FROM foo"]))))

    (jdbc/execute! xtdb-conn ["DETACH DATABASE test_db"])

    (t/is (= {:sql-state "3D000", :message "database 'test_db' does not exist"}
             (pgw-test/reading-ex
              (with-open [test-conn (.build (-> (.createConnectionBuilder node)
                                                (.database "test_db")))]
                (jdbc/execute! test-conn ["SELECT 1"])))))))

(t/deftest disallow-detach-db-in-tx
  (with-open [node (xtn/start-node)
              conn (jdbc/get-connection node)]
    (jdbc/execute! conn ["ATTACH DATABASE test_db"])
    (jdbc/execute! conn ["BEGIN"])

    (try
      (t/is (= {:sql-state "08P01",
                :message "Cannot detach a database in a transaction.",
                :detail #xt/error [:incorrect :xtdb.pgwire/detach-db-in-tx
                                   "Cannot detach a database in a transaction."
                                   {:db-name "test_db"}]}
               (pgw-test/reading-ex
                (jdbc/execute! conn ["DETACH DATABASE test_db"]))))
      (finally
        (jdbc/execute! conn ["ROLLBACK"])))))

(t/deftest disallow-detach-primary-db
  (with-open [node (xtn/start-node)
              conn (jdbc/get-connection node)]
    (t/is (= {:sql-state "08P01",
              :message "Cannot detach the primary 'xtdb' database",
              :detail #xt/error [:incorrect :xtdb/cannot-detach-primary
                                 "Cannot detach the primary 'xtdb' database"
                                 {:db-name "xtdb"}]}
             (pgw-test/reading-ex
              (jdbc/execute! conn ["DETACH DATABASE xtdb"]))))))

(t/deftest double-detach-does-not-halt-node
  (with-open [node (xtn/start-node)
              conn (.build (.createConnectionBuilder node))]

    (jdbc/execute! conn ["ATTACH DATABASE test_db"])
    (jdbc/execute! conn ["DETACH DATABASE test_db"])

    (t/is (= {:sql-state "XX000",
              :message "Database does not exist",
              :detail #xt/error [:not-found :xtdb/no-such-db
                                 "Database does not exist"
                                 {:db-name "test_db"}]}
             (pgw-test/reading-ex
              (jdbc/execute! conn ["DETACH DATABASE test_db"]))))

    (t/testing "node still functional after double detach"
      (jdbc/execute! conn ["INSERT INTO foo RECORDS {_id: 'test'}"])
      (t/is (= {:_id "test"} (jdbc/execute-one! conn ["SELECT * FROM foo"]))))))

(t/deftest await-token-scoped-to-committed-db-5406
  (with-open [node (xtn/start-node)
              xtdb-conn (.build (.createConnectionBuilder node))]

    (jdbc/execute! xtdb-conn ["ATTACH DATABASE secondary"])

    (with-open [secondary-conn (.build (-> (.createConnectionBuilder node)
                                           (.database "secondary")))]

      (t/testing "committing to xtdb only includes xtdb in the await-token"
        (jdbc/execute! xtdb-conn ["INSERT INTO foo RECORDS {_id: 'xtdb'}"])
        (t/is (= [{:await-token (basis/->tx-basis-str {"xtdb" [1]})}]
                 (pgw-test/q xtdb-conn ["SHOW AWAIT_TOKEN"]))))

      (t/testing "committing to secondary only includes secondary in its await-token"
        (jdbc/execute! secondary-conn ["INSERT INTO bar RECORDS {_id: 'secondary'}"])
        (t/is (= [{:await-token (basis/->tx-basis-str {"secondary" [0]})}]
                 (pgw-test/q secondary-conn ["SHOW AWAIT_TOKEN"]))))

      (t/testing "querying xtdb still works regardless of secondary state"
        (t/is (= [{:xt/id "xtdb"}]
                 (xt/q xtdb-conn "SELECT * FROM foo")))))))

(t/deftest skip-dbs-on-startup
  (let [node-dir (util/->path "target/multi-db/skip-dbs")]
    (util/delete-dir node-dir)
    (util/delete-dir (util/->path "target/multi-db/skip-dbs-secondary"))

    (t/testing "set up: attach a secondary database and flush a block"
      (with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0})]
        (jdbc/execute! node ["
          ATTACH DATABASE secondary WITH $$
            log: !Local
              path: 'target/multi-db/skip-dbs-secondary/log'
            storage: !Local
              path: 'target/multi-db/skip-dbs-secondary/storage'
          $$"])

        (with-open [conn (-> (.createConnectionBuilder node)
                             (.database "secondary")
                             (.build))]
          (jdbc/execute! conn ["INSERT INTO foo RECORDS {_id: 'secondary'}"]))

        (tu/flush-block! node)))

    (t/testing "restart with skip-dbs: secondary is dormant"
      (with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0, :skip-dbs #{"secondary"}})]
        (let [^DatabaseCatalog db-cat (db/<-node node)]

          (t/testing "secondary is not in databaseNames"
            (t/is (= #{"xtdb"} (set (.getDatabaseNames db-cat)))))

          (t/testing "secondary is not queryable"
            (t/is (= {:sql-state "3D000", :message "database 'secondary' does not exist"}
                     (pgw-test/reading-ex
                      (with-open [conn (-> (.createConnectionBuilder node)
                                           (.database "secondary")
                                           (.build))]
                        (jdbc/execute! conn ["SELECT 1"]))))))

          (t/testing "secondary config is preserved in serialisedSecondaryDatabases"
            (t/is (contains? (.getSerialisedSecondaryDatabases db-cat) "secondary"))))))

    (t/testing "restart without skip-dbs: secondary is active again"
      (with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0})]
        (with-open [conn (-> (.createConnectionBuilder node)
                             (.database "secondary")
                             (.build))]
          (t/is (= {:_id "secondary"} (jdbc/execute-one! conn ["SELECT * FROM foo"]))))))))

(t/deftest out-of-sync-non-critical-secondary-fails-node-startup
  (let [node-dir (util/->path "target/multi-db/out-of-sync-secondary")
        secondary-dir (util/->path "target/multi-db/out-of-sync-secondary-db")]
    (util/delete-dir node-dir)
    (util/delete-dir secondary-dir)

    (with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0})]
      (jdbc/execute! node ["
        ATTACH DATABASE secondary WITH $$
          log: !Local
            path: 'target/multi-db/out-of-sync-secondary-db/log'
          storage: !Local
            path: 'target/multi-db/out-of-sync-secondary-db/storage'
        $$"])

      (with-open [conn (-> (.createConnectionBuilder node)
                           (.database "secondary")
                           (.build))]
        (jdbc/execute! conn ["INSERT INTO foo RECORDS {_id: 'secondary'}"]))

      (tu/flush-block! node))

    (util/delete-dir (.resolve secondary-dir "log"))

    (t/is (thrown-with-msg? IllegalStateException
                            #"Database 'secondary' failed to start due to an invalid transaction log state \(the log is empty\)"
                            (tu/->local-node {:node-dir node-dir, :compactor-threads 0})))))

(t/deftest secondary-node-handles-attach-db-in-shared-log
  (let [xt1-dir (util/->path "target/multi-db/attach-base/xt1")
        xt1-secondary-dir (util/->path "target/multi-db/attach-base/xt1-secondary")]
    (util/delete-dir (util/->path "target/multi-db/attach-base"))

    (with-open [xt1 (xtn/start-node {:log [:local {:path (.resolve xt1-dir "log")}]
                                     :storage [:local {:path (.resolve xt1-dir "objects")}]})]

      ;; write some data to xt1's primary database
      (xt/submit-tx xt1 [[:put-docs :foo {:xt/id "from-xt1"}]])

      (with-open [xt2 (xtn/start-node)]

        ;; xt2 attaches xt1's primary database as a read-only secondary
        (jdbc/execute! xt2 ["
ATTACH DATABASE xt1_db WITH $$
  log: !Local
    path: 'target/multi-db/attach-base/xt1/log'
  storage: !Local
    path: 'target/multi-db/attach-base/xt1/objects'
  mode: read-only
$$"])

        (xt-log/sync-node xt2 #xt/duration "PT5S")

        (t/is (= [{:xt/id "from-xt1"}]
                 (xt/q xt2 "SELECT * FROM xt1_db.foo"))
              "xt2 can read xt1's data via attached secondary")

        ;; xt1 attaches a new secondary database — this writes an AttachDatabase
        ;; message into xt1's primary log, which xt2 is also watching
        (jdbc/execute! xt1 [(format "
ATTACH DATABASE new_secondary WITH $$
  log: !Local
    path: '%s/log'
  storage: !Local
    path: '%s/objects'
$$" xt1-secondary-dir xt1-secondary-dir)])

        ;; sync xt2 so it processes the attach-db message from xt1's log
        (xt-log/sync-node xt2 #xt/duration "PT5S")

        (t/testing "xt2 still functional after processing xt1's attach-db message"
          (xt/submit-tx xt1 [[:put-docs :foo {:xt/id "from-xt1", :v 2}]])
          (xt-log/sync-node xt2 #xt/duration "PT5S")

          (t/is (= [{:xt/id "from-xt1", :v 2}]
                   (xt/q xt2 "SELECT * FROM xt1_db.foo"))))))))

(t/deftest detach-dormant-database
  (let [node-dir (util/->path "target/multi-db/detach-dormant")]
    (util/delete-dir node-dir)
    (util/delete-dir (util/->path "target/multi-db/detach-dormant-secondary"))

    (with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0})]
      (jdbc/execute! node ["
        ATTACH DATABASE secondary WITH $$
          log: !Local
            path: 'target/multi-db/detach-dormant-secondary/log'
          storage: !Local
            path: 'target/multi-db/detach-dormant-secondary/storage'
        $$"])
      (tu/flush-block! node))

    (with-open [node (tu/->local-node {:node-dir node-dir, :compactor-threads 0, :skip-dbs #{"secondary"}})]
      (let [^DatabaseCatalog db-cat (db/<-node node)]
        (t/is (contains? (.getSerialisedSecondaryDatabases db-cat) "secondary"))

        (jdbc/execute! node ["DETACH DATABASE secondary"])

        (t/is (not (contains? (.getSerialisedSecondaryDatabases db-cat) "secondary")))))))



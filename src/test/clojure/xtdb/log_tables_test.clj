(ns xtdb.log-tables-test
  (:require [clojure.test :as t :refer [deftest]]
            [xtdb.api :as xt]
            [xtdb.log-tables :as log-tables]
            [xtdb.test-util :as tu])
  (:import (java.time Instant)
           (xtdb.api.log ReplicaMessage ReplicaMessage$BlockBoundary ReplicaMessage$BlockUploaded
                         ReplicaMessage$NoOp ReplicaMessage$OversizedMessage ReplicaMessage$ResolvedTx
                         ReplicaMessage$TriesAdded ReplicaMessage$TriesDeleted)))

(t/use-fixtures :each tu/with-mock-clock tu/with-allocator tu/with-node)

(deftest test-source-log-msgs-basic
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1, :v "hello"}]])
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 2, :v "world"}]])

  (t/testing "can read source log messages with BETWEEN bounds"
    (let [rows (xt/q tu/*node*
                     "SELECT msg_id, log_offset, log_timestamp, msg, tx_ops FROM xt.source_log_msgs WHERE msg_id BETWEEN 0 AND 100")]
      (t/is (pos? (count rows)) "should return at least one row")

      (t/testing "msg column contains readable EDN with :type key"
        (t/is (string? (:msg (first rows))))
        (t/is (re-find #":type" (:msg (first rows)))))

      (t/testing "tx_ops column is present for tx messages"
        (let [rows-with-tx-ops (filter :tx-ops rows)]
          (when (seq rows-with-tx-ops)
            (t/is (string? (:tx-ops (first rows-with-tx-ops)))))))))

  (t/testing "msg_id and log_offset are present and numeric"
    (let [rows (xt/q tu/*node*
                     "SELECT msg_id, log_offset FROM xt.source_log_msgs WHERE msg_id BETWEEN 0 AND 100")]
      (doseq [row rows]
        (t/is (number? (:msg-id row)))
        (t/is (number? (:log-offset row))))))

  (t/testing "empty range returns no rows"
    (let [rows (xt/q tu/*node*
                     "SELECT * FROM xt.source_log_msgs WHERE msg_id BETWEEN 99999 AND 99999")]
      (t/is (empty? rows)))))

(deftest test-source-log-msgs-tx-ops-decoded
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1, :v "hello"}]])

  (let [rows (xt/q tu/*node*
                   "SELECT msg, tx_ops FROM xt.source_log_msgs WHERE msg_id BETWEEN 0 AND 100")
        tx-rows (filter :tx-ops rows)]
    (t/is (seq tx-rows) "should have at least one tx message")

    (t/testing "tx_ops contains decoded operations"
      (t/is (re-find #"put-docs" (:tx-ops (first tx-rows)))))))

(deftest test-replica-log-msgs-term-columns
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1, :v "hello"}]])
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 2, :v "world"}]])

  (let [rows (xt/q tu/*node*
                   "SELECT msg_type, term_id, term_seq FROM xt.replica_log_msgs WHERE msg_id BETWEEN 0 AND 100 ORDER BY msg_id")]
    (t/is (= {:msg-type "no-op", :term-seq 0} (select-keys (first rows) [:msg-type :term-seq]))
          "the term opens with its claim")
    (t/is (= 1 (count (into #{} (map :term-id) rows))) "one term wrote every record")
    (t/is (= (range (count rows)) (map :term-seq rows)) "term_seq is consecutive from 0")))

(defn- leaf-subclasses [^Class c]
  (if (.isSealed c)
    (into #{} (mapcat leaf-subclasses) (.getPermittedSubclasses c))
    #{c}))

(deftest test-replica-msg->edn-renders-every-variant
  (let [token (.getBytes "token")
        samples [(ReplicaMessage$ResolvedTx. 1 (Instant/parse "2020-01-01T00:00:00Z") true nil {} nil token 1 1 nil)
                 (ReplicaMessage$TriesAdded. 6 0 [] 1 1 nil)
                 (ReplicaMessage$BlockBoundary. 0 1 token 1 nil)
                 (ReplicaMessage$BlockUploaded. 6 0 0 1 [] token 1 nil)
                 (ReplicaMessage$NoOp. 1 1 nil)
                 (ReplicaMessage$TriesDeleted. "foo" #{"l00-rc-b00"} 1 nil)
                 (ReplicaMessage$OversizedMessage. 6 0 0 "payload" 1 nil)]
        edns (map #'log-tables/replica-msg->edn samples)]
    (t/is (= (leaf-subclasses ReplicaMessage) (set (map class samples)))
          "one sample per ReplicaMessage variant")
    (t/is (not-any? #(= :unknown (:type %)) edns))
    (t/is (= (repeat 3 "dG9rZW4=") (keep :external-source-token edns)))
    (t/is (= [1 1] (keep :src-msg-id edns)))))

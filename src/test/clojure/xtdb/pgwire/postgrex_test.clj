(ns xtdb.pgwire.postgrex-test
  (:require [clojure.test :as t]
            [xtdb.test-util :as tu])
  (:import (java.sql Connection DriverManager ResultSet)
           (java.util Properties)))

(t/use-fixtures :each tu/with-node)

;; Postgrex 0.20.0's `Postgrex.Types.build_bootstrap_query` against server_version 16, verbatim:
;; it sends this as a simple query when a connection opens, and again filtered to any oids it then meets that it doesn't know.
(defn- bootstrap-query [filter-oids]
  (str "SELECT t.oid, t.typname, t.typsend, t.typreceive, t.typoutput, t.typinput,
       coalesce(d.typelem, t.typelem), coalesce(r.rngsubtype, 0), ARRAY (
  SELECT a.atttypid
  FROM pg_attribute AS a
  WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped
  ORDER BY a.attnum
)

FROM pg_type AS t
LEFT JOIN pg_type AS d ON t.typbasetype = d.oid
LEFT JOIN pg_range AS r ON r.rngtypid = t.oid OR r.rngmultitypid = t.oid OR (t.typbasetype <> 0 AND r.rngtypid = t.typbasetype)
" filter-oids "
"))

(def ^:private initial-filter
  "WHERE (t.typrelid = 0)
AND (t.typelem = 0 OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type s WHERE s.typrelid != 0 AND s.oid = t.typelem))
")

(defn- pgjdbc-conn ^Connection [props]
  (let [port (-> tu/*node* :system :xtdb.pgwire/server :read-write :port)]
    (DriverManager/getConnection (format "jdbc:postgresql://localhost:%d/xtdb" port)
                                 (doto (Properties.)
                                   (.setProperty "user" "xtdb")
                                   (.putAll ^java.util.Map props)))))

(defn- run-bootstrap [props filter-oids]
  (with-open [conn (pgjdbc-conn props)
              stmt (.prepareStatement conn (bootstrap-query filter-oids))
              ^ResultSet rs (.executeQuery stmt)]
    (let [md (.getMetaData rs)]
      {:col-types (mapv #(.getColumnTypeName md (int %)) [1 7 8 9])
       :rows (into {}
                   (loop [rows []]
                     (if (.next rs)
                       (recur (conj rows [(.getString rs 2) [(.getString rs 7) (.getString rs 8)]]))
                       rows)))})))

(t/deftest bootstrap-query-test
  (doseq [[mode props] {"simple query, text" {"preferQueryMode" "simple"}
                        "extended query, binary" {"prepareThreshold" "-1"}}]
    (t/testing mode
      (let [{:keys [col-types rows]} (run-bootstrap props initial-filter)]
        (t/is (= ["oid" "oid" "oid" "_oid"] col-types)
              "coalesce of an oid with an integer is an oid")

        (t/is (= ["23" "0"] (get rows "_int4")) "an array type's element type")
        (t/is (= ["0" "1184"] (get rows "tstz-range")) "a range type's subtype")
        (t/is (= ["0" "0"] (get rows "int4")))))))

(t/deftest reload-query-test
  (doseq [[mode props] {"simple query, text" {"preferQueryMode" "simple"}
                        "extended query, binary" {"prepareThreshold" "-1"}}]
    (t/testing mode
      (t/is (= {"_int4" ["23" "0"], "tstz-range" ["0" "1184"]}
               (:rows (run-bootstrap props "WHERE t.oid IN (1007, 3910)")))))))

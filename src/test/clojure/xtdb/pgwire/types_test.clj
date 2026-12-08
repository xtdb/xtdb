(ns xtdb.pgwire.types-test
  (:require [clojure.test :as t]
            [xtdb.test-util :as tu])
  (:import (java.nio ByteBuffer)
           (java.time LocalDate)
           (xtdb.api.error Incorrect)
           (xtdb.pgwire PgType PgType$Oids PgType$PgOid)
           (xtdb.types Oid)))

(t/use-fixtures :each tu/with-allocator)

(t/deftest test-pg-datetime-binary-roundtrip
  (doseq [{:keys [^PgType pg-type val]} [{:val #xt/date "2018-07-25" :pg-type PgType/PG_DATE}
                                         {:val #xt/date-time "1441-07-25T18:00:11.888842" :pg-type PgType/PG_TIMESTAMP}
                                         {:val #xt/offset-date-time "1441-07-25T18:00:11.211142Z" :pg-type PgType/PG_TIMESTAMPTZ}]]
    (with-open [rdr (tu/open-vec [val])]
      (t/is (= val (.readBinary pg-type (.write (.binaryWriter pg-type rdr) {} (.next (.valueReader rdr)))))))))

(t/deftest test-pg-date-binary-from-date-milli
  (with-open [rdr (tu/open-vec #xt/type [:date :milli] [#xt/date "2018-07-25" #xt/date "1969-12-31"])]
    (let [w (.binaryWriter PgType/PG_DATE rdr)
          vr (.valueReader rdr)]
      (t/is (= [#xt/date "2018-07-25" #xt/date "1969-12-31"]
               (vec (for [_ (range 2)]
                      (.readBinary PgType/PG_DATE (.write w {} (.next vr)))))))))

  (with-open [rdr (tu/open-vec #xt/type [:date :milli] [(LocalDate/of 6000000 1 1)])]
    (t/is (thrown? ArithmeticException
                   (.write (.binaryWriter PgType/PG_DATE rdr) {} (.next (.valueReader rdr))))
          "a date past int4 days raises rather than wrapping")))

(t/deftest test-pg-timestamp-binary-sends-the-micro-text-shows
  (doseq [[vec-type val expected] [[#xt/type [:timestamp-local :nano] #xt/date-time "1901-12-13T20:45:52.888842999" #xt/date-time "1901-12-13T20:45:52.888842"]
                                   [#xt/type [:timestamp-local :second] #xt/date-time "2020-01-01T00:00:01" #xt/date-time "2020-01-01T00:00:01"]
                                   [#xt/type [:timestamp-local :milli] #xt/date-time "2020-01-01T00:00:01.123" #xt/date-time "2020-01-01T00:00:01.123"]]]
    (with-open [rdr (tu/open-vec vec-type [val])]
      (t/is (= expected (.readBinary PgType/PG_TIMESTAMP (.write (.binaryWriter PgType/PG_TIMESTAMP rdr) {} (.next (.valueReader rdr)))))
            (str vec-type)))))

(t/deftest test-pg-oid-sends-unsigned-4-byte-ints
  (letfn [(write [^PgType pg-type text? vec-type v]
            (with-open [rdr (tu/open-vec vec-type [v])]
              (.write (if text? (.textWriter pg-type rdr) (.binaryWriter pg-type rdr)) {} (.next (.valueReader rdr)))))]
    (t/is (= [0 0 0x40 2] (vec (write PgType$PgOid/INSTANCE false #xt/type :oid (Oid. 16386)))))
    (t/is (= [-1 -1 -1 -1] (vec (write PgType$PgOid/INSTANCE false #xt/type :oid (Oid. -1)))))
    (t/is (= "4294967295" (String. ^bytes (write PgType$PgOid/INSTANCE true #xt/type :oid (Oid. -1)))))

    (let [bb (ByteBuffer/wrap (write PgType$Oids/INSTANCE false #xt/type [:list :oid] [(Oid. 16386) (Oid. -1)]))]
      (t/is (= [1 0 26 2 1 4 16386 4 -1]
               (vec (repeatedly 9 #(.getInt bb))))
            "dims, no nulls, elem oid 26, count 2, lower bound 1, then each element's length and bits")
      (t/is (zero? (.remaining bb))))

    (t/is (= "{16386,4294967295}"
             (String. ^bytes (write PgType$Oids/INSTANCE true #xt/type [:list :oid] [(Oid. 16386) (Oid. -1)]))))

    (let [bb (ByteBuffer/wrap (write PgType$Oids/INSTANCE false #xt/type [:list [:? :oid]] [nil (Oid. 16386)]))]
      (t/is (= [1 1 26 2 1 -1 4 16386]
               (vec (repeatedly 8 #(.getInt bb))))
            "has-nulls flag set, and a NULL element's length is -1, with no bytes")
      (t/is (zero? (.remaining bb))))))

(t/deftest test-pg-oids-read-a-param
  (t/is (= [(Oid. 1) (Oid. -1) nil]
           (.readText PgType$Oids/INSTANCE (.getBytes "{1,4294967295,NULL}"))))

  (t/is (= [(Oid. 16386) (Oid. -1)]
           (.readBinary PgType$Oids/INSTANCE
                        (let [bb (ByteBuffer/allocate 36)]
                          (doseq [i [1 0 26 2 1 4 16386 4 -1]] (.putInt bb (int i)))
                          (.array bb))))))

(t/deftest test-pg-oid-reads-an-integer-leg-over-the-oid-input-range
  (with-open [rdr (tu/open-vec #xt/type #{:oid :i64} [(Oid. -1) 0 -1 4294967295 4294967296])]
    (let [pg-type (PgType/fromVectorType (.getType rdr))
          w (.textWriter pg-type rdr)
          vr (.valueReader rdr)
          write #(String. ^bytes (.write w {} (.next vr)))]
      (t/is (= PgType$PgOid/INSTANCE pg-type))
      (t/is (= ["4294967295" "0" "4294967295" "4294967295"] (vec (repeatedly 4 write))))
      (t/is (thrown-with-msg? Incorrect #"OID out of range: 4294967296" (write))))))

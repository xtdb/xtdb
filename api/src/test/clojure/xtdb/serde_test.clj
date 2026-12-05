(ns xtdb.serde-test
  (:require [clojure.test :as t]
            [xtdb.error]
            [xtdb.serde :as serde])
  (:import [java.net URI]))

(t/deftest uri-literal-reads-as-its-normal-form
  (t/is (= "http://ex.com/~b"
           (str (read-string "#xt/uri \"HTTP://Ex.com/a/../%7Eb\"")))))

(t/deftest malformed-uri-literal-is-incorrect
  (t/is (anomalous? [:incorrect :xtdb/malformed-uri]
                    (read-string "#xt/uri \"http://a b\""))))

(t/deftest transit-uri-reads-as-its-normal-form
  (t/is (= "http://ex.com/~b"
           (str (serde/read-transit (serde/write-transit (URI. "HTTP://Ex.com/a/../%7Eb")))))))

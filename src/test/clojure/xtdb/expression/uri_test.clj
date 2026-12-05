(ns xtdb.expression.uri-test
  (:require [clojure.test :as t]
            [xtdb.expression-test :as et]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import [java.net URI]))

(t/use-fixtures :each tu/with-allocator)

(t/deftest test-cast
  (t/is (= #xt/uri "https://xtdb.com"
           (et/project1 '(cast "https://xtdb.com" #xt/type :uri) {})))

  (t/is (= #xt/uri "https://user:pass@xtdb.com"
           (et/project1 '(cast "https://user:pass@xtdb.com" #xt/type :uri) {})))

  (t/is (= #xt/uri "https://xtdb.com"
           (et/project1 '(cast "https://xtdb.com" #xt/type :uri) {})))

  (t/is (= "https://user:pass@xtdb.com"
           (et/project1 '(cast #xt/uri "https://user:pass@xtdb.com" #xt/type :utf8) {}))))

(t/deftest test-extract
  (t/is (= "https" (et/project1 '(uri-scheme #xt/uri "https://xtdb.com") {})))
  (t/is (nil? (et/project1 '(uri-scheme #xt/uri "//xtdb.com") {})))

  (t/is (= "user:pass" (et/project1 '(uri-user-info #xt/uri "https://user:pass@xtdb.com") {})))
  (t/is (nil? (et/project1 '(uri-user-info #xt/uri "//xtdb.com") {})))

  (t/is (= "xtdb.com" (et/project1 '(uri-host #xt/uri "https://user@xtdb.com") {})))
  (t/is (nil? (et/project1 '(uri-host #xt/uri "///tmp/foo") {})))

  (t/is (= 80 (et/project1 '(uri-port #xt/uri "http://xtdb.com:80") {})))
  (t/is (nil? (et/project1 '(uri-port #xt/uri "http://xtdb.com") {})))

  (t/is (= "/tmp/foo" (et/project1 '(uri-path #xt/uri "file:///tmp/foo") {})))
  (t/is (= "/foo" (et/project1 '(uri-path #xt/uri "//tmp/foo") {})))
  (t/is (= "" (et/project1 '(uri-path #xt/uri "http://xtdb.com") {})))

  (t/is (= "foo=bar" (et/project1 '(uri-query #xt/uri "http://xtdb.com?foo=bar") {})))
  (t/is (= "foo=bar&baz=qux" (et/project1 '(uri-query #xt/uri "http://xtdb.com?foo=bar&baz=qux") {})))
  (t/is (nil? (et/project1 '(uri-query #xt/uri "http://xtdb.com") {})))

  (t/is (nil? (et/project1 '(uri-fragment #xt/uri "https://xtdb.com") {})))
  (t/is (= "foo" (et/project1 '(uri-fragment #xt/uri "https://xtdb.com#foo") {}))))

(t/deftest test-cast-normalises
  (t/is (= #xt/uri "http://example.com/b?q=%2F"
           (et/project1 '(cast "HTTP://Example.COM/a/../b?q=%2f" #xt/type :uri) {})))

  (t/is (= #xt/uri "mailto:A@B.com"
           (et/project1 '(cast "MAILTO:A@B.com" #xt/type :uri) {}))))

(t/deftest test-uri-equality-compares-normal-forms
  (t/is (= [true false]
           (et/project '(== x y) [{:x (URI. "HTTP://Example.com/a/%2E%2E/b"), :y (URI. "http://example.com/b")}
                                  {:x (URI. "http://example.com/a"), :y (URI. "http://example.com/b")}])))

  (t/is (= [false true true]
           (et/project '(<> x y) [{:x (URI. "file:/a/./b"), :y (URI. "file:/a/b")}
                                  {:x (URI. "http://h/a"), :y (URI. "http://h/A")}
                                  {:x (URI. "http://h:080/"), :y (URI. "http://h:80/")}]))))

(t/deftest test-uri-is-never-equal-to-a-string
  (t/is (= [false] (et/project '(== x y) [{:x (URI. "http://a"), :y "http://a"}])))
  (t/is (= [false] (et/project '(== y x) [{:x (URI. "http://a"), :y "http://a"}]))))

(t/deftest test-cast-struct-to-text-prints-its-uris
  (t/is (= "{\"u\" #xt/uri \"http://a/b\"}"
           (et/project1 '(cast {:u #xt/uri "http://a/b"} #xt/type :utf8) {}))))

(t/deftest test-uri-ordering-compares-utf8-bytes
  (let [rows [{:x (URI. "http://a"), :y (URI. "http://b")}
              {:x (URI. "http://b"), :y (URI. "http://a")}
              {:x (URI. "HTTP://A"), :y (URI. "http://a")}
              ;; UTF-16 code units order these the other way round
              {:x (URI. "http://h/！"), :y (URI. "http://h/😀")}]]
    (t/is (= [true false false true] (et/project '(< x y) rows)))
    (t/is (= [true false true true] (et/project '(<= x y) rows)))
    (t/is (= [false true false false] (et/project '(> x y) rows)))
    (t/is (= [false true true false] (et/project '(>= x y) rows)))
    (t/is (= [#xt/uri "http://b" #xt/uri "http://b" #xt/uri "http://a" #xt/uri "http://h/😀"]
             (et/project '(greatest x y) rows)))))

(t/deftest test-cast-rejects-malformed-uri
  (t/is (anomalous? [:incorrect :xtdb/malformed-uri]
                    (et/project1 '(cast "http://a b" #xt/type :uri) {}))))

(t/deftest test-literal-normalises
  (t/is (= "http://example.com/b"
           (et/project1 (list 'cast (URI. "HTTP://Example.com/x/../b") #xt/type :utf8) {}))))

(t/deftest test-non-ascii-literal-keeps-its-characters
  (t/is (= "http://example.com/e\u0301"
           (str (et/project1 '#xt/uri "http://example.com/e\u0301" {}))))

  (t/is (= "http://example.com/e\u0301"
           (et/project1 '(cast #xt/uri "http://example.com/e\u0301" #xt/type :utf8) {}))))

(t/deftest test-print-keeps-non-ascii-characters
  (t/is (= "#xt/uri \"http://example.com/café\"" (pr-str (URI. "http://example.com/café"))))

  (doseq [uri [(URI. "http://example.com/café")
               (URI. "http://example.com/a%E2%80%8Fé")
               (URI. "http://example.com/e\u0301")
               (URI. "http://example.com/a\u200Fb")
               (URI. "http://exämple.com/ä")
               (URI. "http://example.com/b?q=%2F#F%3A")
               (URI. "http://[fe80::a]:80/a")
               (URI. "mailto:A@B.COM")
               (URI. "file:/a/b")
               (URI. "a/../b/c")
               (URI. "http" "example.com" "/a b/é" nil)]]
    (t/is (= uri (read-string (binding [*print-dup* true] (pr-str uri))))
          (str uri))))

(t/deftest test-iid-dispatches-per-leg-6601
  (t/is (= (mapv (comp vec util/->iid) [#xt/uri "https://example.org/a" "https://example.org/a"])
           (mapv vec
                 (et/project '(_iid id) [{:id #xt/uri "https://example.org/a"} {:id "https://example.org/a"}])))))

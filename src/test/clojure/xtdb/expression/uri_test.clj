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

(t/deftest test-literal-normalises
  (t/is (= "http://example.com/b"
           (et/project1 '(cast #xt/uri "HTTP://Example.com/x/../b" #xt/type :utf8) {}))))

(t/deftest test-non-ascii-literal-keeps-its-characters
  (t/is (= "http://example.com/café"
           (str (et/project1 '#xt/uri "http://example.com/café" {}))))

  (t/is (= "http://example.com/café"
           (et/project1 '(cast #xt/uri "http://example.com/café" #xt/type :utf8) {}))))

(t/deftest test-print-keeps-non-ascii-characters
  (t/is (= "#xt/uri \"http://example.com/café\"" (pr-str (URI. "http://example.com/café"))))

  (doseq [uri [(URI. "http://example.com/café")
               (URI. "HTTP://EXAMPLE.com/a%c3%a9é")
               (URI. "http://Exämple.com/ä")
               (URI. "HTTP://Example.COM/a/../b?q=%2f#F%3a")
               (URI. "http://[FE80::A]:80/a")
               (URI. "MAILTO:A@B.COM")
               (URI. "file:/a/b")
               (URI. "a/../b/c")
               (URI. "http" "example.com" "/a b/é" nil)]]
    (t/is (= uri (read-string (binding [*print-dup* true] (pr-str uri))))
          (str uri))))

(t/deftest test-iid-dispatches-per-leg-6601
  (t/is (= (mapv (comp vec util/->iid) [#xt/uri "https://example.org/a" "https://example.org/a"])
           (mapv vec
                 (et/project '(_iid id) [{:id #xt/uri "https://example.org/a"} {:id "https://example.org/a"}])))))

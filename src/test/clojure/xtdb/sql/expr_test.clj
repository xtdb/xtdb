(ns xtdb.sql.expr-test
  (:require [clojure.string :as str]
            [clojure.test :as t]
            [next.jdbc :as jdbc]
            [xtdb.api :as xt]
            [xtdb.basis :as basis]
            [xtdb.expression :as expr]
            [xtdb.sql :as sql]
            [xtdb.test-util :as tu]
            [xtdb.time :as time])
  (:import java.time.ZonedDateTime
           [java.util HashMap]))

(t/use-fixtures :each tu/with-mock-clock tu/with-node)

(def foo-scope
  (sql/map->BaseTable (-> '{:table-name foo
                            :table-alias foo
                            :unique-table-alias f
                            :cols #{a b}}
                          (assoc :!reqd-cols (HashMap.)))))

(defn plan-expr-with-foo [expr]
  (sql/plan-expr expr {:scope foo-scope}))

(t/deftest test-trim-expr
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "TRIM(foo.a)" '(trim f/a " ")

    "TRIM(LEADING FROM foo.a)" '(trim-leading f/a " ")
    "TRIM(LEADING '$' FROM foo.a)" '(trim-leading f/a "$")
    "TRIM(LEADING foo.b FROM foo.a)" '(trim-leading f/a f/b)

    "TRIM(TRAILING FROM foo.a)" '(trim-trailing f/a " ")
    "TRIM(TRAILING '$' FROM foo.a)" '(trim-trailing f/a "$")
    "TRIM(TRAILING foo.b FROM foo.a)" '(trim-trailing f/a f/b)

    "TRIM(BOTH FROM foo.a)" '(trim f/a " ")
    "TRIM(BOTH '$' FROM foo.a)" '(trim f/a "$")
    "TRIM(BOTH foo.b FROM foo.a)" '(trim f/a f/b)

    "TRIM(BOTH '😎' FROM foo.a)" '(trim f/a "😎")

    "TRIM('$' FROM foo.a)" '(trim f/a "$")

    "TRIM(foo.a[1])" '(trim (nth f/a 0) " "))

  (t/testing "TRIM on complex expr — array subscript must not be greedily matched as trimCharacter"
    (t/is (= [{:val "public"}]
             (xt/q tu/*node* "SELECT trim(s[1]) AS val FROM (VALUES (string_to_array(' public ', ','))) AS t(s)"))))

  (t/testing "TRIM(expr expr) without FROM keyword is no longer valid"
    (t/is (thrown? Exception
             (xt/q tu/*node* "SELECT TRIM('$' '$hello$')")))))

(t/deftest test-like-expr
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "foo.a LIKE ''" '(like f/a "")
    "foo.a LIKE foo.b" '(like f/a f/b)
    "foo.a LIKE 'foo%'" '(like f/a "foo%")

    "foo.a NOT LIKE ''" '(not (like f/a ""))
    "foo.a NOT LIKE foo.b" '(not (like f/a f/b))
    "foo.a NOT LIKE 'foo%'" '(not (like f/a "foo%"))

    "foo.a ILIKE 'foo%'" '(ilike f/a "foo%")
    "foo.a NOT ILIKE foo.b" '(not (ilike f/a f/b))

    ;; no support for ESCAPE (or default escapes), see #157
    ))

(t/deftest test-like-regex-expr
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "foo.a LIKE_REGEX foo.b" '(like-regex f/a f/b "")
    "foo.a LIKE_REGEX foo.b FLAG 'i'" '(like-regex f/a f/b "i")

    "foo.a NOT LIKE_REGEX foo.b" '(not (like-regex f/a f/b ""))
    "foo.a NOT LIKE_REGEX foo.b FLAG 'i'" '(not (like-regex f/a f/b "i"))))

(t/deftest test-like-regex-query-case-insensitive
  (t/is (= [{:match false}]
           (xt/q tu/*node* "SELECT ('ABC' LIKE_REGEX 'a') as match")))

  (t/is (= [{:match true}]
           (xt/q tu/*node* "SELECT ('ABC' LIKE_REGEX 'a' FLAG 'i') as match"))))

(t/deftest test-ilike-query
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :name "Alice"} {:xt/id 2, :name "bob"} {:xt/id 3, :name "ALINE"}]])

  (t/is (= [{:xt/id 1} {:xt/id 3}]
           (xt/q tu/*node* "SELECT _id FROM docs WHERE name ILIKE 'al%' ORDER BY _id")))

  (t/is (= [{:xt/id 2}]
           (xt/q tu/*node* "SELECT _id FROM docs WHERE name NOT ILIKE 'AL%' ORDER BY _id"))))

(t/deftest test-postgres-regex-expr
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))

    "foo.a ~ foo.b" '(like-regex f/a f/b "")
    "foo.a ~* foo.b" '(like-regex f/a f/b "i")

    "foo.a !~ foo.b" '(not (like-regex f/a f/b ""))
    "foo.a !~* foo.b" '(not (like-regex f/a f/b "i"))))

(t/deftest test-postgres-like-expr
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "foo.a ~~ 'foo%'" '(like f/a "foo%")
    "foo.a !~~ foo.b" '(not (like f/a f/b))
    "foo.a ~~* 'foo%'" '(ilike f/a "foo%")
    "foo.a !~~* foo.b" '(not (ilike f/a f/b))

    "foo.a ~~~foo.b" '(like f/a (bit_not f/b))
    "foo.a !~~~foo.b" '(not (like f/a (bit_not f/b))))

  (t/are [tilde-sql keyword-sql] (= (plan-expr-with-foo keyword-sql) (plan-expr-with-foo tilde-sql))
    "CASE foo.a WHEN ~~ 'x%' THEN 1 END" "CASE foo.a WHEN LIKE 'x%' THEN 1 END"
    "CASE foo.a WHEN !~~ 'x%' THEN 1 END" "CASE foo.a WHEN NOT LIKE 'x%' THEN 1 END"
    "CASE foo.a WHEN ~~* 'x%' THEN 1 END" "CASE foo.a WHEN ILIKE 'x%' THEN 1 END"
    "CASE foo.a WHEN !~~* 'x%' THEN 1 END" "CASE foo.a WHEN NOT ILIKE 'x%' THEN 1 END"))

(t/deftest test-tilde-tokens-dont-fuse
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "~~foo.a" '(bit_not (bit_not f/a))
    "~~~foo.a" '(bit_not (bit_not (bit_not f/a)))

    "foo.a ~ ~foo.b" '(like-regex f/a (bit_not f/b) "")
    "foo.a ~ ~~foo.b" '(like-regex f/a (bit_not (bit_not f/b)) "")
    "foo.a ~*~foo.b" '(like-regex f/a (bit_not f/b) "i")
    "foo.a !~ ~foo.b" '(not (like-regex f/a (bit_not f/b) ""))
    "foo.a !~*~foo.b" '(not (like-regex f/a (bit_not f/b) "i")))

  (t/is (= (plan-expr-with-foo "foo.a != ~foo.b")
           (plan-expr-with-foo "foo.a !=~foo.b"))))

(t/deftest test-postgres-like-query
  (t/is (= [{:like true, :not-ilike false, :not-ilike-other true, :not-not 5}]
           (xt/q tu/*node* "SELECT 'abc' ~~ 'a%' AS \"like\", 'ABC' !~~* 'a%' AS not_ilike, 'xyz' !~~* 'a%' AS not_ilike_other, ~~5 AS not_not"))))

(defn pg-regex-query [val op pattern]
  (let [query (format "SELECT ('%s' %s '%s') as match" val op pattern)
        [{:keys [match]}] (xt/q tu/*node* query)]
    match))

(t/deftest test-postgres-regex-query
  (t/testing "postgres case sensitive match regex"
    (t/are [expected val op pattern] (= expected (pg-regex-query val op pattern))
      true "abcd" "~" "abcd"
      true "abcd" "~" "a.c"
      false "abcd" "~" "x"
      false "abcd" "~" "A"
      false "ABCD" "~" "a"))

  (t/testing "postgres case insensitive match regex"
    (t/are [expected val op pattern] (= expected (pg-regex-query val op pattern))
      true "abcd" "~*" "abcd"
      true "abcd" "~*" "a.c"
      false "abcd" "~*" "x"
      true "abcd" "~*" "A"
      true "ABCD" "~*" "a"))

  (t/testing "postgres case sensitive not match regex"
    (t/are [expected val op pattern] (= expected (pg-regex-query val op pattern))
      false "abcd" "!~" "abcd"
      false "abcd" "!~" "a.c"
      true "abcd" "!~" "x"
      true "abcd" "!~" "A"
      true "ABCD" "!~" "a"))

  (t/testing "postgres case insensitive not match regex"
    (t/are [expected val op pattern] (= expected (pg-regex-query val op pattern))
      false "abcd" "!~*" "abcd"
      false "abcd" "!~*" "a.c"
      true "abcd" "!~*" "x"
      false "abcd" "!~*" "A"
      false "ABCD" "!~*" "a")))

(t/deftest test-upper-expr
  (t/is (= '(upper f/a) (plan-expr-with-foo "UPPER(foo.a)"))))

(t/deftest test-lower-expr
  (t/is (= '(lower f/a) (plan-expr-with-foo "LOWER(foo.a)"))))

(t/deftest test-reverse-expr
  (t/is (= '(reverse f/a) (plan-expr-with-foo "REVERSE(foo.a)"))))

(t/deftest test-reverse-query
  (t/testing "REVERSE reverses characters in a string"
    (t/is (= [{:result "olleh"}]
             (xt/q tu/*node* "SELECT REVERSE('hello') AS result")))
    (t/is (= [{:result ""}]
             (xt/q tu/*node* "SELECT REVERSE('') AS result")))
    (t/is (= [{:result "321cba"}]
             (xt/q tu/*node* "SELECT REVERSE('abc123') AS result")))))

(t/deftest test-substring-expr
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "SUBSTRING(foo.a FROM 1)" '(substring f/a 1)
    "SUBSTRING(foo.a FROM 1 FOR 2)" '(substring f/a 1 2)
    "SUBSTRING(foo.a FROM 1 USING CHARACTERS)" '(substring f/a 1)
    "SUBSTRING(foo.a, 1)" '(substring f/a 1)
    "SUBSTRING(foo.a, 1, 2)" '(substring f/a 1, 2)))

(t/deftest test-concat-expr
  (t/is (= '(concat f/a f/b) (plan-expr-with-foo "foo.a || foo.b")))
  (t/is (= '(concat "a" f/b) (plan-expr-with-foo "'a' || foo.b")))
  (t/is (= '(concat (concat f/a "a") "b") (plan-expr-with-foo "foo.a || 'a' || 'b'")))

  (t/is (= '(concat "a" (+ f/a 1)) (plan-expr-with-foo "'a' || foo.a + 1"))
        "arithmetic binds tighter than concatenation")
  (t/is (= '(concat (* f/a 2) "a") (plan-expr-with-foo "foo.a * 2 || 'a'"))))

(t/deftest test-concat-function-expr
  (t/testing "CONCAT function planning - transforms to use coalesce and str for NULL handling"
    (t/is (= '(coalesce (str f/a) "") (plan-expr-with-foo "CONCAT(foo.a)")))
    (t/is (= '(concat (coalesce (str f/a) "") (coalesce (str f/b) ""))
             (plan-expr-with-foo "CONCAT(foo.a, foo.b)")))
    (t/is (= '(concat (coalesce (str f/a) "") (coalesce (str f/b) "") (coalesce (str "c") ""))
             (plan-expr-with-foo "CONCAT(foo.a, foo.b, 'c')")))))

(t/deftest test-concat-function-query
  (t/testing "CONCAT function ignores NULL values (unlike || operator)"
    (t/is (= [{:result "hello world"}]
             (xt/q tu/*node* "SELECT CONCAT('hello', ' ', 'world') AS result")))
    (t/is (= [{:result "hello world"}]
             (xt/q tu/*node* "SELECT CONCAT('hello', NULL, ' world') AS result")))
    (t/is (= [{:result ""}]
             (xt/q tu/*node* "SELECT CONCAT(NULL, NULL) AS result"))))

  (t/testing "CONCAT converts non-string types to text"
    (t/is (= [{:result "value: 42"}]
             (xt/q tu/*node* "SELECT CONCAT('value: ', 42) AS result")))
    (t/is (= [{:result "flag: true"}]
             (xt/q tu/*node* "SELECT CONCAT('flag: ', true) AS result"))))

  (t/testing "CONCAT with single argument"
    (t/is (= [{:result "hello"}]
             (xt/q tu/*node* "SELECT CONCAT('hello') AS result")))
    (t/is (= [{:result ""}]
             (xt/q tu/*node* "SELECT CONCAT(NULL) AS result")))))

(t/deftest test-character-length-expr
  (t/is (= '(character-length f/a) (plan-expr-with-foo "CHARACTER_LENGTH(foo.a)")))
  (t/is (= '(character-length f/a) (plan-expr-with-foo "CHARACTER_LENGTH(foo.a USING CHARACTERS)")))
  (t/is (= '(octet-length f/a) (plan-expr-with-foo "CHARACTER_LENGTH(foo.a USING OCTETS)"))))

(t/deftest test-char-length-alias
  (t/is (= '(character-length f/a) (plan-expr-with-foo "CHAR_LENGTH(foo.a)")) "CHAR_LENGTH alias works")
  (t/is (= '(character-length f/a) (plan-expr-with-foo "CHAR_LENGTH(foo.a USING CHARACTERS)")) "CHAR_LENGTH alias works")
  (t/is (= '(octet-length f/a) (plan-expr-with-foo "CHAR_LENGTH(foo.a USING OCTETS)")) "CHAR_LENGTH alias works"))

(t/deftest test-octet-length-expr
  (t/is (= '(octet_length f/a) (plan-expr-with-foo "OCTET_LENGTH(foo.a)"))))

(t/deftest test-position-expr
  (t/is (= '(position f/a f/b) (plan-expr-with-foo "POSITION(foo.a IN foo.b)")))
  (t/is (= '(position f/a f/b) (plan-expr-with-foo "POSITION(foo.a IN foo.b USING CHARACTERS)")))
  (t/is (= '(octet-position f/a f/b) (plan-expr-with-foo "POSITION(foo.a IN foo.b USING OCTETS)"))))

(t/deftest test-position-with-substring
  (t/is (= [{:sub "llo:world"}]
           (xt/q tu/*node* "SELECT SUBSTRING('hello:world' FROM 3) as sub")))
  (t/is (= [{:pos 4}]
           (xt/q tu/*node* "SELECT POSITION(':' IN 'llo:world') as pos")))
  (t/is (= [{:pos 4}]
           (xt/q tu/*node* "SELECT POSITION(':' IN SUBSTRING('hello:world' FROM 3)) as pos")))
  (t/is (= [{:pos 2}]
           (xt/q tu/*node* "SELECT POSITION('o' IN SUBSTRING('hello:world' FROM 7)) as pos")))
  (t/is (= [{:pos 0}]
           (xt/q tu/*node* "SELECT POSITION('x' IN SUBSTRING('hello:world' FROM 3)) as pos"))))

(t/deftest test-substring-for-length-on-nested-substring
  (t/is (= [{:sub "cdefg"}]
           (xt/q tu/*node* "SELECT SUBSTRING(SUBSTRING('abcdefghij' FROM 3) FROM 1 FOR 5) as sub")))
  (t/is (= [{:sub "cdefgh"}]
           (xt/q tu/*node* "SELECT SUBSTRING(SUBSTRING('abcdefghij' FROM 3) FROM 1 FOR 6) as sub")))

  (t/is (= [{:sub "cdefghij"}]
           (xt/q tu/*node* "SELECT SUBSTRING(SUBSTRING('abcdefghij' FROM 3) FROM 1 FOR 8) as sub"))
        "FOR length exactly matching the inner result's own length")

  (t/is (= [{:sub "cdefghij"}]
           (xt/q tu/*node* "SELECT SUBSTRING(SUBSTRING('abcdefghij' FROM 3) FROM 1 FOR 20) as sub"))
        "FOR length longer than the inner result clamps to what's there")

  (t/is (= [{:sub "cdef"}]
           (xt/q tu/*node* "SELECT SUBSTRING(SUBSTRING(SUBSTRING('abcdefghij' FROM 2) FROM 2) FROM 1 FOR 4) as sub"))
        "triple-nested SUBSTRING")

  (t/is (= [{:sub "ef"}]
           (xt/q tu/*node* "SELECT SUBSTRING(SUBSTRING('abcdefghij' FROM 3) FROM 3 FOR 2) as sub"))
        "non-zero FROM on the outer call, not just FOR")

  (t/is (= [{:sub "llo wö"}]
           (xt/q tu/*node* "SELECT SUBSTRING(SUBSTRING('héllo wörld' FROM 3) FROM 1 FOR 6) as sub"))
        "multi-byte UTF-8 characters straddling the FOR boundary"))

(t/deftest test-length-expr
  (t/is (= '(length f/a) (plan-expr-with-foo "LENGTH(foo.a)")))
  (t/is (= '(length "abc") (plan-expr-with-foo "LENGTH('abc')")))
  (t/is (= '(length [1 2 3]) (plan-expr-with-foo "LENGTH([1, 2, 3])"))))

(t/deftest test-length-query
  (xt/submit-tx tu/*node* [[:put-docs :docs {:xt/id 1
                                             :string "abcdef"
                                             :list [1 2 3 4 5]
                                             :map {:a 1 :b 2}
                                             :setval #{1 2 3}
                                             :varbinary (byte-array [11 22])}]])

  (t/is (= [{:len 3}] (xt/q tu/*node* "SELECT LENGTH('abc') as len FROM docs")))
  (t/is (= [{:len 6}] (xt/q tu/*node* "SELECT LENGTH(docs.string) as len FROM docs")))
  (t/is (= [{:len 4}] (xt/q tu/*node* "SELECT LENGTH([1,2,3,4]) as len FROM docs")))
  (t/is (= [{:len 5}] (xt/q tu/*node* "SELECT LENGTH(docs.list) as len FROM docs")))
  (t/is (= [{:len 2}] (xt/q tu/*node* "SELECT LENGTH(docs.map) as len FROM docs")))
  (t/is (= [{:len 3}] (xt/q tu/*node* "SELECT LENGTH(docs.setval) as len FROM docs")))
  (t/is (= [{:len 2}] (xt/q tu/*node* "SELECT LENGTH(docs.varbinary) as len FROM docs"))))

(t/deftest test-numerical-fn-exprs
  (t/are [expr expected]
      (= expected (plan-expr-with-foo expr))
    "CARDINALITY(foo.a)" '(cardinality f/a)
    "ABS(foo.a)" '(abs f/a)
    "MOD(foo.a, foo.b)" '(mod f/a f/b)
    "SIN(foo.a)" '(sin f/a)
    "COS(foo.a)" '(cos f/a)
    "TAN(foo.a)" '(tan f/a)
    "LOG(foo.a, 3)" '(log f/a 3)
    "LOG10(foo.a)" '(log10 f/a)
    "LN(foo.a)" '(ln f/a)
    "EXP(foo.a)" '(exp f/a)
    "POWER(foo.a, 3)" '(power f/a 3)
    "SQRT(foo.a)" '(sqrt f/a)
    "FLOOR(foo.a)" '(floor f/a)
    "CEIL(foo.a)" '(ceil f/a)
    "LEAST(foo.a, foo.b)" '(least f/a f/b)
    "GREATEST(foo.a, foo.b)" '(greatest f/a f/b)
    "ROUND(foo.a)" '(round f/a)
    "ROUND(foo.a, 2)" '(round f/a 2)))

(t/deftest test-interval-abs
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql)) 
    "ABS(INTERVAL '1' YEAR)" '(abs (single-field-interval "1" "YEAR" 2 6))))

(t/deftest test-duration-abs
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))
    "ABS(DURATION 'PT1S')" '(abs #xt/duration "PT1S")
    "ABS(DURATION 'PT-1S')" '(abs #xt/duration "PT-1S")))

(t/deftest test-round-type-preservation
  (t/testing "Integer without scale preserves integer type"
    (t/is (= [{:result 42}] (xt/q tu/*node* "SELECT ROUND(42) AS result")))
    (t/is (= [{:result 0}] (xt/q tu/*node* "SELECT ROUND(0) AS result"))))

  (t/testing "Integer with scale returns decimal (PostgreSQL compatible)"
    (t/is (= [{:result 42M}] (xt/q tu/*node* "SELECT ROUND(42, 0) AS result")))
    (t/is (= [{:result 40M}] (xt/q tu/*node* "SELECT ROUND(42, -1) AS result")))
    (t/is (= [{:result 1234568000M}] (xt/q tu/*node* "SELECT ROUND(1234567890::BIGINT, -3) AS result"))))

  (t/testing "Float returns float"
    (t/is (= [{:result 42.0}] (xt/q tu/*node* "SELECT ROUND(42.4) AS result")))
    (t/is (= [{:result 43.0}] (xt/q tu/*node* "SELECT ROUND(42.5) AS result")))
    (t/is (= [{:result 42.44}] (xt/q tu/*node* "SELECT ROUND(42.4382, 2) AS result")))
    (t/is (= [{:result 1230.0}] (xt/q tu/*node* "SELECT ROUND(1234.56, -1) AS result"))))

  (t/testing "Decimal returns decimal"
    (t/is (= [{:result 42M}] (xt/q tu/*node* "SELECT ROUND(42.4::DECIMAL) AS result")))
    (t/is (= [{:result 43M}] (xt/q tu/*node* "SELECT ROUND(42.5::DECIMAL) AS result")))
    (t/is (= [{:result 42.44M}] (xt/q tu/*node* "SELECT ROUND(42.4382::DECIMAL, 2) AS result")))
    (t/is (= [{:result 1230M}] (xt/q tu/*node* "SELECT ROUND(1234.56::DECIMAL, -1) AS result"))))

  (t/testing "Mixed types preserve type identity per row"
    (xt/submit-tx tu/*node* [[:put-docs :mixed {:xt/id 1, :val 42} {:xt/id 2, :val 42.5}]])
    (t/is (= #{{:result 42} {:result 43.0}}
             (set (xt/q tu/*node* "SELECT ROUND(val) AS result FROM mixed"))))))

(t/deftest test-round-precision-fix
  (t/testing "Large numbers with negative scale maintain precision (divide-first approach)"
    (t/is (= [{:result 1e17}] (xt/q tu/*node* "SELECT ROUND(1e17, -5) AS result")))
    (t/is (= [{:result 1e17}] (xt/q tu/*node* "SELECT ROUND(1e17, -10) AS result"))))

  (t/testing "Numbers near 2^53 (max exact double integer)"
    (t/is (= [{:result 9.00719925474099e15}]
             (xt/q tu/*node* "SELECT ROUND(9007199254740992.0, -1) AS result")))))

(t/deftest test-round-edge-cases
  (t/testing "NaN passes through"
    (t/is (Double/isNaN (:result (first (xt/q tu/*node* "SELECT ROUND('NaN'::DOUBLE) AS result")))))
    (t/is (Double/isNaN (:result (first (xt/q tu/*node* "SELECT ROUND('NaN'::DOUBLE, 2) AS result"))))))

  (t/testing "Infinity passes through"
    (t/is (= [{:result Double/POSITIVE_INFINITY}]
             (xt/q tu/*node* "SELECT ROUND('Infinity'::DOUBLE) AS result")))
    (t/is (= [{:result Double/POSITIVE_INFINITY}]
             (xt/q tu/*node* "SELECT ROUND('Infinity'::DOUBLE, 2) AS result")))
    (t/is (= [{:result Double/NEGATIVE_INFINITY}]
             (xt/q tu/*node* "SELECT ROUND('-Infinity'::DOUBLE, -1) AS result"))))

  (t/testing "Overflow detection throws exception"
    (t/is (thrown-with-msg? Exception #"overflow"
                            (xt/q tu/*node* "SELECT ROUND(1e308, 200) AS result"))))

  (t/testing "Signed zero (IEEE 754 edge case)"
    (t/testing "Small negative values preserve negative zero via Math/ceil"
      (let [result (first (xt/q tu/*node* "SELECT ROUND(-0.4) AS result"))]
        (t/is (== 0.0 (:result result)))
        (t/is (== Double/NEGATIVE_INFINITY (/ 1.0 (:result result))))))))

(t/deftest test-round-half-up-mode
  (t/testing "Float uses HALF_UP (rounds away from zero at midpoint)"
    (t/is (= [{:result 1.0}] (xt/q tu/*node* "SELECT ROUND(0.5) AS result")))
    (t/is (= [{:result -3.0}] (xt/q tu/*node* "SELECT ROUND(-2.5) AS result"))))

  (t/testing "Float with scale uses HALF_UP (0.5 rounds up)"
    (t/is (= [{:result 1.5}] (xt/q tu/*node* "SELECT ROUND(1.45, 1) AS result")))
    (t/is (= [{:result -1.6}] (xt/q tu/*node* "SELECT ROUND(-1.55, 1) AS result"))))

  (t/testing "Decimal uses HALF_UP (rounds away from zero at midpoint)"
    (t/is (= [{:result 1M}] (xt/q tu/*node* "SELECT ROUND(0.5::DECIMAL) AS result")))
    (t/is (= [{:result -3M}] (xt/q tu/*node* "SELECT ROUND(-2.5::DECIMAL) AS result"))))

  (t/testing "Decimal with scale uses HALF_UP (0.5 rounds up)"
    (t/is (= [{:result 1.5M}] (xt/q tu/*node* "SELECT ROUND(1.45::DECIMAL, 1) AS result")))
    (t/is (= [{:result -1.6M}] (xt/q tu/*node* "SELECT ROUND(-1.55::DECIMAL, 1) AS result"))))

  (t/testing "Integer with scale uses HALF_UP (returns decimal, 5 rounds up)"
    (t/is (= [{:result 10M}] (xt/q tu/*node* "SELECT ROUND(5, -1) AS result")))
    (t/is (= [{:result -30M}] (xt/q tu/*node* "SELECT ROUND(-25, -1) AS result")))))

(t/deftest test-round-decimal-constraints
  (t/testing "Integer with non-literal scale throws error"
    (xt/submit-tx tu/*node* [[:put-docs :int_nl {:xt/id 1, :val 157, :scale -1}]])
    (t/is (thrown-with-msg? Exception #"non-constant scale"
                            (xt/q tu/*node* "SELECT ROUND(val, scale) AS result FROM int_nl"))))

  (t/testing "Integer with literal scale works"
    (t/is (= [{:result 160M}] (xt/q tu/*node* "SELECT ROUND(157, -1) AS result"))))

  (t/testing "Decimal with non-literal scale throws error"
    (xt/submit-tx tu/*node* [[:put-docs :dec_nl {:xt/id 1, :price 123.456M, :scale 2}]])
    (t/is (thrown-with-msg? Exception #"non-constant scale"
                            (xt/q tu/*node* "SELECT ROUND(price, scale) AS result FROM dec_nl"))))

  (t/testing "Decimal with literal scale works"
    (t/is (= [{:result 123.46M}] (xt/q tu/*node* "SELECT ROUND(123.456::DECIMAL, 2) AS result"))))

  (t/testing "Workaround: cast to DOUBLE for non-literal scales"
    (xt/submit-tx tu/*node* [[:put-docs :dec_workaround {:xt/id 1, :price 123.456M, :scale 2}]])
    (t/is (= [{:result 123.46}]
             (xt/q tu/*node* "SELECT ROUND(price::DOUBLE, scale) AS result FROM dec_workaround")))))

(t/deftest test-boolean-predicate-exprs
  (t/are [expr expected]
      (= expected (plan-expr-with-foo expr))
    "1 > 2" '(> 1 2)
    "1 >= 2" '(>= 1 2)
    "1 < 2" '(< 1 2)
    "1 <= 2" '(<= 1 2)
    "1 = 2" '(== 1 2)
    "1 != 2" '(<> 1 2)
    "1 <> 2" '(<> 1 2)
    "2 BETWEEN 1 AND 3" '(between 2 1 3)
    "2 BETWEEN ASYMMETRIC 1 AND 3" '(between 2 1 3)
    "2 BETWEEN SYMMETRIC 1 AND 3" '(between-symmetric 2 1 3)
    "2 NOT BETWEEN 1 AND 3" '(not (between 2 1 3))))

(t/deftest test-overlay-expr
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))
    "OVERLAY(foo.a PLACING foo.b FROM 1 for 4)" '(overlay f/a f/b 1 4)
    "OVERLAY(foo.a PLACING foo.b FROM 1)" '(overlay f/a f/b 1 (default-overlay-length f/b))))

(t/deftest test-replace
  (t/is (= [{:out "foobaz"}] (xt/q tu/*node* "SELECT REPLACE('foobar', 'bar', 'baz') AS out")))
  (t/is (= [{:out "bazfoobaz"}] (xt/q tu/*node* "SELECT REPLACE('barfoobar', 'bar', 'baz') AS out")))
  (t/is (= [{:out "foo"}] (xt/q tu/*node* "SELECT REPLACE('foo', 'bar', 'baz') AS out")))

  (t/is (= [{:out "foo"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foobar', 'bar', '') AS out")))
  (t/is (= [{:out "foobaz"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foobar', 'bar', 'baz') AS out")))

  (t/is (= [{:out "fooBar"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('fooBar', 'bar', 'baz') AS out")))
  (t/is (= [{:out "foobaz"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('fooBar', 'bar', 'baz', 'i') AS out")))

  (t/is (= [{:out "fxxbxr"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foobar', '(a|e|i|o|u)', 'x') AS out")))
  (t/is (= [{:out "fxxbxr"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foobar', '(a|e|i|o|u)', 'x') AS out")))
  ;; $1 (Java-style) and \1 (Postgres-style) both work as backreferences
  (t/is (= [{:out "f o  o b a r"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foobar', '(a|e|i|o|u)', ' $1 ') AS out")))
  (t/is (= [{:out "f o  o b a r"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foobar', '(a|e|i|o|u)', ' \\1 ') AS out")))
  (t/is (= [{:out "example.com"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('http://example.com/some/path', '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS out")))

  ;; \\1 in replacement = literal backslash + '1', not a backreference
  (t/is (= [{:out "f\\1\\1b\\1r"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foobar', '(a|e|i|o|u)', '\\\\1') AS out")))

  ;; multiple capture groups with postgres-style backrefs
  (t/is (= [{:out "bar-foo"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foo-bar', '(\\w+)-(\\w+)', '\\2-\\1') AS out")))

  ;; \0 whole-match backref
  (t/is (= [{:out "[foo] [bar]"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foo bar', '(\\w+)', '[\\0]') AS out")))

  ;; mixed $1 and \2 in the same replacement
  (t/is (= [{:out "bar-foo"}] (xt/q tu/*node* "SELECT REGEXP_REPLACE('foo-bar', '(\\w+)-(\\w+)', '\\2-$1') AS out"))))

(t/deftest test-postgres-backrefs->java
  (let [convert @#'expr/postgres-backrefs->java]
    (t/testing "no backrefs - passthrough"
      (t/is (= "hello" (convert "hello")))
      (t/is (= "" (convert "")))
      (t/is (= "plain text with spaces" (convert "plain text with spaces"))))

    (t/testing "single backref"
      (t/is (= "$1" (convert "\\1")))
      (t/is (= "$0" (convert "\\0")))
      (t/is (= "$9" (convert "\\9"))))

    (t/testing "multi-digit backref"
      (t/is (= "$12" (convert "\\12")))
      (t/is (= "$99" (convert "\\99")))
      (t/is (= "$123" (convert "\\123"))))

    (t/testing "multiple backrefs"
      (t/is (= "$2-$1" (convert "\\2-\\1")))
      (t/is (= "[$1] [$2] [$3]" (convert "[\\1] [\\2] [\\3]"))))

    (t/testing "adjacent backrefs"
      (t/is (= "$1$2" (convert "\\1\\2")))
      (t/is (= "$1$2$3" (convert "\\1\\2\\3"))))

    (t/testing "escaped backslash (\\\\) preserved as literal backslash"
      ;; \\ in input (two chars: \ \) → \\ in output (preserved)
      (t/is (= "\\\\" (convert "\\\\")))
      (t/is (= "a\\\\b" (convert "a\\\\b"))))

    (t/testing "escaped backslash followed by digit = literal backslash + digit, not backref"
      ;; \\1 in input (three chars: \ \ 1) → \\ consumes the first two, 1 remains literal
      (t/is (= "\\\\1" (convert "\\\\1")))
      ;; \\1\\2 → literal backslash + 1, literal backslash + 2
      (t/is (= "\\\\1\\\\2" (convert "\\\\1\\\\2"))))

    (t/testing "java-style $N passes through unchanged"
      (t/is (= "$1" (convert "$1")))
      (t/is (= "$2 and $3" (convert "$2 and $3"))))

    (t/testing "mixed $N and \\N"
      (t/is (= "$2-$1" (convert "\\2-$1")))
      (t/is (= "$1$2" (convert "$1\\2"))))

    (t/testing "backref with surrounding text"
      (t/is (= "prefix-$1-suffix" (convert "prefix-\\1-suffix")))
      (t/is (= " $1 " (convert " \\1 "))))

    (t/testing "lone backslash passes through unchanged"
      ;; \a, \z etc - not a backref, not an escaped backslash
      ;; the function doesn't touch these (Java's Matcher treats \x as literal x)
      (t/is (= "\\a" (convert "\\a")))
      (t/is (= "\\n" (convert "\\n")))
      ;; trailing lone backslash - also passes through
      ;; (Java's Matcher.replaceAll would throw on this, but that's not our problem)
      (t/is (= "trailing\\" (convert "trailing\\")))
      (t/is (= "\\" (convert "\\"))))))

(t/deftest test-bool-test-expr
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))

    "foo.a IS true" '(true? f/a)
    "foo.a IS NOT true" '(not (true? f/a))

    "foo.a IS false" '(false? f/a)
    "foo.a IS NOT false" '(not (false? f/a))

    "foo.a IS UNKNOWN" '(nil? f/a)
    "foo.a IS NOT UNKNOWN" '(not (nil? f/a))

    "foo.a IS NULL" '(nil? f/a)
    "foo.a IS NOT NULL" '(not (nil? f/a))

    "foo.a IS DISTINCT FROM foo.b" '(distinct-from f/a f/b)
    "foo.a IS NOT DISTINCT FROM foo.b" '(not (distinct-from f/a f/b))))

(t/deftest test-interval-exprs
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))
    "INTERVAL '1' YEAR + INTERVAL '3' MONTH + INTERVAL '4' DAY" '(+ (+ (single-field-interval "1" "YEAR" 2 6)
                                                                       (single-field-interval "3" "MONTH" 2 6))
                                                                    (single-field-interval "4" "DAY" 2 6))
    
    "INTERVAL '1' YEAR * 3" '(* (single-field-interval "1" "YEAR" 2 6) 3)
    "3 * INTERVAL '1' YEAR" '(* 3 (single-field-interval "1" "YEAR" 2 6))

    "INTERVAL '1' YEAR / 3" '(/ (single-field-interval "1" "YEAR" 2 6) 3)
    "INTERVAL '3' YEAR" '(single-field-interval "3" "YEAR" 2 6)
    "INTERVAL '-3' YEAR" '(single-field-interval "-3" "YEAR" 2 6)
    "INTERVAL '+3' YEAR" '(single-field-interval "+3" "YEAR" 2 6)

    "INTERVAL '3' MONTH" '(single-field-interval "3" "MONTH" 2 6)
    "INTERVAL '-3' MONTH" '(single-field-interval "-3" "MONTH" 2 6)
    "INTERVAL '+3' MONTH" '(single-field-interval "+3" "MONTH" 2 6)

    "INTERVAL '3' DAY" '(single-field-interval "3" "DAY" 2 6)
    "INTERVAL '-3' DAY" '(single-field-interval "-3" "DAY" 2 6)
    "INTERVAL '+3' DAY" '(single-field-interval "+3" "DAY" 2 6)

    "INTERVAL '3' HOUR" '(single-field-interval "3" "HOUR" 2 6)
    "INTERVAL '-3' HOUR" '(single-field-interval "-3" "HOUR" 2 6)
    "INTERVAL '+3' HOUR" '(single-field-interval "+3" "HOUR" 2 6)

    "INTERVAL '3' MINUTE" '(single-field-interval "3" "MINUTE" 2 6)
    "INTERVAL '-3' MINUTE" '(single-field-interval "-3" "MINUTE" 2 6)
    "INTERVAL '+3' MINUTE" '(single-field-interval "+3" "MINUTE" 2 6)

    "INTERVAL '3' SECOND" '(single-field-interval "3" "SECOND" 2 6)
    "INTERVAL '-3' SECOND" '(single-field-interval "-3" "SECOND" 2 6)
    "INTERVAL '+3' SECOND" '(single-field-interval "+3" "SECOND" 2 6)
    "INTERVAL '333' SECOND(3)" '(single-field-interval "333" "SECOND" 2 3)

    "INTERVAL '3-4' YEAR TO MONTH" '(multi-field-interval "3-4" "YEAR" 2 "MONTH" 6)
    "INTERVAL '-3-4' YEAR TO MONTH" '(multi-field-interval "-3-4" "YEAR" 2 "MONTH" 6)
    "INTERVAL '+3-4' YEAR TO MONTH" '(multi-field-interval "+3-4" "YEAR" 2 "MONTH" 6)

    "INTERVAL '3 4' DAY TO HOUR" '(multi-field-interval "3 4" "DAY" 2 "HOUR" 6)
    "INTERVAL '3 04' DAY TO HOUR" '(multi-field-interval "3 04" "DAY" 2 "HOUR" 6)
    "INTERVAL '3 04:20' DAY TO MINUTE" '(multi-field-interval "3 04:20" "DAY" 2 "MINUTE" 6)
    "INTERVAL '3 04:20:34' DAY TO SECOND" '(multi-field-interval "3 04:20:34" "DAY" 2 "SECOND" 6)
    "INTERVAL '3 04:20:34' DAY TO SECOND(4)" '(multi-field-interval "3 04:20:34" "DAY" 2 "SECOND" 4)

    "INTERVAL '04:20' HOUR TO MINUTE" '(multi-field-interval "04:20" "HOUR" 2 "MINUTE" 6)
    "INTERVAL '04:20:34' HOUR TO SECOND" '(multi-field-interval "04:20:34" "HOUR" 2 "SECOND" 6)

    "INTERVAL '20:34' MINUTE TO SECOND" '(multi-field-interval "20:34" "MINUTE" 2 "SECOND" 6)

    "INTERVAL -'3' YEAR" '(- (single-field-interval "3" "YEAR" 2 6))
    "INTERVAL -'3-10' YEAR TO MONTH" '(- (multi-field-interval "3-10" "YEAR" 2 "MONTH" 6))
    "INTERVAL -'3 10' DAY TO HOUR" '(- (multi-field-interval "3 10" "DAY" 2 "HOUR" 6))
    
    "CAST(foo.a AS INTERVAL)" '(cast-interval f/a nil)
    "CAST(foo.a AS INTERVAL YEAR)" '(cast-interval f/a {:start-field "YEAR",
                                                        :end-field nil,
                                                        :leading-precision 2,
                                                        :fractional-precision 6})))

(t/deftest test-interval-comparison
  (t/is (= [{:gt true}]
           (xt/q tu/*node* "SELECT (INTERVAL '3 4' DAY TO HOUR > INTERVAL '3 1' DAY TO HOUR) as gt")))

  (t/is (= [{:lt false}]
           (xt/q tu/*node* "SELECT (INTERVAL '3 4' DAY TO HOUR < INTERVAL '3 1' DAY TO HOUR) as lt")))

  (t/is (= [{:gte true}]
           (xt/q tu/*node* "SELECT (INTERVAL '3 4' DAY TO HOUR >= INTERVAL '3 1' DAY TO HOUR) as gte")))

  (t/is (= [{:lte false}]
           (xt/q tu/*node* "SELECT (INTERVAL '3 4' DAY TO HOUR <= INTERVAL '3 1' DAY TO HOUR) as lte")))

  (t/is (= [{:eq false}]
           (xt/q tu/*node* "SELECT (INTERVAL '3 4' DAY TO HOUR = INTERVAL '3 1' DAY TO HOUR) as eq")))

  (t/is (= [{:eq true}]
           (xt/q tu/*node* "SELECT (INTERVAL '3 1' DAY TO HOUR = INTERVAL '3 1' DAY TO HOUR) as eq"))))

(t/deftest empty-array-column-compares-5948
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO docs (_id, xs) VALUES (1, ARRAY[])"]])

  (t/is (= [] (xt/q tu/*node* "SELECT _id FROM docs WHERE xs = ARRAY[1]")))
  (t/is (= [{:xt/id 1}] (xt/q tu/*node* "SELECT _id FROM docs WHERE xs = ARRAY[]")))

  (xt/execute-tx tu/*node* [[:sql "UPDATE docs SET seen = true WHERE xs = ARRAY[1]"]])

  (t/is (= [{:xt/id 1, :xs []}] (xt/q tu/*node* "SELECT * FROM docs"))
        "the predicate evaluates false, so `seen` is never written at all - and an answer means a fault didn't stop the database's ingestion")

  (t/is (anomalous? [:incorrect ::expr/division-by-zero]
                    (xt/q tu/*node* "SELECT xs[_id/0] FROM docs"))
        "the index expression is still evaluated, even though every index is out of range"))

(t/deftest test-array-construction
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))

    "ARRAY []" []

    "ARRAY [1]" [1]
    "ARRAY [NULL]" [nil]
    "ARRAY [ARRAY [1]]" [[1]]

    "ARRAY [foo.a, foo.b + 1]" '[f/a (+ f/b 1)]

    "ARRAY [1, 42]" [1 42]
    "ARRAY [1, NULL]" [1 nil]
    "ARRAY [1, 1.2, '42!']" [1 1.2 "42!"]

    "[]" []

    "[1]" [1]
    "[NULL]" [nil]
    "[[1]]" [[1]]

    "[foo.a, foo.b + 1]" '[f/a (+ f/b 1)]

    "[1, 42]" [1 42]
    "[1, NULL]" [1 nil]
    "[1, 1.2, '42!']" [1 1.2 "42!"]))

(t/deftest test-object-construction
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))

    "OBJECT ()" {}
    "OBJECT (foo: 2)" {:foo 2}
    "OBJECT (foo: 2, bar: true)" {:foo 2 :bar true}
    "OBJECT (foo: 2, bar: ARRAY [true, 1])" {:foo 2 :bar [true 1]}
    "OBJECT (foo: 2, bar: OBJECT(baz: ARRAY [true, 1]))" {:foo 2 :bar {:baz [true 1]}}

    "{}" {}
    "{foo: 2}" {:foo 2}
    "{foo: 2, bar: true}" {:foo 2 :bar true}
    "{foo: 2, bar: [true, 1]}" {:foo 2 :bar [true 1]}
    "{foo: 2, bar: {baz: [true, 1]}}" {:foo 2 :bar {:baz [true 1]}}))

(t/deftest test-object-field-access
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))

    "OBJECT(foo: 2).foo" '(. {:foo 2} :foo)
    "{foo: 2}.foo" '(. {:foo 2} :foo)
    "{foo: 2}.foo.bar" '(. (. {:foo 2} :foo) :bar)

    ;; currently required to wrap field accesses in parens - Postgres does this too, so it's not a cardinal sin,
    ;; but I guess it'd be nice to resolve this in the future
    "(foo.a).b" '(. f/a :b)
    "(foo.a).b.c" '(. (. f/a :b) :c)))

(t/deftest test-array-expressions
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))

    "[1,2]" [1 2]
    "[1,2] || foo.a" '(concat [1 2] f/a)
    "[1,2] || [2,3]" '(concat [1 2] [2 3])))

(t/deftest test-array-trim
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))

    "TRIM_ARRAY(NULL, 2)" '(trim-array nil 2)
    "TRIM_ARRAY(foo.a, 2)" '(trim-array f/a 2)
    "TRIM_ARRAY(ARRAY [42, 43], 1)" '(trim-array [42, 43] 1)
    "TRIM_ARRAY(foo.a, foo.b)" '(trim-array f/a f/b)))

(t/deftest test-cast
  (t/are [sql expected]
      (= expected (plan-expr-with-foo sql))

    "CAST(NULL AS INT)" '(cast nil #xt/type :i32)
    "CAST(foo.a AS BIGINT ARRAY)" '(cast f/a #xt/type [:list :i64])
    "foo.a::BIGINT ARRAY" '(cast f/a #xt/type [:list :i64])
    "foo.a::BIGINT[]" '(cast f/a #xt/type [:list :i64])
    "foo.a::BIGINT[3]" '(cast f/a #xt/type [:list :i64])
    "foo.a::VARCHAR ARRAY[3]" '(cast f/a #xt/type [:list :utf8])
    "foo.a::INT[][]" '(cast f/a #xt/type [:list [:list :i32]])
    "foo.a::int8[]" '(cast f/a #xt/type [:list :i64])
    "foo.a::text[]" '(cast f/a #xt/type [:list :utf8])
    "CAST(NULL AS INTEGER)" '(cast nil #xt/type :i32)
    "CAST(NULL AS BIGINT)" '(cast nil #xt/type :i64)
    "CAST(NULL AS SMALLINT)" '(cast nil #xt/type :i16)
    "CAST(NULL AS FLOAT)" '(cast nil #xt/type :f32)
    "CAST(NULL AS REAL)" '(cast nil #xt/type :f32)
    "CAST(NULL AS DOUBLE PRECISION)" '(cast nil #xt/type :f64)
    "CAST(foo.a AS INT)" '(cast f/a #xt/type :i32)
    "CAST(42.0 AS INT)" '(cast 42.0 #xt/type :i32)))

(t/deftest test-postgres-cast-syntax
  (t/testing "planning"
    (t/are [sql expected]
        (= expected (plan-expr-with-foo sql))

      "NULL::INT" '(cast nil #xt/type :i32)
      "foo.a::INT" '(cast f/a #xt/type :i32)
      "'42.0'::FLOAT" '(cast "42.0" #xt/type :f32)
      "43.1::TEXT" '(cast 43.1 #xt/type :utf8)))

  (t/testing "Postgres type names"
    (t/are [sql expected]
        (= expected (plan-expr-with-foo sql))

      "foo.a::int2" '(cast f/a #xt/type :i16)
      "foo.a::int4" '(cast f/a #xt/type :i32)
      "foo.a::INT8" '(cast f/a #xt/type :i64)
      "foo.a::float4" '(cast f/a #xt/type :f32)
      "CAST(foo.a AS float8)" '(cast f/a #xt/type :f64)
      "foo.a::bool" '(cast f/a #xt/type :bool)
      "foo.a::bpchar" '(cast f/a #xt/type :utf8)
      "foo.a::name" '(cast f/a #xt/type :utf8)))

  (t/is (= [{:name "x", :int8 1}]
           (xt/q tu/*node* "SELECT 'x'::name AS name, '1'::int8 AS int8"))
        "the aliases stay usable as identifiers")
  
  (t/testing "used within a query"
    (t/is (= [{:x 42}]
             (xt/q tu/*node* "SELECT '42'::INT as x")))
    
    (t/is (= [{:x #xt/date "2021-10-21"}]
             (xt/q tu/*node* "SELECT '2021-10-21'::DATE as x")))))

(t/deftest test-cast-string-to-temporal
  (t/is (= [{:timestamp-tz #xt/zoned-date-time "2021-10-21T14:34:00+02:00[Europe/Berlin]"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00Z' AS TIMESTAMP WITH TIME ZONE) as timestamp_tz"
                 {:default-tz #xt/zone "Europe/Berlin"})))

  (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:34:00"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00' AS TIMESTAMP) as timestamp")))

  (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:34:00"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00' AS TIMESTAMP WITHOUT TIME ZONE) as timestamp")))

  (t/testing "CAST timestamp with timezone to TIMESTAMP (Metabase compatibility)"
    (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:34:00"}]
             (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00Z' AS TIMESTAMP) as timestamp"))
          "ignores Z suffix with CAST")
    (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:34:00"}]
             (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00+01:00' AS TIMESTAMP) as timestamp"))
          "ignores timezone offset with CAST")
    (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:34:00"}]
             (xt/q tu/*node* "SELECT '2021-10-21T12:34:00Z'::timestamp as timestamp"))
          "ignores Z suffix with ::")
    (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:34:00"}]
             (xt/q tu/*node* "SELECT '2021-10-21T12:34:00+01:00'::timestamp as timestamp"))
          "ignores timezone offset with ::"))

  (t/is (= [{:date #xt/date "2021-10-21"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21' AS DATE) as date")))

  (t/is (= [{:time #xt/time "12:00:01"}]
           (xt/q tu/*node* "SELECT CAST('12:00:01' AS TIME) as time")))

  (t/is (= [{:duration #xt/duration "PT13M56.123456S"}]
           (xt/q tu/*node* "SELECT CAST('PT13M56.123456789S' AS DURATION) as duration")))

  (t/is (= [{:duration #xt/duration "PT13M56.123456789S"}]
           (xt/q tu/*node* "SELECT CAST('PT13M56.123456789S' AS DURATION(9)) as duration")))

  (t/is (= [{:time #xt/time "12:00:01.1234"}]
           (xt/q tu/*node* "SELECT CAST('12:00:01.123456' AS TIME(4)) as time")))

  (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:34:00.1234567"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00.123456789' AS TIMESTAMP(7)) as timestamp")))

  (t/is (= [{:timestamp-tz #xt/zoned-date-time "2021-10-21T14:34:00.12+02:00[Europe/Berlin]"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00.123Z' AS TIMESTAMP(2) WITH TIME ZONE) as timestamp_tz"
                 {:default-tz #xt/zone "Europe/Berlin"})))

  (t/is (thrown-with-msg?
         RuntimeException
         #"'2021-10-21T12' could not be parsed, unparsed text found at index 10"
         (xt/q tu/*node* "SELECT CAST('2021-10-21T12' AS TIMESTAMP WITH TIME ZONE) as timestamp_tz"))))

(t/deftest test-cast-temporal-to-string
  (t/is (= [{:string "2021-10-21T12:34:01Z"}]
           (xt/q tu/*node* "SELECT CAST(TIMESTAMP '2021-10-21T12:34:01Z' AS VARCHAR) as string")))

  (t/is (= [{:string "2021-10-21T12:34:01"}]
           (xt/q tu/*node* "SELECT CAST(TIMESTAMP '2021-10-21T12:34:01' AS VARCHAR) as string")))

  (t/is (= [{:string "2021-10-21"}]
           (xt/q tu/*node* "SELECT CAST(DATE '2021-10-21' AS VARCHAR) as string")))

  (t/is (= [{:string "12:00:01"}]
           (xt/q tu/*node* "SELECT CAST(TIME '12:00:01' AS VARCHAR) as string")))

  (t/is (= [{:string "PT13M56.123S"}]
           (xt/q tu/*node* "SELECT CAST(DURATION 'PT13M56.123S' AS VARCHAR) as string"))))

(t/deftest test-cast-interval-to-duration
  (t/is (= [{:duration #xt/duration "PT13M56S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '13:56' MINUTE TO SECOND AS DURATION) as duration")))

  (t/is (= [{:duration #xt/duration "PT13M56.123456S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '13:56.123456' MINUTE TO SECOND AS DURATION) as duration")))

  (t/is (= [{:duration #xt/duration "PT13M56.123S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '13:56.123456' MINUTE TO SECOND AS DURATION(3)) as duration")))

  (t/is (= [{:duration #xt/duration "PT25H"}]
           (xt/q tu/*node* "SELECT CAST(CAST('P1DT1H' AS INTERVAL) AS DURATION) as duration")))

  (t/is (anomalous? [:incorrect :xtdb.expression/cannot-cast-mdn-interval-with-months #"month component is non-zero"]
                    (xt/q tu/*node* "SELECT CAST(CAST('P1M' AS INTERVAL) AS DURATION) as duration")))
  ;;
  ;;TODO add interval(9) syntax?
  #_(t/is (= [{:duration #xt/duration "PT13M56.123456789S"}]
             (xt/q tu/*node* "SELECT CAST(INTERVAL '13:56.123456789' MINUTE TO SECOND AS DURATION(9)) as duration"))))

(t/deftest test-cast-duration-to-interval

  (t/testing "without interval qualifier"
    (t/is (= [{:itvl #xt/interval "PT26H13M56.111111S"}]
             (xt/q tu/*node* "SELECT CAST(DURATION 'PT26H13M56.111111S' AS INTERVAL) as itvl")))

    (t/is (= [{:itvl #xt/interval "PT122H"}]
             (xt/q tu/*node* "SELECT CAST((TIMESTAMP '2021-10-26T14:00:00' - TIMESTAMP '2021-10-21T12:00:00') AS INTERVAL) as itvl")))

    (t/is (= [{:itvl #xt/interval "PT8882H"}]
             (xt/q tu/*node* "SELECT CAST((TIMESTAMP '2021-10-26T14:00:00' - TIMESTAMP '2020-10-21T12:00:00') AS INTERVAL) as itvl"))))

  (t/testing "with interval qualifier"
    (t/is (= [{:itvl #xt/interval "P1D"}]
             (xt/q tu/*node* "SELECT CAST(DURATION 'PT26H13M56.111111S' AS INTERVAL DAY) as itvl")))

    (t/is (= [{:itvl #xt/interval "P1DT2H"}]
             (xt/q tu/*node* "SELECT CAST(DURATION 'PT26H13M56.111111S' AS INTERVAL DAY TO HOUR) as itvl")))

    (t/is (= [{:itvl #xt/interval "P1DT2H13M"}]
             (xt/q tu/*node* "SELECT CAST(DURATION 'PT26H13M56.111111S' AS INTERVAL DAY TO MINUTE) as itvl")))

    (t/is (= [{:itvl #xt/interval "P1DT2H13M56.111111S"}]
             (xt/q tu/*node* "SELECT CAST(DURATION 'PT26H13M56.111111S' AS INTERVAL DAY TO SECOND) as itvl")))

    (t/is (= [{:itvl #xt/interval "P1DT2H13M56.111S"}]
             (xt/q tu/*node* "SELECT CAST(DURATION 'PT26H13M56.111111S' AS INTERVAL DAY TO SECOND(3)) as itvl")))))

(t/deftest test-cast-interval-to-interval
  (t/is (= [{:itvl #xt/interval "P22M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1-10' YEAR TO MONTH AS INTERVAL) as itvl")))

  (t/is (= [{:itvl #xt/interval "P12M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1-10' YEAR TO MONTH AS INTERVAL YEAR) as itvl")))

  (t/is (= [{:itvl #xt/interval "P1D"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL DAY) as itvl")))

  (t/is (= [{:itvl #xt/interval "P1DT11H"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL DAY TO HOUR) as itvl")))

  (t/is (= [{:itvl #xt/interval "P1DT11H11M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL DAY TO MINUTE) as itvl")))

  (t/is (= [{:itvl #xt/interval "P1DT11H11M11.111S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL DAY TO SECOND) as itvl")))

  (t/is (= [{:itvl #xt/interval "P1DT11H11M11S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL DAY TO SECOND(0)) as itvl")))

  (t/is (= [{:itvl #xt/interval "PT35H"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL HOUR) as itvl")))

  (t/is (= [{:itvl #xt/interval "P22M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1-10' YEAR TO MONTH AS INTERVAL YEAR TO MONTH) as itvl")))

  (t/is (= [{:itvl #xt/interval "P22M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1-10' YEAR TO MONTH AS INTERVAL MONTH) as itvl")))

  (t/is (= [{:itvl #xt/interval "PT35H11M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL HOUR TO MINUTE) as itvl")))

  (t/is (= [{:itvl #xt/interval "PT35H11M11.111S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL HOUR TO SECOND) as itvl")))

  (t/is (= [{:itvl #xt/interval "PT35H11M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL MINUTE) as itvl")))

  (t/is (= [{:itvl #xt/interval "PT35H11M11.111S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL MINUTE TO SECOND) as itvl")))

  (t/is (= [{:itvl #xt/interval "PT35H11M11.1S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 11:11:11.111' DAY TO SECOND AS INTERVAL SECOND(1)) as itvl")))

  (t/is (anomalous? [:incorrect :xtdb.expression/cannot-normalize-md*-interval-with-months #"non-zero month component"]
                    (xt/q tu/*node* "SELECT CAST(CAST('P1M1D' AS INTERVAL) AS INTERVAL DAY) as itvl"))))

(t/deftest test-cast-int-to-interval
  (t/is (= [{:itvl #xt/interval "P3D"}]
           (xt/q tu/*node* "SELECT CAST(3 AS INTERVAL DAY) as itvl")))

  (t/is (= [{:itvl #xt/interval "P24M"}]
           (xt/q tu/*node* "SELECT CAST(2 AS INTERVAL YEAR) as itvl")))

  (t/is (anomalous? [:unsupported nil #"Cannot cast integer to a multi field interval"]
                    (xt/q tu/*node* "SELECT CAST(2 AS INTERVAL YEAR TO MONTH) as itvl"))))

(t/deftest test-cast-string-to-interval-with-qualifier
  (t/is (= [{:itvl #xt/interval "P3DT11H10M"}]
           (xt/q tu/*node* "SELECT CAST('3 11:10' AS INTERVAL DAY TO MINUTE) as itvl")))

  (t/is (= [{:itvl #xt/interval "P2Y"}]
           (xt/q tu/*node* "SELECT CAST('2' AS INTERVAL YEAR) as itvl")))

  (t/is (= [{:itvl #xt/interval "P22M"}]
           (xt/q tu/*node* "SELECT CAST('1-10' AS INTERVAL YEAR TO MONTH) as itvl")))

  (t/is (anomalous? [:incorrect nil #"Interval end field must have less significance than the start field."]
                    (xt/q tu/*node* "SELECT CAST('11:10' AS INTERVAL MINUTE TO HOUR) as itvl")))

  (t/testing "ISO with seconds precision"
    (t/is (= [{:itvl #xt/interval "PT10M10.123456S"}]
             (xt/q tu/*node* "SELECT INTERVAL '10:10.123456789' MINUTE TO SECOND itvl")))

    (t/is (= [{:itvl #xt/interval "PT10M10.1234S"}]
             (xt/q tu/*node* "SELECT INTERVAL '10:10.1234' MINUTE TO SECOND itvl")))

    (t/is (= [{:itvl #xt/interval "PT10M10.1234S"}]
             (xt/q tu/*node* "SELECT INTERVAL '10:10.1234' MINUTE TO SECOND(5) itvl")))

    (t/is (= [{:itvl #xt/interval "PT10M10.123S"}]
             (xt/q tu/*node* "SELECT INTERVAL '10:10.123456789' MINUTE TO SECOND(3) itvl")))

    (t/is (= [{:itvl #xt/interval "PT10M10.123456S"}]
             (xt/q tu/*node* "SELECT INTERVAL '10:10.123456789' MINUTE TO SECOND(6) itvl")))

    (t/is (= [{:itvl #xt/interval "PT10M10.123456789S"}]
             (xt/q tu/*node* "SELECT INTERVAL '10:10.123456789' MINUTE TO SECOND(9) itvl")))))

(t/deftest test-cast-string-to-interval-without-qualifier
  ;;TODO interval(9) syntax
  (t/is (= [{:itvl #xt/interval "P3DT11H10M"}]
           (xt/q tu/*node* "SELECT CAST('P3DT11H10M' AS INTERVAL) as itvl")))

  (t/is (= [{:itvl #xt/interval "P2Y"}]
           (xt/q tu/*node* "SELECT CAST('P2Y' AS INTERVAL) as itvl")))

  (t/is (= [{:itvl #xt/interval "P22M"}]
           (xt/q tu/*node* "SELECT CAST('P1Y10M' AS INTERVAL) as itvl")))

  (t/is (= [{:itvl #xt/interval "P1M1DT1H1M1.11111S"}]
           (xt/q tu/*node* "SELECT CAST('P1M1DT1H1M1.11111S' AS INTERVAL) as itvl")))

  (t/is (= [{:itvl #xt/interval "P1M1DT1H1M1.111111S"}]
           (xt/q tu/*node* "SELECT CAST('P1M1DT1H1M1.11111111S' AS INTERVAL) as itvl")))

  (t/is (= [{:itvl #xt/interval "PT-1H-1M"}]
           (xt/q tu/*node* "SELECT CAST('PT-1H-1M' AS INTERVAL) as itvl")))

  (t/is (anomalous? [:incorrect :xtdb.expression/invalid-iso-interval-string #"Invalid ISO 8601 string 'P99999999999D' for interval"]
                    (xt/q tu/*node* "SELECT CAST('P99999999999D' AS INTERVAL) as itvl"))))

(t/deftest test-cast-interval-to-string
  (t/is (= [{:string "P2Y"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '2' YEAR AS VARCHAR) as string")))

  (t/is (= [{:string "P1Y10M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1-10' YEAR TO MONTH AS VARCHAR) as string")))

  (t/is (= [{:string "P-1Y-10M"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '-1-10' YEAR TO MONTH AS VARCHAR) as string")))

  (t/is (= [{:string "P1D"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1' DAY AS VARCHAR) as string")))

  (t/is (= [{:string "P1DT10H10M10S"}]
           (xt/q tu/*node* "SELECT CAST(INTERVAL '1 10:10:10' DAY TO SECOND AS VARCHAR) as string"))))


(t/deftest test-cast-nested-interval-to-string-prints-interval
  (t/is (= [{:s "[#xt/interval \"P1D\"]"}]
           (xt/q tu/*node* "SELECT CAST([INTERVAL '1' DAY] AS VARCHAR) AS s")))

  (t/is (= [{:s "{\"a\" #xt/interval \"P2Y\"}"}]
           (xt/q tu/*node* "SELECT CAST({a: INTERVAL '2' YEAR} AS VARCHAR) AS s"))))

(t/deftest test-interval-past-interval-range-raises-overflow-error
  (t/are [sql] (thrown-with-msg? RuntimeException #"data exception - overflow error" (xt/q tu/*node* sql))
    "SELECT INTERVAL '3000000' HOUR AS i"
    "SELECT INTERVAL '2147483647' HOUR AS i"
    "SELECT INTERVAL '2147483647' MINUTE AS i"
    "SELECT INTERVAL '2147483647' YEAR AS i"
    "SELECT INTERVAL '1' HOUR * 2147483647 AS i"
    "SELECT INTERVAL '1' MONTH * 4294967297 AS i"
    "SELECT INTERVAL '1' DAY * 4294967297 AS i"
    "SELECT CAST(INTERVAL '200000' DAY AS INTERVAL HOUR) AS i"
    "SELECT CAST('PT3000000H' AS INTERVAL) AS i")

  (t/is (= [{:i #xt/interval "PT2000000H"}]
           (xt/q tu/*node* "SELECT INTERVAL '2000000' HOUR AS i")))

  (t/is (= [{:i #xt/interval "PT4294.967297S"}]
           (xt/q tu/*node* "SELECT INTERVAL '0.000001' SECOND * 4294967297 AS i"))
        "a factor past Int is fine where the result fits")

  (t/is (thrown-with-msg? RuntimeException #"Cannot parse interval: P200000000Y"
                          (xt/q tu/*node* "SELECT INTERVAL 'P200000000Y' AS i"))))

(t/deftest test-timestamp-literal
  (t/are
      [sql expected]
      (= expected (plan-expr-with-foo sql))
    "TIMESTAMP '3000-03-15 20:40:31'" #xt/date-time "3000-03-15T20:40:31"
    "TIMESTAMP '3000-03-15 20:40:31.11'" #xt/date-time "3000-03-15T20:40:31.11"
    "TIMESTAMP '3000-03-15 20:40:31.2222'" #xt/date-time "3000-03-15T20:40:31.2222"
    "TIMESTAMP '3000-03-15 20:40:31.44444444'" #xt/date-time "3000-03-15T20:40:31.44444444"
    "TIMESTAMP '3000-03-15 20:40:31+03:44'" #xt/zoned-date-time "3000-03-15T20:40:31+03:44"
    "TIMESTAMP '3000-03-15 20:40:31.12345678+13:12'" #xt/zoned-date-time "3000-03-15T20:40:31.123456780+13:12"
    "TIMESTAMP '3000-03-15 20:40:31.12345678-14:00'" #xt/zoned-date-time"3000-03-15T20:40:31.123456780-14:00"
    "TIMESTAMP '3000-03-15 20:40:31.12345678+14:00'" #xt/zoned-date-time"3000-03-15T20:40:31.123456780+14:00"
    "TIMESTAMP '3000-03-15 20:40:31-11:44'" #xt/zoned-date-time "3000-03-15T20:40:31-11:44"
    "TIMESTAMP '3000-03-15T20:40:31-11:44'" #xt/zoned-date-time "3000-03-15T20:40:31-11:44"
    "TIMESTAMP '3000-03-15T20:40:31Z'" #xt/zoned-date-time "3000-03-15T20:40:31Z"

    "TIMESTAMP '3000-04-15T20:40:31+01:00[Europe/London]'" #xt/zoned-date-time "3000-04-15T20:40:31+01:00[Europe/London]"
    ;; corrects the time to the zone if errant offset provided
    "TIMESTAMP '3000-04-15T20:40:31+05:00[Europe/London]'" #xt/zoned-date-time "3000-04-15T16:40:31+01:00[Europe/London]"

    ;; provides the correct offset for the zone
    "TIMESTAMP '3000-04-15T20:40:31[Europe/London]'" #xt/zoned-date-time "3000-04-15T20:40:31+01:00[Europe/London]"))

(t/deftest test-time-literal
  (t/are
      [sql expected]
      (= expected (plan-expr-with-foo sql))
    "TIME '20:40:31'" #xt/time "20:40:31"
    "TIME '20:40:31.467'" #xt/time "20:40:31.467"
    "TIME '20:40:31.932254'" #xt/time "20:40:31.932254"
    "TIME '20:40:31-03:44'" #xt/offset-time "20:40:31-03:44"
    "TIME '20:40:31+03:44'" #xt/offset-time "20:40:31+03:44"
    "TIME '20:40:31.467+14:00'" #xt/offset-time "20:40:31.467+14:00"))

(t/deftest date-literal
  (t/are
      [sql expected]
      (= expected (plan-expr-with-foo sql))
    "DATE '3000-03-15'" #xt/date "3000-03-15"))

(t/deftest interval-literal
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "INTERVAL 'P1Y'" #xt/interval "P1Y"
    "INTERVAL 'P1Y-2M3D'" #xt/interval "P1Y-2M3D"
    "INTERVAL 'PT5H6M12.912S'" #xt/interval "PT5H6M12.912S"
    "INTERVAL 'PT5H-6M-12.912S'" #xt/interval "PT4H53M47.088S"
    "INTERVAL 'P1Y3DT12H52S'" #xt/interval "P1Y3DT12H52S"
    "INTERVAL 'P1Y10M3DT12H52S'" #xt/interval "P1Y10M3DT12H52S"))

(t/deftest interval-literal-query
  (t/is (= [{:itvl #xt/interval "P1Y"}]
           (xt/q tu/*node* "SELECT INTERVAL 'P1Y' as itvl")))

  (t/is (= [{:itvl #xt/interval "P10M3D"}]
           (xt/q tu/*node* "SELECT INTERVAL 'P1Y-2M3D' as itvl")))

  (t/is (= [{:itvl #xt/interval "PT5H6M12.912S"}]
           (xt/q tu/*node* "SELECT INTERVAL 'PT5H6M12.912S' as itvl")))

  (t/is (= [{:itvl #xt/interval "P22M3DT4H53M47.088S"}]
           (xt/q tu/*node* "SELECT INTERVAL 'P1Y10M3DT5H-6M-12.912S' as itvl"))))

(t/deftest duration-literal
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "DURATION 'P1D'" #xt/duration "PT24H"
    "DURATION 'PT1H'" #xt/duration "PT1H"
    "DURATION 'PT1M'" #xt/duration "PT1M"
    "DURATION 'PT1H1M1.111111S'" #xt/duration "PT1H1M1.111111S"
    "DURATION 'P1DT1H'" #xt/duration "PT25H"
    "DURATION 'P1DT10H1M1.111111S'" #xt/duration "PT34H1M1.111111S"
    "DURATION 'PT-1H'" #xt/duration "PT-1H"
    "DURATION 'P-1DT2H'" #xt/duration "PT-22H"
    "DURATION 'P-1DT-10H-1M'" #xt/duration "PT-34H-1M"))


(t/deftest duration-literal-query
  (t/is (= [{:duration #xt/duration "PT24H"}]
           (xt/q tu/*node* "SELECT DURATION 'P1D' as duration")))

  (t/is (= [{:duration #xt/duration "PT1H"}]
           (xt/q tu/*node* "SELECT DURATION 'PT1H' as duration")))

  (t/is (= [{:duration #xt/duration "PT26H"}]
           (xt/q tu/*node* "SELECT DURATION 'P1DT2H' as duration")))

  (t/is (= [{:duration #xt/duration "PT-22H"}]
           (xt/q tu/*node* "SELECT DURATION 'P-1DT2H' as duration"))))

(t/deftest test-date-trunc-plan
  (t/testing "TIMESTAMP behaviour"
    (t/are
        [sql expected]
        (= expected (plan-expr-with-foo sql))
      "DATE_TRUNC(MICROSECOND, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "MICROSECOND" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(MILLISECOND, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "MILLISECOND" #xt/date-time "2021-10-21T12:34:56")
      "date_trunc(second, timestamp '2021-10-21T12:34:56')" '(date_trunc "SECOND" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(MINUTE, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "MINUTE" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(HOUR, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "HOUR" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(DAY, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "DAY" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(WEEK, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "WEEK" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(QUARTER, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "QUARTER" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(MONTH, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "MONTH" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(YEAR, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "YEAR" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(DECADE, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "DECADE" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(CENTURY, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "CENTURY" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC(MILLENNIUM, TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "MILLENNIUM" #xt/date-time "2021-10-21T12:34:56")))

  (t/testing "INTERVAL behaviour"
    (t/are
        [sql expected]
        (= expected (plan-expr-with-foo sql))
      "DATE_TRUNC(DAY, INTERVAL '5' DAY)" '(date_trunc "DAY" (single-field-interval "5" "DAY" 2 6))
      "date_trunc(hour, interval '3 02:47:33' day to second)" '(date_trunc "HOUR" (multi-field-interval "3 02:47:33" "DAY" 2 "SECOND" 6))))

  (t/testing "quoted precision string"
    (t/are
        [sql expected]
        (= expected (plan-expr-with-foo sql))
      "DATE_TRUNC('minute', TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "MINUTE" #xt/date-time "2021-10-21T12:34:56")
      "DATE_TRUNC('HOUR', TIMESTAMP '2021-10-21T12:34:56')" '(date_trunc "HOUR" #xt/date-time "2021-10-21T12:34:56")
      "date_trunc('day', timestamp '2021-10-21T12:34:56')" '(date_trunc "DAY" #xt/date-time "2021-10-21T12:34:56"))))

(t/deftest test-datetime-functions-plan
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "CURRENT_DATE" '(current-date)
    "CURRENT_DATE()" '(current-date)
    "CURRENT_TIME" '(current-time)
    "CURRENT_TIME(6)" '(current-time 6)
    "CURRENT_TIMESTAMP" '(current-timestamp)
    "CURRENT_TIMESTAMP()" '(current-timestamp)
    "CURRENT_TIMESTAMP(6)" '(current-timestamp 6)
    "NOW" '(current-timestamp)
    "NOW()" '(current-timestamp)
    "NOW(6)" '(current-timestamp 6)
    "LOCALTIME" '(local-time)
    "LOCALTIME(6)" '(local-time 6)
    "LOCALTIMESTAMP" '(local-timestamp)
    "LOCALTIMESTAMP(6)" '(local-timestamp 6)))

(t/deftest test-current-setting
  (t/is (= [{:v "public"}]
           (xt/q tu/*node* "SELECT current_setting('search_path') AS v"))
        "search_path returns PG-compatible default")

  (t/is (= [{:v "160000"}]
           (xt/q tu/*node* "SELECT current_setting('server_version_num') AS v")))

  (let [version (:v (first (xt/q tu/*node* "SELECT current_setting('xtdb.version') AS v")))]
    (t/is (not (str/blank? version))
          "xtdb.version resolves rather than throwing")

    (t/is (str/starts-with? (:version (first (xt/q tu/*node* "SELECT xt.version()")))
                            (str "XTDB @ " version))
          "xtdb.version agrees with the version xt.version() reports"))

  (t/is (anomalous? [:unsupported ::expr/unsupported-setting]
                    (xt/q tu/*node* "SELECT current_setting('block_size') AS v"))))

(t/deftest test-date-trunc-query
  (t/is (= [{:timestamp #xt/zoned-date-time "2021-10-21T12:34:00Z"}]
           (xt/q tu/*node* "SELECT DATE_TRUNC(MINUTE, TIMESTAMP '2021-10-21T12:34:56Z') as timestamp")))

  (t/is (= [{:timestamp #xt/zoned-date-time "2021-10-21T12:00:00Z"}]
           (xt/q tu/*node* "select date_trunc(hour, timestamp '2021-10-21T12:34:56Z') as timestamp")))

  (t/is (= [{:timestamp #xt/date "2001-01-01"}]
           (xt/q tu/*node* "select date_trunc(year, DATE '2001-11-27') as timestamp")))

  (t/is (= [{:timestamp #xt/date-time "2021-10-21T12:00:00"}]
           (xt/q tu/*node* "select date_trunc(hour, timestamp '2021-10-21T12:34:56') as timestamp")))

  (t/testing "quoted precision string"
    (t/is (= [{:timestamp #xt/zoned-date-time "2021-10-21T12:34:00Z"}]
             (xt/q tu/*node* "SELECT DATE_TRUNC('minute', TIMESTAMP '2021-10-21T12:34:56Z') as timestamp")))
    (t/is (= [{:timestamp #xt/zoned-date-time "2021-10-21T12:00:00Z"}]
             (xt/q tu/*node* "SELECT DATE_TRUNC('HOUR', TIMESTAMP '2021-10-21T12:34:56Z') as timestamp")))))

(t/deftest test-date-trunc-with-timezone-query
  (t/is (= [{:timestamp #xt/zoned-date-time "2001-02-16T08:00-05:00"}]
           (xt/q tu/*node* "select date_trunc(day, TIMESTAMP '2001-02-16 15:38:11-05:00', 'Australia/Sydney') as timestamp")))

  (t/is (anomalous? [:incorrect ::expr/invalid-timezone
                     #"Unknown time-zone ID: NotRealRegion"]
                    (xt/q tu/*node* "select date_trunc(hour, TIMESTAMP '2000-01-02 00:43:11+00:00', 'NotRealRegion') as timestamp"))))

(t/deftest test-date-trunc-with-interval-query
  (t/is (= [{:interval #xt/interval "P3Y"}]
           (xt/q tu/*node* "SELECT DATE_TRUNC(YEAR, INTERVAL '3' YEAR + INTERVAL 'P3M') as interval")))

  (t/is (= [{:interval #xt/interval "P3M4DT2S"}]
           (xt/q tu/*node* "SELECT DATE_TRUNC(SECOND, INTERVAL '3' MONTH + INTERVAL 'P4DT2S') as interval")))

  (t/is (= [{:interval #xt/interval "P3M4D"}]
           (xt/q tu/*node* "SELECT DATE_TRUNC(DAY, INTERVAL 'P3M' + INTERVAL '4' DAY + INTERVAL '2' SECOND) as interval")))

  (t/is (= [{:interval #xt/interval "P3M"}]
           (xt/q tu/*node* "SELECT DATE_TRUNC(MONTH, INTERVAL '3' MONTH + INTERVAL 'P4D' + INTERVAL '2' SECOND) as interval"))))

(t/deftest test-date-bin
  (t/is (= [#:xt{:column-1 #xt/zoned-date-time "2020-01-01T00:00Z[UTC]",
                 :column-2 #xt/zoned-date-time "2020-01-01T00:00Z[UTC]",
                 :column-3 #xt/zoned-date-time "2020-01-01T00:00Z[UTC]",
                 :column-4 #xt/zoned-date-time "2020-01-01T12:30Z[UTC]",
                 :column-5 #xt/zoned-date-time "2020-01-01T12:30Z[UTC]",
                 :column-6 #xt/zoned-date-time "2019-12-31T00:00Z[UTC]"}]
           (xt/q tu/*node* "
SELECT DATE_BIN(INTERVAL 'P1D', TIMESTAMP '2020-01-01T00:00:00Z'),
       DATE_BIN(INTERVAL 'P1D', TIMESTAMP '2020-01-01T12:34:00Z'),
       DATE_BIN(INTERVAL 'PT15M', TIMESTAMP '2020-01-01T00:00:00Z'),
       DATE_BIN(INTERVAL 'PT15M', TIMESTAMP '2020-01-01T12:30:00Z'),
       DATE_BIN(INTERVAL 'PT15M', TIMESTAMP '2020-01-01T12:34:00Z'),
       DATE_BIN(INTERVAL 'P3D', TIMESTAMP '2020-01-01T12:34:00Z')
"))))

(t/deftest test-range-bins
  (t/is (= [{:starts [{:xt/from #xt/zoned-date-time "2024-01-01T00:00Z[UTC]"
                       :xt/to #xt/zoned-date-time "2024-01-01T00:15Z[UTC]"
                       :xt/weight 0.75}
                      {:xt/from #xt/zoned-date-time "2024-01-01T00:15Z[UTC]"
                       :xt/to #xt/zoned-date-time "2024-01-01T00:30Z[UTC]"
                       :xt/weight 0.25}]
             :days [{:xt/from #xt/zoned-date-time "2023-12-31T00:00Z[UTC]"
                     :xt/to #xt/zoned-date-time "2024-01-03T00:00Z[UTC]",
                     :xt/weight 1.0}]
             :with-origin [{:xt/from #xt/zoned-date-time "2024-01-01T00:00Z[UTC]"
                            :xt/to #xt/zoned-date-time "2024-01-04T00:00Z[UTC]",
                            :xt/weight 1.0}]}]
           (xt/q tu/*node* "SETTING DEFAULT VALID_TIME TO ALL
                            SELECT RANGE_BINS(INTERVAL 'PT15M',
                                              PERIOD(TIMESTAMP '2024-01-01T00:00:00Z', TIMESTAMP '2024-01-01T00:20:00Z'))
                                     AS starts,

                                   RANGE_BINS(INTERVAL 'P3D',
                                              PERIOD(TIMESTAMP '2024-01-01T00:00:00Z', TIMESTAMP '2024-01-02T00:00:00Z'))
                                     AS days,

                                   RANGE_BINS(INTERVAL 'P3D',
                                              PERIOD(TIMESTAMP '2024-01-01T00:00:00Z', TIMESTAMP '2024-01-02T00:00:00Z'),
                                              TIMESTAMP '2020-01-01T00:00:00Z')
                                     AS with_origin")))


  (let [bins [#:xt{:from #xt/zoned-date-time "2023-12-19T00:00Z[UTC]",
                   :to #xt/zoned-date-time "2024-01-18T00:00Z[UTC]",
                   :weight 0.1118421052631579}
              #:xt{:from #xt/zoned-date-time "2024-01-18T00:00Z[UTC]",
                   :to #xt/zoned-date-time "2024-02-17T00:00Z[UTC]",
                   :weight 0.19736842105263158}
              #:xt{:from #xt/zoned-date-time "2024-02-17T00:00Z[UTC]",
                   :to #xt/zoned-date-time "2024-03-18T00:00Z[UTC]",
                   :weight 0.19736842105263158}
              #:xt{:from #xt/zoned-date-time "2024-03-18T00:00Z[UTC]",
                   :to #xt/zoned-date-time "2024-04-17T00:00Z[UTC]",
                   :weight 0.19736842105263158}
              #:xt{:from #xt/zoned-date-time "2024-04-17T00:00Z[UTC]",
                   :to #xt/zoned-date-time "2024-05-17T00:00Z[UTC]",
                   :weight 0.19736842105263158}
              #:xt{:from #xt/zoned-date-time "2024-05-17T00:00Z[UTC]",
                   :to #xt/zoned-date-time "2024-06-16T00:00Z[UTC]",
                   :weight 0.09868421052631579}]]
    (t/is (= bins
             (xt/q tu/*node* "SELECT (bins.p)._from, (bins.p)._to, (bins.p)._weight
                              FROM UNNEST(RANGE_BINS(INTERVAL 'P30D', PERIOD(TIMESTAMP '2024-01-01T00:00:00Z', TIMESTAMP '2024-06-01T00:00:00Z'))) AS bins(p)"))
          "migrate away from `$` (#3735)")

    (t/is (= [{:bins bins}]
             (xt/q tu/*node* "SELECT RANGE_BINS(INTERVAL 'P30D', PERIOD(DATE '2024-01-01', DATE '2024-06-01')) bins"
                   {:default-tz #xt/zone "UTC"}))
          "support dates too (#3734)")))

(t/deftest test-extract-plan
  (t/testing "TIMESTAMP behaviour"
    (t/are
        [sql expected]
        (= expected (plan-expr-with-foo sql))
      "extract(second from timestamp '2021-10-21T12:34:56')" '(extract "SECOND" #xt/date-time "2021-10-21T12:34:56")
      "EXTRACT(MINUTE FROM TIMESTAMP '2021-10-21T12:34:56')" '(extract "MINUTE" #xt/date-time "2021-10-21T12:34:56")
      "EXTRACT(HOUR FROM TIMESTAMP '2021-10-21T12:34:56')" '(extract "HOUR" #xt/date-time "2021-10-21T12:34:56")
      "EXTRACT(DAY FROM TIMESTAMP '2021-10-21T12:34:56')" '(extract "DAY" #xt/date-time "2021-10-21T12:34:56")
      "EXTRACT(MONTH FROM TIMESTAMP '2021-10-21T12:34:56')" '(extract "MONTH" #xt/date-time "2021-10-21T12:34:56")
      "EXTRACT(YEAR FROM TIMESTAMP '2021-10-21T12:34:56')" '(extract "YEAR" #xt/date-time "2021-10-21T12:34:56")
      "EXTRACT(TIMEZONE_MINUTE FROM TIMESTAMP '2021-10-21T12:34:56')" '(extract "TIMEZONE_MINUTE" #xt/date-time "2021-10-21T12:34:56")
      "EXTRACT(TIMEZONE_HOUR FROM TIMESTAMP '2021-10-21T12:34:56')" '(extract "TIMEZONE_HOUR" #xt/date-time "2021-10-21T12:34:56")))

  (t/testing "INTERVAL behaviour"
    (t/are
        [sql expected]
        (= expected (plan-expr-with-foo sql))
      "EXTRACT(second from interval '3 02:47:33' day to second)" '(extract "SECOND" (multi-field-interval "3 02:47:33" "DAY" 2 "SECOND" 6))
      "EXTRACT(MINUTE FROM INTERVAL '5' DAY)" '(extract "MINUTE" (single-field-interval "5" "DAY" 2 6))))

  (t/testing "TIME behaviour"
    (t/are
        [sql expected]
        (= expected (plan-expr-with-foo sql))
      "EXTRACT(second from time '11:11:11')" '(extract "SECOND" #xt/time "11:11:11")
      "EXTRACT(MINUTE FROM TIME '11:11:11')" '(extract "MINUTE" #xt/time "11:11:11"))))


(t/deftest test-extract-query
  (t/testing "timestamp behavior"
    (t/is (= [{:x 34}]
             (xt/q tu/*node* "SELECT EXTRACT(MINUTE FROM TIMESTAMP '2021-10-21T12:34:56') as x")))

    (t/is (= [{:x 2021}]
             (xt/q tu/*node* "SELECT EXTRACT(YEAR FROM TIMESTAMP '2021-10-21T12:34:56') as x")))

    (t/is (anomalous? [:unsupported nil
                       #"Extract \"TIMEZONE_HOUR\" not supported for type timestamp without timezone"]
                      (xt/q tu/*node* "SELECT EXTRACT(TIMEZONE_HOUR FROM TIMESTAMP '2021-10-21T12:34:56') as x"))))

  (t/testing "timestamp with timezone behavior"
    (t/is (= [{:x 34}]
             (xt/q tu/*node* "SELECT EXTRACT(MINUTE FROM TIMESTAMP '2021-10-21T12:34:56+05:00') as x")))

    (t/is (= [{:x 5}]
             (xt/q tu/*node* "SELECT EXTRACT(TIMEZONE_HOUR FROM TIMESTAMP '2021-10-21T12:34:56+05:00') as x"))))

  (t/testing "date behavior"
    (t/is (= [{:x 3}]
             (xt/q tu/*node* "SELECT EXTRACT(MONTH FROM DATE '2001-03-11') as x")))

    (t/is (anomalous? [:unsupported nil
                       #"Extract \"TIMEZONE_HOUR\" not supported for type date"]
                      (xt/q tu/*node* "SELECT EXTRACT(TIMEZONE_HOUR FROM DATE '2001-03-11') as x"))))

  (t/testing "time behavior"
    (t/is (= [{:x 34}]
             (xt/q tu/*node* "SELECT EXTRACT(MINUTE FROM TIME '12:34:56') as x")))

    (t/is (= [{:x 12}]
             (xt/q tu/*node* "SELECT EXTRACT(HOUR FROM TIME '12:34:56') as x")))

    (t/is (anomalous? [:unsupported nil
                       #"Extract \"TIMEZONE_HOUR\" not supported for type timestamp without timezone"]
                      (xt/q tu/*node* "SELECT EXTRACT(TIMEZONE_HOUR FROM TIMESTAMP '2021-10-21T12:34:56') as x"))))

  (t/testing "interval behavior"
    (t/is (= [{:x 3}]
             (xt/q tu/*node* "SELECT EXTRACT(DAY FROM INTERVAL '3 02:47:33' DAY TO SECOND) as x")))

    (t/is (= [{:x 47}]
             (xt/q tu/*node* "SELECT EXTRACT(MINUTE FROM INTERVAL '3 02:47:33' DAY TO SECOND) as x")))

    (t/is (anomalous? [:unsupported nil
                       #"Extract \"TIMEZONE_HOUR\" not supported for type interval"]
                      (xt/q tu/*node* "SELECT EXTRACT(TIMEZONE_HOUR FROM INTERVAL '3 02:47:33' DAY TO SECOND) as x"))))

  (t/testing "pg-style date fields"
    (t/testing "DOW - day of week (0=Sunday, 1=Monday, ..., 6=Saturday)"
      (t/is (= [{:x 0}]
               (xt/q tu/*node* "SELECT EXTRACT(DOW FROM DATE '2025-07-06') as x"))
            "Sunday = 0")
      (t/is (= [{:x 6}]
               (xt/q tu/*node* "SELECT EXTRACT(DOW FROM DATE '2025-07-05') as x"))
            "Saturday = 6"))

    (t/testing "ISODOW - ISO day of week (1=Monday, ..., 7=Sunday)"
      (t/is (= [{:x 7}]
               (xt/q tu/*node* "SELECT EXTRACT(ISODOW FROM DATE '2025-07-06') as x"))
            "Sunday = 7")
      (t/is (= [{:x 1}]
               (xt/q tu/*node* "SELECT EXTRACT(ISODOW FROM DATE '2025-07-07') as x"))
            "Monday = 1"))

    (t/testing "DOY - day of year"
      (t/is (= [{:x 1}]
               (xt/q tu/*node* "SELECT EXTRACT(DOY FROM DATE '2025-01-01') as x"))
            "first day of year")
      (t/is (= [{:x 365}]
               (xt/q tu/*node* "SELECT EXTRACT(DOY FROM DATE '2025-12-31') as x"))
            "last day of year"))

    (t/testing "WEEK - ISO week number"
      (t/is (= [{:x 1}]
               (xt/q tu/*node* "SELECT EXTRACT(WEEK FROM DATE '2025-01-01') as x"))
            "2025-01-01 is in ISO week 1")
      (t/is (= [{:x 1}]
               (xt/q tu/*node* "SELECT EXTRACT(WEEK FROM DATE '2024-12-30') as x"))
            "2024-12-30 is in ISO week 1 of 2025"))

    (t/testing "QUARTER - quarter of year"
      (t/is (= [{:x 1}]
               (xt/q tu/*node* "SELECT EXTRACT(QUARTER FROM DATE '2025-03-31') as x")))
      (t/is (= [{:x 2}]
               (xt/q tu/*node* "SELECT EXTRACT(QUARTER FROM DATE '2025-04-01') as x")))
      (t/is (= [{:x 4}]
               (xt/q tu/*node* "SELECT EXTRACT(QUARTER FROM DATE '2025-12-31') as x")))))

  (t/testing "pg-style timestamp fields"
    (t/testing "DOW/ISODOW on timestamp"
      (t/is (= [{:x 0}]
               (xt/q tu/*node* "SELECT EXTRACT(DOW FROM TIMESTAMP '2025-07-06T12:00:00') as x"))
            "DOW: Sunday = 0")
      (t/is (= [{:x 7}]
               (xt/q tu/*node* "SELECT EXTRACT(ISODOW FROM TIMESTAMP '2025-07-06T12:00:00') as x"))
            "ISODOW: Sunday = 7"))

    (t/testing "DOY, WEEK, QUARTER on timestamp"
      (t/is (= [{:x 185}]
               (xt/q tu/*node* "SELECT EXTRACT(DOY FROM TIMESTAMP '2025-07-04T12:00:00') as x")))
      (t/is (= [{:x 27}]
               (xt/q tu/*node* "SELECT EXTRACT(WEEK FROM TIMESTAMP '2025-07-04T12:00:00') as x")))
      (t/is (= [{:x 3}]
               (xt/q tu/*node* "SELECT EXTRACT(QUARTER FROM TIMESTAMP '2025-07-04T12:00:00') as x"))))))

(t/deftest test-age-function
  (t/testing "testing AGE with timestamps"
    (t/is (= [{:itvl #xt/interval "PT2H"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2022-05-02T01:00:00', TIMESTAMP '2022-05-01T23:00:00') as itvl")))
    (t/is (= [{:itvl #xt/interval "P6M"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2022-11-01T00:00:00', TIMESTAMP '2022-05-01T00:00:00') as itvl")))
    (t/is (= [{:itvl #xt/interval "PT1H"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2023-01-01T01:00:00', TIMESTAMP '2023-01-01T00:00:00') as itvl"))))

  (t/testing "testing AGE with timestamp with timezone"
    (t/is (= [{:itvl #xt/interval "PT1H"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2023-06-01T11:00:00+01:00[Europe/London]', TIMESTAMP '2023-06-01T11:00:00+02:00[Europe/Berlin]') as itvl")))
    (t/is (= [{:itvl #xt/interval "PT2H"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2023-06-01T09:00:00-05:00[America/Chicago]', TIMESTAMP '2023-06-01T12:00:00') as itvl"
                   {:default-tz #xt/zone "UTC"}))))

  (t/testing "testing AGE with date"
    (t/is (= [{:itvl #xt/interval "P1D"}]
             (xt/q tu/*node* "SELECT AGE(DATE '2023-01-02', DATE '2023-01-01') as itvl")))
    (t/is (= [{:itvl #xt/interval "P-12M"}]
             (xt/q tu/*node* "SELECT AGE(DATE '2023-01-01', DATE '2024-01-01') as itvl"))))

  (t/testing "test with mixed types"
    (t/is (= [{:itvl #xt/interval "P1D"}]
             (xt/q tu/*node* "SELECT AGE(DATE '2023-01-02', TIMESTAMP '2023-01-01T00:00:00') as itvl")))
    (t/is (= [{:itvl #xt/interval "P-6MT-9H"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2022-05-01T00:00:00', TIMESTAMP '2022-11-01T00:00:00+00:00[Europe/London]') as itvl"
                   {:default-tz #xt/zone "Asia/Tokyo"})))
    (t/is (= [{:itvl #xt/interval "PT2H0.001S"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2023-07-01T12:00:30.501', TIMESTAMP '2023-07-01T12:00:30.500+02:00[Europe/Berlin]') as itvl"
                   {:default-tz #xt/zone "UTC"})))
    (t/is (= [{:itvl #xt/interval "PT-2H-0.001S"}]
             (xt/q tu/*node* "SELECT AGE(TIMESTAMP '2023-07-01T12:00:30.499+02:00[Europe/Berlin]', TIMESTAMP '2023-07-01T12:00:30.500') as itvl"
                   {:default-tz #xt/zone "UTC"})))))

(t/deftest test-period-predicates
  (t/are [expected sql] (= expected (plan-expr-with-foo sql))
    '(contains? f/_valid_time
                (period #xt/zoned-date-time "2000-01-01T00:00Z"
                        #xt/zoned-date-time "2001-01-01T00:00Z"))
    "foo._valid_time CONTAINS PERIOD(TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')"

    '(contains? f/_valid_time
                #xt/zoned-date-time "2000-01-01T00:00Z")
    "foo._valid_time CONTAINS TIMESTAMP '2000-01-01 00:00:00+00:00'"

    ;; also testing all period-predicate permutations
    '(and
      (<
       (lower f/_valid_time)
       (coalesce
        (upper
         (period
          #xt/zoned-date-time "2000-01-01T00:00Z"
          #xt/zoned-date-time "2001-01-01T00:00Z"))
        xtdb/end-of-time))
      (>
       (coalesce (upper f/_valid_time) xtdb/end-of-time)
       (lower
        (period
         #xt/zoned-date-time "2000-01-01T00:00Z"
         #xt/zoned-date-time "2001-01-01T00:00Z"))))
    "foo._valid_time OVERLAPS PERIOD(TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')"

    '(and
      (<
       (lower f/_valid_time)
       (coalesce (upper f/_valid_time) xtdb/end-of-time))
      (>
       (coalesce (upper f/_valid_time) xtdb/end-of-time)
       (lower f/_valid_time)))
    "foo._valid_time OVERLAPS foo._valid_time"

    '(and
      (<
       (lower
        (period
         #xt/zoned-date-time "2000-01-01T00:00Z"
         #xt/zoned-date-time "2001-01-01T00:00Z"))
       (coalesce
        (upper
         (period
          #xt/zoned-date-time "2002-01-01T00:00Z"
          #xt/zoned-date-time "2003-01-01T00:00Z"))
        xtdb/end-of-time))
      (>
       (coalesce
        (upper
         (period
          #xt/zoned-date-time "2000-01-01T00:00Z"
          #xt/zoned-date-time "2001-01-01T00:00Z"))
        xtdb/end-of-time)
       (lower
        (period
         #xt/zoned-date-time "2002-01-01T00:00Z"
         #xt/zoned-date-time "2003-01-01T00:00Z"))))
    "PERIOD(TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')
    OVERLAPS PERIOD(TIMESTAMP '2002-01-01 00:00:00+00:00', TIMESTAMP '2003-01-01 00:00:00+00:00')"

    '(and
      (==
       (lower f/_system_time)
       (lower
        (period
         #xt/zoned-date-time "2000-01-01T00:00Z"
         #xt/zoned-date-time "2001-01-01T00:00Z")))
      (not
       (distinct_from
        (upper f/_system_time)
        (upper
         (period
          #xt/zoned-date-time "2000-01-01T00:00Z"
          #xt/zoned-date-time "2001-01-01T00:00Z")))))
    "foo._SYSTEM_TIME EQUALS PERIOD (TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')"

    '(<=
      (coalesce (upper f/_valid_time) xtdb/end-of-time)
      (lower
       (period
        #xt/zoned-date-time "2000-01-01T00:00Z"
        #xt/zoned-date-time "2001-01-01T00:00Z")))
    "foo._VALID_TIME PRECEDES PERIOD (TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')"

    '(>=
      (lower f/_system_time)
      (coalesce
       (upper
        (period
         #xt/zoned-date-time "2000-01-01T00:00Z"
         #xt/zoned-date-time "2001-01-01T00:00Z"))
       xtdb/end-of-time))
    "foo._SYSTEM_TIME SUCCEEDS PERIOD (TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')"

    '(==
      (coalesce (upper f/_valid_time) xtdb/end-of-time)
      (lower
       (period
        #xt/zoned-date-time "2000-01-01T00:00Z"
        #xt/zoned-date-time "2001-01-01T00:00Z")))
    "foo._VALID_TIME IMMEDIATELY PRECEDES PERIOD (TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')"

    '(==
      (lower f/_valid_time)
      (coalesce
       (upper
        (period
         #xt/zoned-date-time "2000-01-01T00:00Z"
         #xt/zoned-date-time "2001-01-01T00:00Z"))
       xtdb/end-of-time))
    "foo._VALID_TIME IMMEDIATELY SUCCEEDS PERIOD (TIMESTAMP '2000-01-01 00:00:00+00:00', TIMESTAMP '2001-01-01 00:00:00+00:00')"))

(t/deftest test-period-predicates-point-in-time
  (t/are [expected sql] (= expected (plan-expr-with-foo sql))

    '(contains? f/_valid_time f/a)
    "foo._valid_time CONTAINS foo.a"

    '(contains? f/_valid_time #xt/zoned-date-time "2010-01-01T11:10:11Z")
    "foo._valid_time CONTAINS TIMESTAMP '2010-01-01T11:10:11Z'"

    '(contains? f/_valid_time (period f/a f/a))
    "foo._valid_time CONTAINS PERIOD(foo.a, foo.a)"

    '(contains? f/_valid_time f/_system_from)
    "foo._valid_time CONTAINS foo._system_from"))

(t/deftest test-lower-upper-period-fns-3660
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, version) VALUES (1, 0)"]])
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, version) VALUES (1, 1)"]])

  (t/is (= [{:valid-from (time/->zdt #inst "2020-01-02"),
             :lowerinf false,
             :upperinf true}
            {:valid-from (time/->zdt #inst "2020-01-01")
             :valid-to (time/->zdt #inst "2020-01-02")
             :lowerinf false,
             :upperinf false}]
           (xt/q tu/*node* "SELECT LOWER(_valid_time) AS valid_from, UPPER(_valid_time) AS valid_to,
                                   LOWER_INF(_valid_time) AS lowerinf, UPPER_INF(_valid_time) AS upperinf
                            FROM foo FOR ALL VALID_TIME"))))

(t/deftest test-coalesce
  (t/testing "planning"
    (t/are [expected sql] (= expected (plan-expr-with-foo sql))
      '(coalesce 1 2) "COALESCE(1,2)"
      '(coalesce 1 2 3 4) "COALESCE(1,2,3,4)"
      '(coalesce f/a f/b) "COALESCE(foo.a,foo.b)"
      '(coalesce f/a 2) "COALESCE(foo.a,2)"
      '(coalesce nil nil 2) "COALESCE(NULL,NULL,2)"))

  (t/testing "running"
    (xt/submit-tx tu/*node* [[:put-docs :docs {:xt/id 1 :x 3}]])

    (t/are [expected sql] (= expected (xt/q tu/*node* sql))
      [{:xt/column-1 1}] "SELECT COALESCE(1)"
      [{:xt/column-1 2}] "SELECT COALESCE(2,1)"
      [{:xt/column-1 3}] "SELECT COALESCE(NULL, NULL, 3)"
      [{:xt/column-1 3}] "SELECT COALESCE(NULL,docs.x) FROM docs")))

(t/deftest test-nullif
  (t/testing "planning"
    (t/are [expected sql] (= expected (plan-expr-with-foo sql))
      '(nullif 1 2) "NULLIF(1,2)"
      '(nullif 2 2) "NULLIF(2,2)"
      '(nullif f/a f/b) "NULLIF(foo.a,foo.b)"
      '(nullif f/a 2) "NULLIF(foo.a,2)"))

  (t/testing "running"
    (xt/submit-tx tu/*node* [[:put-docs :docs {:xt/id 1 :x 3 :y 4 :z 3}]])

    (t/are [expected sql] (= expected (xt/q tu/*node* sql))
      [{:xt/column-1 1}] "SELECT NULLIF(1,2)"
      [{:xt/column-1 2}] "SELECT NULLIF(2,1)"
      [{}] "SELECT NULLIF(2,2)"
      [{}] "SELECT NULLIF(NULL, NULL)"
      [{}] "SELECT NULLIF(docs.x,docs.z) FROM docs"
      [{:xt/column-1 3}] "SELECT NULLIF(docs.x,docs.y) FROM docs"
      [{:xt/column-1 3}] "SELECT NULLIF(docs.x, NULL) FROM docs"
      [{}] "SELECT NULLIF(NULL, docs.x) FROM docs")))

(t/deftest test-min-long-value-275
  (t/is (= Long/MIN_VALUE (sql/plan-expr "-9223372036854775808"))))

(t/deftest test-postgres-session-information-functions
  ;; These currently return hard-coded values.
  (t/is (= [{:v "xtdb"}]
           (xt/q tu/*node* "SELECT current_user v")))

  (t/is (= [{:v "xtdb"}]
           (xt/q tu/*node* "SELECT current_database() v")))

  (t/is (= [{:current-database "xtdb"}]
           (xt/q tu/*node* "SELECT current_database() AS current_database")))

  (t/is (= [{:v "public"}]
           (xt/q tu/*node* "SELECT current_schema v")
           (xt/q tu/*node* "SELECT current_schema() v")))

  (t/is (= [{:v ["pg_catalog" "public"]}]
           (xt/q tu/*node* "SELECT current_schemas(true) v")))

  (t/is (= [{:v ["public"]}]
           (xt/q tu/*node* "SELECT current_schemas(false) v")))

  (t/is (= [{:v ["pg_catalog" "public"]} {:v ["public"]}]
           (xt/q tu/*node* "SELECT current_schemas(a) v FROM (VALUES (true), (false)) AS x(a)")))

  (t/is (= [{:current-user 1}]
           (xt/q tu/*node* "SELECT 1 AS current_user")))

  (t/is (= [{:current-user 1}]
           (xt/q tu/*node* "SELECT 1 AS current_user ORDER BY current_user || 'x'")))

  (t/is (= [{:current-user 1}]
           (xt/q tu/*node* "SELECT x.\"current_user\" FROM (SELECT 1 AS current_user) x")))

  (t/is (= [{:xt/column-1 "xtdb"}]
           (xt/q tu/*node* "SELECT current_user FROM (SELECT 1 AS current_user) x")))

  (t/is (= [{:current-user 1}]
           (xt/q tu/*node* "SELECT \"current_user\" FROM (SELECT 1 AS current_user) x"))))

(t/deftest test-postgres-access-control-functions
  ;; These current functions should always should return true
  (t/are [sql expected] (= expected (sql/plan-expr sql))
    "has_any_column_privilege('xtdb','docs', 'select')" true
    "has_any_column_privilege('docs', 'select')" true
    "pg_catalog.has_any_column_privilege('docs', 'select')" true

    "has_table_privilege('xtdb','docs', 'select')" true
    "has_table_privilege('docs', 'select')" true
    "pg_catalog.has_table_privilege('docs', 'select')" true

    "has_schema_privilege('xtdb', 'public', 'select')" true
    "has_schema_privilege('public', 'select')" true
    "pg_catalog.has_schema_privilege('public', 'select')" true

    "has_table_privilege(current_user, 'docs', 'select')" true
    "has_schema_privilege(current_user, 'public', 'select')" true)

  (t/testing "example SQL query"
    (xt/submit-tx tu/*node* [[:put-docs :docs {:xt/id 1 :x 3}]])

    (t/is (= [{:x 3}]
             (xt/q tu/*node* "SELECT docs.x FROM docs WHERE has_table_privilege('docs', 'select') ")))))

(t/deftest test-bare-user-keyword
  (t/testing "bare USER falls back to CURRENT_USER when no column in scope"
    (t/is (= [{:u "xtdb"}]
             (xt/q tu/*node* "SELECT USER AS u"))))

  (t/testing "bare USER resolves as column reference when column exists"
    (xt/execute-tx tu/*node* [[:sql "INSERT INTO docs (_id, user) VALUES (1, 'alice')"]])
    (t/is (= [{:user "alice"}]
             (xt/q tu/*node* "SELECT user FROM docs"))))

  (t/testing "bare USER falls back to CURRENT_USER when table has no user column"
    (xt/execute-tx tu/*node* [[:sql "INSERT INTO foo (_id, name) VALUES (1, 'alice')"]])
    (t/is (= [{:u "xtdb"}]
             (xt/q tu/*node* "SELECT user AS u FROM foo"))))

  (t/testing "bare USER fallback works with GROUP BY"
    (t/is (= [{:user "xtdb"}]
             (xt/q tu/*node* "SELECT user AS user FROM foo GROUP BY user"))))

  (t/testing "bare USER fallback in subquery"
    (t/is (= [{:u "xtdb"}]
             (xt/q tu/*node* "SELECT user AS u FROM (SELECT 1 AS x) AS sub"))))

  (t/testing "bare USER resolves to column in JOIN when column exists on one side"
    (xt/execute-tx tu/*node* [[:sql "INSERT INTO bar (_id, val) VALUES (1, 'baz')"]])
    (t/is (= [{:user "alice"}]
             (xt/q tu/*node* "SELECT user FROM docs JOIN bar ON docs._id = bar._id"))))

  (t/testing "bare USER fallback in WHERE clause"
    (t/is (= [{:name "alice"}]
             (xt/q tu/*node* "SELECT name FROM foo WHERE user = 'xtdb'"))))

  (t/testing "bare USER fallback in CTE"
    (t/is (= [{:u "xtdb"}]
             (xt/q tu/*node* "WITH t AS (SELECT 1 AS x) SELECT user AS u FROM t"))))

  (t/testing "bare USER fallback in UNION with column resolution"
    (t/is (= #{{:user "alice"} {:user "xtdb"}}
             (set (xt/q tu/*node* "SELECT user FROM docs UNION ALL SELECT user AS user FROM foo"))))))

(t/deftest test-quote-ident
  (t/are [sql expected]
    (= [{:x expected}] (xt/q tu/*node* (str "SELECT quote_ident(" sql ") AS x")))

    ;; unquoted pass-through
    "'foo'"                "foo"
    "'foo_bar'"            "foo_bar"
    "'_foo'"               "_foo"

    ;; reserved words
    "'select'"             "\"select\""
    "'from'"               "\"from\""
    "'null'"               "\"null\""

    ;; multi-alternative lexer keywords
    "'local_date'"         "\"local_date\""
    "'localdate'"          "\"localdate\""

    ;; mixed case / non-ASCII
    "'Foo'"                "\"Foo\""
    "'café'"               "\"café\""

    ;; special characters
    "'foo bar'"            "\"foo bar\""
    "'foo\"bar'"           "\"foo\"\"bar\""
    "'\"'"                 "\"\"\"\""
    "'\"foo\"'"            "\"\"\"foo\"\"\""
    "'123'"                "\"123\""
    "'foo$bar'"            "\"foo$bar\""
    "'$leading'"           "\"$leading\""
    "'foo;DROP TABLE bar'" "\"foo;DROP TABLE bar\""

    ;; empty string
    "''"                   "\"\""

    ;; escape syntax
    "E'foo\\nbar'"         "\"foo\nbar\""
    "E'foo\\\\bar'"        "\"foo\\bar\""))

(t/deftest test-parse-ident
  (t/are [sql expected]
    (= [{:x expected}] (xt/q tu/*node* (str "SELECT parse_ident(" sql ") AS x")))

    ;; case folding
    "'FOO'"                          ["foo"]
    "'public.foo'"                   ["public" "foo"]
    "'select.from'"                  ["select" "from"]

    ;; quoted identifiers
    "'\"Foo\".\"Bar\"'"              ["Foo" "Bar"]
    "'\"foo\"\"bar\"'"               ["foo\"bar"]
    "'public.\"My Table\"'"          ["public" "My Table"]
    "'\"foo bar\"'"                  ["foo bar"]
    "'\"has.dot\"'"                  ["has.dot"]
    "'schema.\"has.dot\"'"           ["schema" "has.dot"]
    "'\"\"\"nested\"\"\"'"           ["\"nested\""]
    "'\"\"\"\"'"                     ["\""]
    "'\"café\"'"                     ["café"]

    ;; deeply nested / alternating
    "'a.b.c.d'"                      ["a" "b" "c" "d"]
    "'a.\"B\".c.\"D\"'"              ["a" "B" "c" "D"])

  (t/testing "error cases"
    (t/are [sql pattern]
      (thrown-with-msg? RuntimeException pattern
        (xt/q tu/*node* (str "SELECT parse_ident(" sql ") AS x")))

      "'\"foo'"              #"unterminated quoted identifier"
      "'foo..bar'"           #"zero-length identifier"
      "'\"foo\"bar'"         #"unexpected character after quoted identifier"
      "'\"\"'"               #"quoted identifier must not be empty"
      "'.foo'"               #"zero-length identifier"
      "'foo.'"               #"zero-length identifier"
      "''"                   #"zero-length identifier"
      "'\"foo\".'"           #"zero-length identifier"
      "'foo.\"\".bar'"       #"quoted identifier must not be empty"
      "'\"foo\" .bar'"       #"unexpected character")))

(t/deftest test-string-to-array
  (t/are [s delim expected]
    (= [{:x expected}] (xt/q tu/*node* (str "SELECT string_to_array(" s ", " delim ") AS x")))

    ;; basic splitting
    "'a, b, c'"   "','"    ["a" " b" " c"]
    "'a::b::c'"   "'::'"   ["a" "b" "c"]
    "'a.b.c.d'"   "'.b.'"  ["a" "c.d"]

    ;; NULL delimiter splits each character
    "'abc'"       "NULL"   ["a" "b" "c"]

    ;; empty delimiter returns whole string
    "'abc'"       "''"     ["abc"]

    ;; empty strings between/around delimiters
    "'a,,b'"      "','"    ["a" "" "b"]
    "',,'"        "','"    ["" "" ""]
    "',foo,'"     "','"    ["" "foo" ""]
    "','"         "','"    ["" ""]

    ;; empty input
    "''"          "','"    []
    "''"          "NULL"   []
    "''"          "''"     []

    ;; regex metacharacters treated literally
    "'a.*b'"      "'.*'"   ["a" "b"]
    "'a[b'"       "'['"    ["a" "b"]
    "'a\\b'"      "E'\\\\'" ["a" "b"]

    ;; greedy consumption
    "'aaa'"       "'aa'"   ["" "a"])

  (t/testing "NULL string input returns NULL"
    (t/is (= [{}] (xt/q tu/*node* "SELECT string_to_array(NULL, ',') AS x")))
    (t/is (= [{}] (xt/q tu/*node* "SELECT string_to_array(NULL, NULL) AS x")))))

(t/deftest test-array-to-string
  (t/are [arr delim expected]
    (= [{:x expected}] (xt/q tu/*node* (str "SELECT array_to_string(" arr ", " delim ") AS x")))

    "ARRAY['a', 'b', 'c']" "', '" "a, b, c"
    "ARRAY['a']" "','" "a"
    "ARRAY[]" "','" ""
    "ARRAY['a', NULL, 'c']" "','" "a,c"
    "ARRAY[NULL, NULL]" "','" ""
    "ARRAY['', 'a', '']" "','" ",a,"
    "ARRAY['a', 'b']" "''" "ab"
    "ARRAY[1, 2, 3]" "'-'" "1-2-3"
    "ARRAY[1, 'a', NULL]" "','" "1,a"
    "ARRAY[true, false]" "','" "true,false")

  (t/is (= [{:x "b,a"}]
           (xt/q tu/*node* "SELECT pg_catalog.array_to_string(xs, ',') AS x FROM (VALUES (ARRAY['b', 'a'])) t (xs)")))

  (t/is (= [{}] (xt/q tu/*node* "SELECT array_to_string(NULL, ',') AS x")))
  (t/is (= [{}] (xt/q tu/*node* "SELECT array_to_string(ARRAY['a'], NULL) AS x"))))

(t/deftest test-array-upper
  (t/is (= [{:x 2}]
           (xt/q tu/*node* "SELECT array_upper(ARRAY ['a', 'b'], 1) AS x"))
        "returns upper bound for multi-element array")

  (t/is (= [{:x 1}]
           (xt/q tu/*node* "SELECT array_upper(ARRAY ['a'], 1) AS x"))
        "single-element array returns 1")

  (t/is (= [{:x 0}]
           (xt/q tu/*node* "SELECT array_upper(ARRAY [], 1) AS x"))
        "empty array returns 0")

  (t/is (thrown-with-msg? RuntimeException #"dimension != 1"
           (xt/q tu/*node* "SELECT array_upper(ARRAY ['a', 'b'], 2) AS x"))
        "dimension 2 throws")

  (t/is (thrown-with-msg? RuntimeException #"dimension != 1"
           (xt/q tu/*node* "SELECT array_upper(ARRAY ['a', 'b'], 0) AS x"))
        "dimension 0 throws"))

(t/deftest test-array-lower
  (t/is (= [{:x 1}]
           (xt/q tu/*node* "SELECT array_lower(ARRAY ['a', 'b'], 1) AS x"))
        "returns 1 for dimension 1")

  (t/is (= [{:x 1}]
           (xt/q tu/*node* "SELECT array_lower(ARRAY ['a'], 1) AS x"))
        "single-element array still returns 1")

  (t/is (thrown-with-msg? RuntimeException #"dimension != 1"
           (xt/q tu/*node* "SELECT array_lower(ARRAY ['a', 'b'], 2) AS x"))
        "dimension 2 throws")

  (t/is (thrown-with-msg? RuntimeException #"dimension != 1"
           (xt/q tu/*node* "SELECT array_lower(ARRAY ['a', 'b'], 0) AS x"))
        "dimension 0 throws"))

(t/deftest test-array-length
  (t/is (= [{:x 2}]
           (xt/q tu/*node* "SELECT array_length(ARRAY ['a', 'b'], 1) AS x"))
        "returns the length of a list")

  (t/is (= [{:x 1}]
           (xt/q tu/*node* "SELECT array_length(ARRAY ['a'], 1) AS x"))
        "single element returns 1")

  (t/is (= [{:x 5}]
           (xt/q tu/*node* "SELECT array_length(ARRAY ['a', 'b', 'c', 'd', 'e'], 1) AS x"))
        "longer array returns correct count")

  (t/is (thrown-with-msg? RuntimeException #"dimension != 1"
           (xt/q tu/*node* "SELECT array_length(ARRAY ['a', 'b'], 2) AS x"))
        "dimension 2 throws")

  (t/is (thrown-with-msg? RuntimeException #"dimension != 1"
           (xt/q tu/*node* "SELECT array_length(ARRAY ['a', 'b'], 0) AS x"))
        "dimension 0 throws"))

;; TODO: Add this?
#_(t/deftest test-random-fn
    (t/is (= true (-> (xt/q tu/*node* "SELECT 0.0 <= random() AS greater") first :greater)))
    (t/is (= true (-> (xt/q tu/*node* "SELECT random() < 1.0 AS smaller ") first :smaller))))

(t/deftest test-arithmetic-precedence-slt
  (t/is (= [{:col2 -102}]
           (xt/q tu/*node* "SELECT - 99 / 7 * 14 + + 94 AS col2")))

  (t/is (= [{:col2 45}]
           (xt/q tu/*node* "SELECT - 99 * 7 / 14 + + 94 AS col2")))

  (t/is (= [{:col2 5}]
           (xt/q tu/*node* "SELECT - 53 / + 86 * - + 44 - 66 + + + 71 AS col2")))

  (t/is (= [{:col2 -8}]
           (xt/q tu/*node* "SELECT ALL - - 72 - 27 + + ( - 53 ) col2")))

  (t/testing "modulo has same precedence as * and /"
    (t/is (= [{:col2 1}]
             (xt/q tu/*node* "SELECT 10 % 3 AS col2")))
    (t/is (= [{:col2 3}]
             (xt/q tu/*node* "SELECT 2 + 10 % 3 AS col2")))
    (t/is (= [{:col2 2}]
             (xt/q tu/*node* "SELECT 10 % 3 * 2 AS col2"))))

  (t/testing "bitwise and"
    (t/is (= [{:col2 true}]
             (xt/q tu/*node* "SELECT 2 * 3 & 1 = 0 col2")
             (xt/q tu/*node* "SELECT 6 / 3 & 1 = 0 col2")
             (xt/q tu/*node* "SELECT 2 + 3 & 2 = 0 col2")
             (xt/q tu/*node* "SELECT 3 - 2 & 2 = 0 col2"))))

  (t/testing "bitwise or"
    (t/is (= [{:col2 true}]
             (xt/q tu/*node* "SELECT 2 * 3 | 1 = 7 col2")
             (xt/q tu/*node* "SELECT 6 / 3 | 1 = 3 col2")
             (xt/q tu/*node* "SELECT 2 + 3 | 2 = 7 col2")
             (xt/q tu/*node* "SELECT 3 - 2 | 2 = 3 col2")
             (xt/q tu/*node* "SELECT 6 & 2 | 1 = 3 col2"))))

  (t/testing "bitwise xor"
    (t/is (= [{:col2 true}]
             (xt/q tu/*node* "SELECT 2 * 3 # 1 = 7 col2")
             (xt/q tu/*node* "SELECT 6 / 3 # 1 = 3 col2")
             (xt/q tu/*node* "SELECT 2 + 3 # 2 = 7 col2")
             (xt/q tu/*node* "SELECT 3 - 2 # 2 = 3 col2")
             (xt/q tu/*node* "SELECT 6 & 2 # 1 = 3 col2")
             (xt/q tu/*node* "SELECT 5 | 3 # 6 = 1 col2")
             (xt/q tu/*node* "SELECT 6 # 3 | 5 = 5 col2"))))

  (t/testing "bitwise shift-left"
    (t/is (= [{:col2 true}]
             (xt/q tu/*node* "SELECT 2 * 3 << 1 = 12 col2")
             (xt/q tu/*node* "SELECT 6 / 3 << 1 = 4 col2")
             (xt/q tu/*node* "SELECT 2 + 3 << 1 = 10 col2")
             (xt/q tu/*node* "SELECT 3 - 2 << 1 = 2 col2")
             (xt/q tu/*node* "SELECT 5 & 1 << 1 = 2 col2")
             (xt/q tu/*node* "SELECT 3 | 2 << 1 = 6 col2"))))

  (t/testing "bitwise shift-right"
    (t/is (= [{:col2 true}]
             (xt/q tu/*node* "SELECT 2 * 3 >> 1 = 3 col2")
             (xt/q tu/*node* "SELECT 6 / 3 >> 1 = 1 col2")
             (xt/q tu/*node* "SELECT 2 + 3 >> 1 = 2 col2")
             (xt/q tu/*node* "SELECT 3 - 2 >> 1 = 0 col2")
             (xt/q tu/*node* "SELECT 5 & 4 >> 1 = 2 col2")
             (xt/q tu/*node* "SELECT 3 | 2 >> 1 = 1 col2")
             (xt/q tu/*node* "SELECT 3 << 2 >> 1 = 6 col2")
             (xt/q tu/*node* "SELECT 3 >> 1 << 2 = 4 col2"))))

  (t/testing "bitwise shift-not"
    (t/is (= [{:col2 -1}]
             (xt/q tu/*node* "SELECT 2 + ~ - 1 + 3 col2")))))

(t/deftest test-bitwise-type-widening
  (with-open [conn (jdbc/get-connection tu/*node*)
              stmt (.createStatement conn)]
    (letfn [(exec [sql]
              (with-open [rs (.executeQuery stmt sql)]
                [(.getColumnTypeName (.getMetaData rs) 1)
                 (first (resultset-seq rs))]))]

      (t/is (= ["int2" {:col2 -2}] (exec "SELECT ~1::smallint col2")))
      (t/is (= ["int4" {:col2 32}] (exec "SELECT 0::smallint | 32::int col2")))
      (t/is (= ["int4" {:col2 32}] (exec "SELECT 0::smallint # 32::int col2")))
      (t/is (= ["int2" {:col2 0}] (exec "SELECT 1::smallint >> 2::int col2")))
      (t/is (= ["int2" {:col2 0}] (exec "SELECT 1::smallint << 16::int col2")))
      (t/is (= ["int4" {:col2 0}] (exec "SELECT 1::int << 32::int col2"))))))

(t/deftest test-uuid-literal
  (t/testing "Planning Success"
    (t/is (= #uuid "550e8400-e29b-41d4-a716-446655440000"
             (plan-expr-with-foo "UUID '550e8400-e29b-41d4-a716-446655440000'"))))

  (t/testing "Planning Error"
    (t/is (anomalous? [:incorrect nil #"Cannot parse UUID: error"]
                      (plan-expr-with-foo "UUID 'error'"))))

  (t/testing "Running"
    (t/is (= [{:uuid-literal #uuid "550e8400-e29b-41d4-a716-446655440000"}]
             (xt/q tu/*node* "SELECT UUID '550e8400-e29b-41d4-a716-446655440000' AS uuid_literal")))))

(t/deftest timestamp-literal-exception-3562
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO \"test\" (\"_id\", \"date\") VALUES (1, TIMESTAMP '2005-07-31 12:30:45')"]
                           [:sql "INSERT INTO \"test\" (\"_id\", \"date\") VALUES (2, TIMESTAMP '2005-07-31T12:30:45')"]
                           [:sql "INSERT INTO \"test\" (\"_id\", \"date\") VALUES (3, '2005-07-31T12:30:30'::timestamp)"]
                           [:sql "INSERT INTO \"test\" (\"_id\", \"date\") VALUES (4, '2005-07-31 12:30:30'::timestamp)"]])

  (t/is (= #{{:xt/id 1, :date #xt/date-time "2005-07-31T12:30:45"}
             {:xt/id 2, :date #xt/date-time "2005-07-31T12:30:45"}
             {:xt/id 3, :date #xt/date-time "2005-07-31T12:30:30"}
             {:xt/id 4, :date #xt/date-time "2005-07-31T12:30:30"}}
           (set (xt/q tu/*node* "SELECT * FROM test")))))

(t/deftest timestamptz-literals-and-casts-3612
  (t/is (= [{:v #xt/zoned-date-time "2005-07-31T12:30:30+01:00"}]
           (xt/q tu/*node* "SELECT TIMESTAMP WITHOUT TIME ZONE '2005-07-31 12:30:30+01:00' AS v")))

  (t/is (= [{:v #xt/zoned-date-time "2005-07-31T12:30:30+01:00"}]
           (xt/q tu/*node* "SELECT TIMESTAMP WITH TIME ZONE '2005-07-31 12:30:30+01:00' v")))

  ;; unfortunately when we cast from string we don't have the tz info ahead of time (i.e. when emitting the expr)
  ;; so we have to default to the TZ of the query
  ;; we could later consider parameterising the timestamptz type.

  (t/is (= [{:v #xt/zdt "2021-10-21T11:34Z"}]
           (xt/q tu/*node* "SELECT '2021-10-21 12:34:00+01:00'::timestamptz v"))
        "space")

  (t/is (= [{:v #xt/zdt "2021-10-21T20:34+09:00[Asia/Tokyo]"}]
           (xt/q tu/*node* "SELECT '2021-10-21 12:34:00+01:00'::timestamptz v"
                 {:default-tz #xt/zone "Asia/Tokyo"}))
        "explicit TZ")

  (t/is (= [{:v #xt/zdt "2021-10-21T11:34Z"}]
           (xt/q tu/*node* "SELECT '2021-10-21T12:34:00+01:00'::timestamptz v"))
        "T")

  (t/is (= [{:v #xt/zdt "2021-10-21T16:34Z"}]
           (xt/q tu/*node* "SELECT '2021-10-21T12:34:00-04:00[America/New_York]'::timestamptz v"))
        "zone")

  (t/is (= [{:v #xt/zdt "2021-10-21T11:34Z"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21 12:34:00+01:00' AS TIMESTAMP WITH TIME ZONE) v")))

  (t/is (= [{:v #xt/zdt "2021-10-21T11:34Z"}]
           (xt/q tu/*node* "SELECT CAST('2021-10-21T12:34:00+01:00' AS TIMESTAMP WITH TIME ZONE) v")))

  (t/is (= [{:v #xt/zoned-date-time "2021-10-21T12:34+01:00"}]
           (xt/q tu/*node* "SELECT TIMESTAMP WITH TIME ZONE '2021-10-21 12:34:00+01:00' v")))

  (t/is (= [{:v #xt/zoned-date-time "2021-10-21T12:34+01:00"}]
           (xt/q tu/*node* "SELECT TIMESTAMP WITH TIME ZONE '2021-10-21T12:34:00+01:00' v"))))

(t/deftest test-implicit-string-literal-to-temporal-coercion-in-comparisons
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO ts_tz (_id, t) VALUES (1, TIMESTAMP '2026-01-15 10:00:00+00:00')"]])
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO ts_local (_id, t) VALUES (1, TIMESTAMP '2026-01-15 10:00:00')"]])
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO date_test (_id, d) VALUES (1, DATE '2026-03-15')"]])
  (t/testing "timestamp-tz"
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM ts_tz WHERE t >= '2026-01-15T09:00:00Z'")))
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM ts_tz WHERE '2026-01-15T09:00:00Z' <= t")))
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM ts_tz WHERE t BETWEEN '2026-01-15T09:00:00Z' AND '2026-01-15T11:00:00Z'")))
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM ts_tz WHERE t = '2026-01-15T10:00:00Z'")))
    (t/is (= [] (xt/q tu/*node* "SELECT _id AS id FROM ts_tz WHERE t >= '2026-01-15T11:00:00Z'"))))

  (t/testing "timestamp-local"
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM ts_local WHERE t >= '2026-01-15T09:00:00'")))
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM ts_local WHERE t BETWEEN '2026-01-15T09:00:00' AND '2026-01-15T11:00:00'")))
    (t/is (= [] (xt/q tu/*node* "SELECT _id AS id FROM ts_local WHERE t >= '2026-01-15T11:00:00'"))))

  (t/testing "date"
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM date_test WHERE d >= '2026-03-14'")))
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM date_test WHERE '2026-03-16' > d")))
    (t/is (= [{:id 1}] (xt/q tu/*node* "SELECT _id AS id FROM date_test WHERE d BETWEEN '2026-03-14' AND '2026-03-16'")))
    (t/is (= [] (xt/q tu/*node* "SELECT _id AS id FROM date_test WHERE d >= '2026-03-16'"))))

  (t/testing "malformed string literal"
    (t/is (thrown-with-msg? Exception #"could not be parsed"
             (xt/q tu/*node* "SELECT _id FROM ts_tz WHERE t >= 'not-a-timestamp'")))
    (t/is (thrown-with-msg? Exception #"invalid format for type date"
             (xt/q tu/*node* "SELECT _id FROM date_test WHERE d >= 'not-a-date'"))))

  (t/testing "non-literal utf8 values are not coerced"
    (xt/execute-tx tu/*node* [[:sql "INSERT INTO strings (_id, s) VALUES (1, '2026-01-15T10:00:00Z')"]])
    (t/is (thrown? Exception
             (xt/q tu/*node* "SELECT _id FROM ts_tz WHERE t >= (SELECT s FROM strings WHERE _id = 1)")))
    (t/is (thrown? Exception
             (xt/q tu/*node* "SELECT _id FROM date_test WHERE d >= (SELECT s FROM strings WHERE _id = 1)")))))

(t/deftest test-timezone-single-word-syntax
  ;; Tests that both TIME ZONE (two words) and TIMEZONE (single word) variants work
  (t/testing "TIMESTAMP WITH TIMEZONE (single word)"
    (t/is (= [{:v #xt/zoned-date-time "2021-10-21T12:34+01:00"}]
             (xt/q tu/*node* "SELECT TIMESTAMP WITH TIMEZONE '2021-10-21T12:34:00+01:00' v"))))

  (t/testing "TIMESTAMP WITHOUT TIMEZONE (single word)"
    (t/is (= [{:v #xt/zoned-date-time "2005-07-31T12:30:30+01:00"}]
             (xt/q tu/*node* "SELECT TIMESTAMP WITHOUT TIMEZONE '2005-07-31 12:30:30+01:00' AS v"))))

  (t/testing "CAST AS TIMESTAMP WITH TIMEZONE (single word)"
    (t/is (= [{:v #xt/zdt "2021-10-21T11:34Z"}]
             (xt/q tu/*node* "SELECT CAST('2021-10-21 12:34:00+01:00' AS TIMESTAMP WITH TIMEZONE) v")))))

(t/deftest variadic-overlaps-3441
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, _valid_from, _valid_to) VALUES (1, DATE '2020-01-01', DATE '2020-01-03')"]
                           [:sql "INSERT INTO foo (_id, _valid_from, _valid_to) VALUES (2, DATE '2020-01-03', DATE '2020-01-05')"]

                           [:sql "INSERT INTO bar (_id, _valid_from, _valid_to) VALUES (3, DATE '2020-01-01', DATE '2020-01-04')"]
                           [:sql "INSERT INTO bar (_id, _valid_from, _valid_to) VALUES (4, DATE '2020-01-04', DATE '2020-01-06')"]

                           [:sql "INSERT INTO baz (_id, _valid_from, _valid_to) VALUES (5, DATE '2020-01-03', DATE '2020-01-06')"]
                           [:sql "INSERT INTO baz (_id, _valid_from, _valid_to) VALUES (6, DATE '2020-01-01', DATE '2020-01-02')"]])

  (t/is (= #{{:foo 2, :bar 4} {:foo 2, :bar 3} {:foo 1, :bar 3}}
           (-> (xt/q tu/*node* "SETTING DEFAULT VALID_TIME ALL
                            SELECT foo._id foo, bar._id bar
                            FROM foo, bar
                            WHERE OVERLAPS(foo._valid_time, bar._valid_time)")
               set)))

  (t/is (= #{{:foo 2, :baz 5} {:foo 1, :baz 6}}
           (-> (xt/q tu/*node* "SETTING DEFAULT VALID_TIME ALL
                            SELECT foo._id foo, baz._id baz
                            FROM foo, baz
                            WHERE OVERLAPS(foo._valid_time, baz._valid_time)")
               set)))

  (t/is (= #{{:bar 4, :baz 5} {:bar 3, :baz 5} {:bar 3, :baz 6}}
           (-> (xt/q tu/*node* "SETTING DEFAULT VALID_TIME ALL
                            SELECT bar._id bar, baz._id baz
                            FROM bar, baz
                            WHERE OVERLAPS(bar._valid_time, baz._valid_time)")
               set)))

  (t/is (= #{{:foo 2, :bar 4, :baz 5}
             {:foo 2, :bar 3, :baz 5}
             {:foo 1, :bar 3, :baz 6}}
           (-> (xt/q tu/*node* "SETTING DEFAULT VALID_TIME ALL
                            SELECT foo._id foo, bar._id bar, baz._id baz
                            FROM foo, bar, baz
                            WHERE OVERLAPS(foo._valid_time, bar._valid_time, baz._valid_time)")
               set))))

(t/deftest test-dollar-quoted-strings
  (t/is (= "" (sql/plan-expr "$$$$")))
  (t/is (= "" (sql/plan-expr "$tag$$tag$")))

  (t/is (= "foo" (sql/plan-expr "$$foo$$")))
  (t/is (= "inner" (sql/plan-expr "$tagged$inner$tagged$")))
  (t/is (= "with$ dollars $ " (sql/plan-expr "$$with$ dollars $ $$")))
  (t/is (= "foo $$" (sql/plan-expr "$in$foo $$$in$"))
        "inner $$")

  (t/is (= "foo\nbar" (sql/plan-expr "$$foo\nbar$$")))

  (t/testing "no matching end tag"
    (t/is (anomalous? [:incorrect nil #"missing DM_END_TAG at '<EOF>'"]
                      (sql/plan-expr "$$foo")))

    (t/is (anomalous? [:incorrect nil #"missing DM_END_TAG at '<EOF>'"]
                      (sql/plan-expr "$tag$foo")))

    (t/is (anomalous? [:incorrect nil #"missing DM_END_TAG at '<EOF>'"]
                      (sql/plan-expr "$tag$foo$tagg$")))))

(t/deftest test-where-commas
  (letfn [(plan-expr [expr]
            (sql/plan-expr expr {:ast-type :where, :scope foo-scope}))]
    (t/is (= '(and) (plan-expr "WHERE")))

    (t/is (= '(and) (plan-expr "WHERE , ,")))
    (t/is (= '(and (== f/a 1)) (plan-expr "WHERE , a = 1")))
    (t/is (= '(and (== f/a 1) (== f/b 2)) (plan-expr "WHERE a = 1, , b = 2 ,")))))

(t/deftest test-plan-expr-rejects-trailing-input
  (t/is (anomalous? [:incorrect nil #"Errors parsing SQL statement"]
                    (sql/plan-expr "1 2")))

  (t/is (anomalous? [:incorrect nil #"Errors parsing SQL statement"]
                    (sql/plan-expr "WHERE a = 1 b" {:ast-type :where, :scope foo-scope}))))

(t/deftest select-snapshot-token
  (t/is (= [{:token (basis/->time-basis-str {"xtdb" [nil]})}]
           (xt/q tu/*node* "SELECT SNAPSHOT_TOKEN token"))
        "before any transactions")

  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :x 3}]])

  (t/is (= [{:token (basis/->time-basis-str {"xtdb" [#inst "2020-01-01"]})}]
           (xt/q tu/*node* "SELECT SNAPSHOT_TOKEN token")))

  (t/is (= [{:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-01"]})}]
           (xt/q tu/*node* "SHOW SNAPSHOT_TOKEN")))

  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 2, :x 5}]])

  (let [sql "SELECT SNAPSHOT_TOKEN token, * FROM docs ORDER BY _id"]
    (t/is (= [{:token (basis/->time-basis-str {"xtdb" [#inst "2020-01-02"]}), :xt/id 1, :x 3}
              {:token (basis/->time-basis-str {"xtdb" [#inst "2020-01-02"]}), :xt/id 2, :x 5}]
             (xt/q tu/*node* sql)))

    (t/is (= [{:token (basis/->time-basis-str {"xtdb" [#inst "2020-01-01"]}), :xt/id 1, :x 3}]
             (xt/q tu/*node* sql {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-01"]})})))

    (t/is (= [{:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-01"]})}]
             (xt/q tu/*node* "SHOW SNAPSHOT_TOKEN" {:snapshot-token (basis/->time-basis-str {"xtdb" [#inst "2020-01-01"]})})))))

(t/deftest show-clock-time
  (t/testing "defaults to now"
    (let [before (ZonedDateTime/now)
          ct (-> (xt/q tu/*node* "SHOW CLOCK_TIME")
                 first :clock-time)
          after (ZonedDateTime/now)]
      (t/is (.isBefore before ct))
      (t/is (.isAfter after ct))))

  (t/is (= [{:clock-time (time/->zdt #inst "2024-01-01")}]
           (xt/q tu/*node* "SHOW CLOCK_TIME"
                 {:current-time #inst "2024-01-01"
                  :default-tz #xt/zone "UTC"}))
        "explicitly specified"))

(t/deftest test-uri-fns
  (t/testing "URI parsing"
    (t/is (= [{:uri #xt/uri "https://example.com/path/to/resource?query=string#fragment"}]
             (xt/q tu/*node* "SELECT URI 'https://example.com/path/to/resource?query=string#fragment' AS uri")))

    (t/is (= [{:uri #xt/uri "https://example.com/path/to/resource?query=string#fragment"}]
             (xt/q tu/*node* "SELECT 'https://example.com/path/to/resource?query=string#fragment'::URI AS uri"))))

  (t/testing "URI part extraction"
    (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :uri #xt/uri "https://example.com/path/to/resource?query=string#fragment"}]])
    (t/is (= [{:scheme "https", :host "example.com", :port -1,
               :path "/path/to/resource", :query "query=string", :fragment "fragment"}]
             (xt/q tu/*node* "SELECT URI_SCHEME(uri) AS scheme, URI_HOST(uri) AS host, COALESCE(URI_PORT(uri), -1) AS port,
                                     URI_PATH(uri) AS path, URI_QUERY(uri) AS query, URI_FRAGMENT(uri) AS fragment
                              FROM docs")))))

(t/deftest period-nulls-4315
  (t/is (= [{:p #xt/tstz-range [nil #xt/zdt "2020-01-01T00:00Z[UTC]"]}]
           (xt/q tu/*node* "SELECT PERIOD(NULL, TIMESTAMP '2020-01-01Z') p")))

  (t/is (= [{:p #xt/tstz-range [nil nil]}]
           (xt/q tu/*node* "SELECT PERIOD(NULL, NULL) p"))))

(t/deftest test-not-equals-quantified-comparison-plans-as-not-equals
  (let [opts {:table-info {#xt/table x #{"y" "z"}
                           #xt/table y #{"z"}}}]
    (t/are [not-equals ltgt] (= (sql/plan ltgt opts) (sql/plan not-equals opts))
      "SELECT x.y FROM x WHERE x.z != ANY (ARRAY[1, 2])"
      "SELECT x.y FROM x WHERE x.z <> ANY (ARRAY[1, 2])"

      "SELECT x.y FROM x WHERE x.z != SOME (ARRAY[1, 2])"
      "SELECT x.y FROM x WHERE x.z <> SOME (ARRAY[1, 2])"

      "SELECT x.y FROM x WHERE x.z != ALL (SELECT y.z FROM y)"
      "SELECT x.y FROM x WHERE x.z <> ALL (SELECT y.z FROM y)"

      "SELECT CASE x.z WHEN != ANY (ARRAY[1, 2]) THEN 1 END FROM x"
      "SELECT CASE x.z WHEN <> ANY (ARRAY[1, 2]) THEN 1 END FROM x"

      "SELECT CASE x.z WHEN != ALL (SELECT y.z FROM y) THEN 1 END FROM x"
      "SELECT CASE x.z WHEN <> ALL (SELECT y.z FROM y) THEN 1 END FROM x")))

(t/deftest test-qualified-operator-expr
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "foo.a OPERATOR(pg_catalog.=) foo.b" '(== f/a f/b)
    "foo.a OPERATOR(pg_catalog.!=) foo.b" '(<> f/a f/b)
    "foo.a OPERATOR(pg_catalog.<>) foo.b" '(<> f/a f/b)
    "foo.a OPERATOR(pg_catalog.<=) foo.b" '(<= f/a f/b)
    "foo.a OPERATOR(pg_catalog.||) foo.b" '(concat f/a f/b)
    "foo.a OPERATOR(pg_catalog.~) '^a'" '(like-regex f/a "^a" "")
    "foo.a OPERATOR(pg_catalog.!~) '^a'" '(not (like-regex f/a "^a" ""))
    "foo.a OPERATOR(pg_catalog.~*) '^a'" '(like-regex f/a "^a" "i")
    "foo.a OPERATOR(pg_catalog.!~*) '^a'" '(not (like-regex f/a "^a" "i"))
    "foo.a OPERATOR(pg_catalog.~~) 'a%'" '(like f/a "a%")
    "foo.a OPERATOR(pg_catalog.!~~) 'a%'" '(not (like f/a "a%"))
    "foo.a OPERATOR(pg_catalog.~~*) 'a%'" '(ilike f/a "a%")
    "foo.a OPERATOR(pg_catalog.!~~*) 'a%'" '(not (ilike f/a "a%"))))

(t/deftest test-qualified-operator-symbol-is-one-token
  (t/is (anomalous? [:incorrect nil #"Errors parsing SQL statement"]
                    (plan-expr-with-foo "foo.a OPERATOR(pg_catalog.~ ~) foo.b"))))

(t/deftest test-qualified-operator-precedence
  (t/are [sql expected] (= expected (plan-expr-with-foo sql))
    "foo.a OPERATOR(pg_catalog.=) foo.b AND foo.b = 1" '(and (== f/a f/b) (== f/b 1))
    "foo.a || foo.b OPERATOR(pg_catalog.=) foo.b" '(== (concat f/a f/b) f/b)
    "foo.a OPERATOR(pg_catalog.=) foo.b || foo.b" '(concat (== f/a f/b) f/b)
    "foo.a + 1 OPERATOR(pg_catalog.=) foo.b" '(== (+ f/a 1) f/b)
    "foo.a OPERATOR(pg_catalog.=) foo.b = foo.b" '(== (== f/a f/b) f/b)
    "foo.a = foo.b OPERATOR(pg_catalog.=) foo.b" '(== f/a (== f/b f/b))))

(t/deftest test-qualified-operator-other-schema-is-rejected
  (t/is (thrown-with-msg? Exception #"pg_catalog"
                          (plan-expr-with-foo "foo.a OPERATOR(public.=) foo.b"))))

(t/deftest test-qualified-operator-runs
  (t/is (= [{:eq true, :re true, :like false}]
           (xt/q tu/*node* "SELECT 'ab' OPERATOR(pg_catalog.=) 'ab' AS eq, 'ab' OPERATOR(pg_catalog.~) '^a' AS re, 'ab' OPERATOR(pg_catalog.~~) 'b%' AS \"like\""))))

(t/deftest test-qualified-operator-quantified-comparison
  (let [opts {:table-info {#xt/table x #{"y" "z"}
                           #xt/table y #{"z"}}}]
    (t/are [qualified bare] (= (sql/plan bare opts) (sql/plan qualified opts))
      "SELECT x.y FROM x WHERE x.z OPERATOR(pg_catalog.=) ANY (ARRAY[1, 2])"
      "SELECT x.y FROM x WHERE x.z = ANY (ARRAY[1, 2])"

      "SELECT x.y FROM x WHERE x.z OPERATOR(pg_catalog.=) SOME (ARRAY[1, 2]) AND x.y = 1"
      "SELECT x.y FROM x WHERE x.z = SOME (ARRAY[1, 2]) AND x.y = 1"

      "SELECT x.y FROM x WHERE x.z OPERATOR(pg_catalog.<) ALL (SELECT y.z FROM y)"
      "SELECT x.y FROM x WHERE x.z < ALL (SELECT y.z FROM y)"

      "SELECT x.y FROM x WHERE x.z OPERATOR(pg_catalog.!=) SOME (ARRAY[1, 2])"
      "SELECT x.y FROM x WHERE x.z <> SOME (ARRAY[1, 2])"

      "SELECT x.y FROM x WHERE x.z OPERATOR(pg_catalog.!=) ALL (ARRAY[1, 2])"
      "SELECT x.y FROM x WHERE x.z <> ALL (ARRAY[1, 2])"

      "SELECT x.y || x.z OPERATOR(pg_catalog.<>) ANY (SELECT y.z FROM y) FROM x"
      "SELECT x.y || x.z <> ANY (SELECT y.z FROM y) FROM x"))

  (t/is (thrown-with-msg? Exception #"pg_catalog"
                          (sql/plan "SELECT x.y FROM x WHERE x.z OPERATOR(public.=) ANY (ARRAY[1, 2])"
                                    {:table-info {#xt/table x #{"y" "z"}}}))))

(t/deftest test-qualified-operator-quantified-comparison-runs
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1} {:xt/id 2} {:xt/id 3}]])

  (t/is (= [{:xt/id 1} {:xt/id 2}]
           (xt/q tu/*node* "SELECT _id FROM docs WHERE _id OPERATOR(pg_catalog.=) ANY (ARRAY[1, 2]) ORDER BY _id")))

  (t/is (= [{:xt/id 1}]
           (xt/q tu/*node* "SELECT _id FROM docs WHERE _id OPERATOR(pg_catalog.<) ALL (ARRAY[2, 3]) ORDER BY _id"))))

(t/deftest test-pg-catalog-qualified-type
  (t/are [qualified bare] (= (plan-expr-with-foo bare) (plan-expr-with-foo qualified))
    "foo.a::pg_catalog.text" "foo.a::text"
    "foo.a::PG_CATALOG.int8" "foo.a::int8"
    "CAST(foo.a AS pg_catalog.int8)" "CAST(foo.a AS int8)"
    "foo.a::pg_catalog.timestamp with time zone" "foo.a::timestamp with time zone"
    "ARRAY[foo.a]::pg_catalog.oid[]" "ARRAY[foo.a]::oid[]"
    "ARRAY[foo.a]::pg_catalog.int4 ARRAY" "ARRAY[foo.a]::int4 ARRAY")

  (t/is (thrown-with-msg? Exception #"pg_catalog"
                          (plan-expr-with-foo "foo.a::public.text")))

  (t/is (thrown-with-msg? Exception #"pg_catalog"
                          (plan-expr-with-foo "ARRAY[foo.a]::public.int4[]"))))

(t/deftest test-pg-catalog-qualified-type-runs
  (t/is (= [{:i 1, :a [1 2], :t "3"}]
           (xt/q tu/*node* "SELECT '1'::pg_catalog.int8 AS i, ARRAY['1', '2']::pg_catalog.int4[] AS a, CAST(3 AS pg_catalog.text) AS t"))))

(t/deftest test-bytewise-collation-plans-as-the-bare-expression
  (t/are [sql] (= (plan-expr-with-foo "foo.a") (plan-expr-with-foo sql))
    "foo.a COLLATE pg_catalog.default"
    "foo.a COLLATE default"
    "foo.a COLLATE \"default\""
    "foo.a COLLATE pg_catalog.\"default\""
    "foo.a COLLATE \"C\""
    "foo.a COLLATE C"
    "foo.a COLLATE pg_catalog.\"C\""
    "foo.a COLLATE \"POSIX\""
    "foo.a COLLATE posix")

  (t/is (= (plan-expr-with-foo "foo.a OPERATOR(pg_catalog.~) '^(foo)$'")
           (plan-expr-with-foo "foo.a OPERATOR(pg_catalog.~) '^(foo)$' COLLATE pg_catalog.default")))

  (t/is (= (plan-expr-with-foo "-foo.a || foo.b")
           (plan-expr-with-foo "-foo.a COLLATE \"C\" || foo.b COLLATE \"C\""))))

(t/deftest test-other-collations-are-unsupported
  (t/are [sql] (thrown-with-msg? Exception #"Unsupported collation"
                                 (plan-expr-with-foo sql))
    "foo.a COLLATE \"en_GB\""
    "foo.a COLLATE pg_catalog.\"en-x-icu\""
    "foo.a COLLATE public.\"C\""))

(t/deftest test-collate-runs
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :s "b"} {:xt/id 2, :s "B"} {:xt/id 3, :s "a"}]])

  (t/is (= [{:s "B"} {:s "a"} {:s "b"}]
           (xt/q tu/*node* "SELECT s FROM docs WHERE s COLLATE pg_catalog.default ~ '^[a-zA-Z]$' ORDER BY s COLLATE \"C\""))))

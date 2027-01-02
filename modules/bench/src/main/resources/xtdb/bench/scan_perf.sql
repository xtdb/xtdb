-- :name- spread-items
SELECT :i*:cols FROM (
  SELECT :i*:cols, row_number() OVER (ORDER BY _id) as rn
  FROM items
) AS numbered WHERE (rn - 1) % ? = 0
  ORDER BY rn
  LIMIT ?

-- :name- clustered-items
SELECT :i*:cols FROM (
  SELECT :i*:cols, row_number() OVER (ORDER BY _id) as rn
  FROM items
) AS numbered WHERE rn BETWEEN ? AND ?
  ORDER BY rn

-- :name- item-ids-in
SELECT _id FROM items WHERE :i:col IN (:v*:vals)

-- :name- item-ids-or
SELECT _id FROM items WHERE :snip:predicate

-- :snip- col-equals
:i:col = ?

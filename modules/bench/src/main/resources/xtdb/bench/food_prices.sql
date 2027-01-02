-- :name- create-prices-table
CREATE TABLE :i:table (:i*:cols)

-- :name- create-dimension-table
CREATE TABLE :i:table (_id, id, name)

-- :name- prices-by-id
SELECT t._id, t.price, t.price_usd
FROM :i:table FOR VALID_TIME AS OF ? FOR SYSTEM_TIME AS OF ? AS t
WHERE t._id IN (SELECT k.x FROM UNNEST(?) AS k(x))

-- :name- dimension-ids
SELECT t._id FROM :i:table AS t
WHERE t._id IN (SELECT k.x FROM UNNEST(?) AS k(x))

-- :name- close-out-missing
DELETE FROM :i:table FOR PORTION OF VALID_TIME FROM ? TO NULL AS t
WHERE t._id NOT IN (SELECT k.x FROM UNNEST(?) AS k(x))

-- :name- latest-prices
SELECT p.place_id, p.product_id, AVG(p.price) AS avg_price
FROM :i:table AS p GROUP BY p.place_id, p.product_id

-- :name- prices-as-of
SELECT p.place_id, p.product_id, AVG(p.price) AS avg_price
FROM :i:table FOR VALID_TIME AS OF :as-of AS p
GROUP BY p.place_id, p.product_id

-- :name- price-history
SELECT p.product_id, COUNT(*) AS versions
FROM :i:table FOR ALL VALID_TIME AS p
GROUP BY p.product_id

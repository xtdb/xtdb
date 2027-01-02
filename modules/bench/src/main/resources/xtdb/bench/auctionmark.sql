-- :name- create-table
CREATE TABLE :i:table

-- :name- create-table-with-cols
CREATE TABLE :i:table (:i*:cols)

-- :name- attribute-names
SELECT gag.name gag_name, gav.name gav_name
FROM gag, gav
WHERE gav._id = :gav-id AND gag._id = :gag-id AND gav.gag_id = gag._id

-- :name- items-due
SELECT _id AS item_id
FROM item
WHERE (start_date BETWEEN :from AND :to) AND status = :status
ORDER BY _id ASC
LIMIT 100

-- :name- winning-bidder
SELECT ib.bidder_id AS buyer_id
FROM item_max_bid AS imb
  JOIN item_bid AS ib ON (ib._id = imb.max_bid_id)
WHERE imb._id = :item-id

-- :name- user-info
SELECT u._id user_id, rating, created, balance,
       sattr0, sattr1, sattr2, sattr3, sattr4, r.name AS region
FROM user u JOIN region r ON (u.region_id = r._id)
WHERE u._id = :user-id

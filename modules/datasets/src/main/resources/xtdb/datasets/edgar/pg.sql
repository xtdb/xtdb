-- The space after `:i:table` in the WHERE matters: HugSQL reads `:i:table.filed` as one parameter.

-- :name- statement-upsert
INSERT INTO :i:table (:i*:cols) VALUES (:sql:placeholders)
ON CONFLICT (:i*:key-cols) DO UPDATE SET :snip:updates
WHERE EXCLUDED.filed >= :i:table .filed

-- :snip- column-update
:i:col = EXCLUDED.:i:col

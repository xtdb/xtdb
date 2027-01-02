-- The space after `:i:table` in the WHERE matters: HugSQL reads `:i:table.filed` as one parameter.

-- :name- statement-upsert
INSERT INTO :i:table (:i*:cols) VALUES (:sql:placeholders)
ON CONFLICT (:i*:key-cols) DO UPDATE SET :snip:updates
WHERE EXCLUDED.filed >= :i:table .filed

-- :snip- column-update
:i:col = EXCLUDED.:i:col

-- :name- issuer-upsert
INSERT INTO issuer (cik, entity_name, filed) VALUES (?,?,?)
ON CONFLICT (cik) DO UPDATE SET
  entity_name = EXCLUDED.entity_name,
  filed = LEAST(issuer.filed, EXCLUDED.filed)

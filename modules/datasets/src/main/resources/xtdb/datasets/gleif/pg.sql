-- :name- occurrence-upsert
INSERT INTO :i:table
  (lei, effective_date, recorded_date, status, group_type, validation_documents)
VALUES (?,?,?,?::event_status,?::event_group_type,?)
ON CONFLICT (lei, effective_date) DO UPDATE SET
  recorded_date = EXCLUDED.recorded_date, status = EXCLUDED.status,
  group_type = EXCLUDED.group_type,
  validation_documents = EXCLUDED.validation_documents

-- :name- state-change-upsert
INSERT INTO :i:table
  (lei, effective_date, recorded_date, status, group_type, validation_documents, :i:value-col)
VALUES (?,?,?,?::event_status,?::event_group_type,?,?)
ON CONFLICT (lei, effective_date) DO UPDATE SET
  recorded_date = EXCLUDED.recorded_date, status = EXCLUDED.status,
  group_type = EXCLUDED.group_type,
  validation_documents = EXCLUDED.validation_documents,
  :i:value-col = EXCLUDED.:i:value-col

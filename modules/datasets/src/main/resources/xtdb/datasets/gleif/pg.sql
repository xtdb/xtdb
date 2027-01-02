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

-- :name- lei-upsert
INSERT INTO lei
  (lei, legal_name, legal_address, hq_address, jurisdiction, legal_form_code,
   entity_category, entity_status, entity_creation_date, registration_status,
   initial_registration_date, last_update_date, next_renewal_date, managing_lou,
   other_names)
VALUES (?,?,?,?,?,?,
        ?::entity_category,?::entity_status,?,?::registration_status,
        ?,?,?,?,?)
ON CONFLICT (lei) DO UPDATE SET
  legal_name = EXCLUDED.legal_name, legal_address = EXCLUDED.legal_address,
  hq_address = EXCLUDED.hq_address, jurisdiction = EXCLUDED.jurisdiction,
  legal_form_code = EXCLUDED.legal_form_code,
  entity_category = EXCLUDED.entity_category, entity_status = EXCLUDED.entity_status,
  entity_creation_date = EXCLUDED.entity_creation_date,
  registration_status = EXCLUDED.registration_status,
  initial_registration_date = EXCLUDED.initial_registration_date,
  last_update_date = EXCLUDED.last_update_date,
  next_renewal_date = EXCLUDED.next_renewal_date, managing_lou = EXCLUDED.managing_lou,
  other_names = EXCLUDED.other_names

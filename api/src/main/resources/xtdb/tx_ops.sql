-- The space either side of the dot matters: HugSQL reads `:i:schema.:i:table` as one parameter, and drops the schema.

-- :name put-docs
COPY :i:schema . :i:table FROM STDIN WITH (FORMAT 'transit-json')

-- :name patch-docs
PATCH INTO :i:schema . :i:table :snip:for-valid-time RECORDS ?

-- :name delete-docs
DELETE FROM :i:schema . :i:table :snip:for-valid-time WHERE _id = ?

-- :name erase-docs
ERASE FROM :i:schema . :i:table WHERE _id = ?

-- :name insert-records
INSERT INTO :i:schema . :i:table RECORDS {:snip:fields}

-- :name patch-records
PATCH INTO :i:schema . :i:table :snip:for-valid-time RECORDS {:snip:fields}

-- :snip for-valid-time
FOR VALID_TIME FROM ? TO ?

-- :snip record-field
:i:col\: ?

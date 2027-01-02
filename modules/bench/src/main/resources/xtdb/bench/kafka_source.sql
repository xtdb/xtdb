-- The space after `:i:db-name` matters: HugSQL reads `:i:db-name.public.patient` as one parameter.

-- :name- attach-source-db
ATTACH DATABASE :i:db-name WITH $$
:sql:config
$$

-- :name- count-patients
SELECT COUNT(*) n FROM :i:db-name .public.patient

-- :name- patient-by-id
SELECT * FROM :i:db-name .public.patient WHERE _id = :id

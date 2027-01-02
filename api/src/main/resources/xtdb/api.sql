-- :name- begin-read-only
BEGIN READ ONLY WITH (:snip:options)

-- :name- begin-read-write
BEGIN READ WRITE WITH (:snip:options, ASYNC = :sql:async)

-- :snip- timezone-option
TIMEZONE = :v:tz

-- :snip- snapshot-token-option
SNAPSHOT_TOKEN = :v:snapshot-token

-- :snip- snapshot-time-option
SNAPSHOT_TIME = :v:snapshot-time

-- :snip- clock-time-option
CLOCK_TIME = :v:current-time

-- :snip- await-token-option
AWAIT_TOKEN = :v:await-token

-- :snip- system-time-option
SYSTEM_TIME = :v:system-time

-- :snip- metadata-option
METADATA = :v:metadata

-- :name- xtql-query
XTQL ($$ :sql:query $$ :sql:placeholders)

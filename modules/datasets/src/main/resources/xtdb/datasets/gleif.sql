-- :name entity-as-of-system-time
/* :doc
Entity state as XTDB knew it at a given system-time. Run at T1 (before a
correction) and again at a later T2 (after it landed): the same query at T1
still returns the original, proving the prior basis is immutable.
*/
SELECT r._id, r.legal_name, r.entity_status, r._valid_from, r._valid_to
FROM lei FOR SYSTEM_TIME AS OF :system-time AS r
WHERE r._id = :lei

-- :name entity-as-of-valid-time
/* :doc
Corrected truth: the value effective at a real-world date, as XTDB knows it
now — even if the correction was recorded (system-time) later.
*/
SELECT r._id, r.legal_name, r.entity_status, r._valid_from, r._valid_to
FROM lei FOR VALID_TIME AS OF :valid-time AS r
WHERE r._id = :lei

-- :name legal-name-history
/* :doc
An entity's legal-name history as bitemporal state: every version the name has
held, with the valid-time span each was effective. The state-change events
wrote one version per change (valid-from the effective date), so XT's
_valid_from/_valid_to bracket the real-world intervals.
*/
SELECT n.legal_name, n._valid_from, n._valid_to
FROM lei_legal_name_changes FOR ALL VALID_TIME AS n
WHERE n._id = :lei
ORDER BY n._valid_from

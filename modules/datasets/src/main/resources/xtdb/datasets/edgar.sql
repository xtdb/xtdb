-- :name income-as-of-system-time
/* :doc
An income-statement figure as XTDB knew it at a given system-time — FOR SYSTEM_TIME
AS OF returns the belief current at T, and a restatement supersedes the prior in
system-time. Run before vs after a restatement's filing date to see the value
change; the earlier instant still yields the original, since prior system-time is
immutable. A period_end can carry both a quarterly and a year-to-date duration
(distinct statements), so period_start is selected to tell them apart.
*/
SELECT s.period_start, s.net_income_loss, s.form, s.filed
FROM income_statement FOR SYSTEM_TIME AS OF :system-time AS s
WHERE s.cik = :cik AND s.period_end = :period-end
ORDER BY s.period_start

-- :name income-restatement-history
/* :doc
Every vintage of an income statement for a period_end, oldest filing first — the
restatement trail. FOR ALL SYSTEM_TIME yields each belief we held; where a value
changes between consecutive `filed` dates, a restatement occurred. A period_end can
carry both a quarterly and a year-to-date duration (distinct statements), so
period_start is selected and ordered on to keep each duration's trail together.
*/
SELECT s.period_start, s.net_income_loss, s.form, s.filed, s.accession
FROM income_statement FOR ALL SYSTEM_TIME AS s
WHERE s.cik = :cik AND s.period_end = :period-end
ORDER BY s.period_start, s.filed

-- :name balance-as-of-valid-time
/* :doc
The assets balance effective at a real-world date — the most recent as-of
balance valid then. Instant balances carry valid-from = their period end, so
FOR VALID_TIME AS OF walks the genuine valid-time timeline; ordering by
period_end desc and taking the first gives the balance in force on that date.
*/
SELECT b.assets, b.period_end
FROM balance_sheet FOR VALID_TIME AS OF :valid-time AS b
WHERE b.cik = :cik AND b.assets IS NOT NULL
ORDER BY b.period_end DESC
LIMIT 1

-- :name issuer
/* :doc
The issuer reference for a cik, as XTDB knows it now.
*/
SELECT i.cik, i.entity_name FROM issuer AS i WHERE i.cik = :cik

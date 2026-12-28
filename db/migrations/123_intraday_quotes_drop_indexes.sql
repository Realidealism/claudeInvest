-- The sweeper rewrites every row about every 20 s. An index on a column that
-- changes each time rules out HOT updates, so all indexes and the heap grew.
-- change_pct was never used for a lookup; MAX(updated_at) can scan ~2,300 rows.
DROP INDEX IF EXISTS tw.idx_tw_intraday_change;
DROP INDEX IF EXISTS tw.idx_tw_intraday_updated;
-- Leave room in each page for the next version of its rows.
ALTER TABLE tw.intraday_quotes SET (fillfactor = 50);

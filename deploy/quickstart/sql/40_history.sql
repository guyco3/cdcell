-- Gold, SCD type 2: history. Every change is a version, valid until the next
-- version of the same key; a delete only closes the previous version.
-- Duplicates (same key and (__epoch, __txid), possible after a cdcell crash)
-- are collapsed first. docs/consumer-guide.md, "History (type 2)".
CREATE OR REPLACE TEMP VIEW orders_history AS
WITH log AS (
  SELECT DISTINCT ON (__cell_id, __key, __epoch, __txid) *
  FROM lake."cdcell.shop.shop".orders
), versions AS (
  SELECT __cell_id, __key, __op, id, customer, status, total, __epoch, __txid,
         __ts AS valid_from,
         lead(__ts) OVER w AS valid_to
  FROM log
  WINDOW w AS (PARTITION BY __cell_id, __key ORDER BY __epoch, __txid)
)
SELECT *, valid_to IS NULL AS is_current
FROM versions
WHERE __op <> 'd';

.print 'Gold (SCD2): the order with the most versions, oldest first'
SELECT left(__cell_id, 13) AS shop_cell, id, __op, status, total,
       valid_from, valid_to, is_current
FROM orders_history
WHERE (__cell_id, __key) = (
  SELECT (__cell_id, __key) FROM orders_history
  GROUP BY __cell_id, __key ORDER BY count(*) DESC, __cell_id, __key LIMIT 1)
ORDER BY __epoch, __txid;

.print 'Gold (SCD2): how long orders spent in each status (closed versions)'
SELECT status, count(*) AS versions,
       round(avg(epoch(valid_to) - epoch(valid_from)), 1) AS avg_seconds
FROM orders_history
WHERE valid_to IS NOT NULL
GROUP BY status ORDER BY versions DESC;

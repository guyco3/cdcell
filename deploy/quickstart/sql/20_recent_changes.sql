-- Silver: the change log itself. Append-only; one row per change, ordered
-- within a Durable Object by (__epoch, __txid). __op: c insert, u update,
-- d delete, r initial state.
.print 'Silver: the 15 most recent changes to orders'
SELECT __ingested_at, left(__cell_id, 13) AS cell, __epoch, __txid, __op, __key,
       customer, status, total
FROM lake."cdcell.shop.shop".orders
ORDER BY __ingested_at DESC, __cell_id, __epoch DESC, __txid DESC
LIMIT 15;

.print 'Silver: changes by operation'
SELECT __op, count(*) AS changes
FROM lake."cdcell.shop.shop".orders
GROUP BY __op ORDER BY __op;

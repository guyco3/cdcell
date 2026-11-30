-- Freshness: how far behind the Durable Objects the lake is. __ts is when
-- celld captured the change, __ingested_at when cdcell's batch planned it.
.print 'Freshness: orders change log'
SELECT count(*) AS changes,
       count(DISTINCT __cell_id) AS shops,
       max(__ts) AS newest_change,
       max(__ingested_at) AS newest_batch,
       round(epoch(now()) - epoch(max(__ts)), 1) AS seconds_behind
FROM lake."cdcell.shop.shop".orders;

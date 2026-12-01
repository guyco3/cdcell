-- Gold, SCD type 1: current state. The latest version of each key, where the
-- key is (__cell_id, __key) (every shop has an order 1) and "latest" is by
-- (__epoch, __txid), never by timestamps. A key whose latest row is a delete
-- does not exist. docs/consumer-guide.md, "Current state (type 1)".
CREATE OR REPLACE TEMP VIEW orders_current AS
SELECT __cell_id, __key, id, customer, status, total, updated_at, __epoch, __txid
FROM lake."cdcell.shop.shop".orders
QUALIFY row_number() OVER (PARTITION BY __cell_id, __key
                           ORDER BY __epoch DESC, __txid DESC) = 1
    AND __op <> 'd';

.print 'Gold (SCD1): current orders per shop, by status'
SELECT left(__cell_id, 13) AS shop_cell, count(*) AS orders,
       count(*) FILTER (status = 'new') AS new,
       count(*) FILTER (status IN ('paid', 'packed', 'shipped')) AS in_flight,
       count(*) FILTER (status IN ('delivered', 'refunded')) AS done,
       round(sum(total), 2) AS total
FROM orders_current
GROUP BY ALL ORDER BY orders DESC;

.print 'Gold (SCD1): 10 current orders'
SELECT left(__cell_id, 13) AS shop_cell, id, customer, status, total,
       make_timestamp(updated_at * 1000) AS updated_at
FROM orders_current
ORDER BY updated_at DESC LIMIT 10;

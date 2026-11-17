import itertools
import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)
sales = ['store_sale','catalog_sale','web_sale']
returns = ['store_return','catalog_return','web_return']

def channel(event_type):
    return event_type.split('_')[0]

def keys_for(left, right):
    keys = ['customer_sk', 'item_sk']
    if channel(left) == channel(right):
        keys.append('order_sk')
    return keys

prefix = """
WITH events AS MATERIALIZED (
    SELECT 'store_sale' AS event_type, ss_customer_sk AS customer_sk, ss_sold_date_sk AS date_sk,
           ss_item_sk AS item_sk, ss_ticket_number AS order_sk FROM store_sales
    UNION ALL SELECT 'store_return', sr_customer_sk, sr_returned_date_sk, sr_item_sk, sr_ticket_number FROM store_returns
    UNION ALL SELECT 'catalog_sale', cs_bill_customer_sk, cs_sold_date_sk, cs_item_sk, cs_order_number FROM catalog_sales
    UNION ALL SELECT 'catalog_return', cr_refunded_customer_sk, cr_returned_date_sk, cr_item_sk, cr_order_number FROM catalog_returns
    UNION ALL SELECT 'web_sale', ws_bill_customer_sk, ws_sold_date_sk, ws_item_sk, ws_order_number FROM web_sales
    UNION ALL SELECT 'web_return', wr_refunded_customer_sk, wr_returned_date_sk, wr_item_sk, wr_order_number FROM web_returns
), label_counts AS MATERIALIZED (
    SELECT count(*) FILTER (WHERE habitual_returner = 1) AS positive_count FROM habitual_returner_labels
)
"""

candidate_names = []
chain_queries = []
for groups in ((sales, returns, sales, returns), (returns, sales, returns, sales)):
    for event_types in itertools.product(*groups):
        key_groups = [keys_for(event_types[index], event_types[index + 1]) for index in range(3)]
        for join_keys in itertools.product(*key_groups):
            candidate_names.append('>'.join(event_types) + ':' + '>'.join(join_keys))
            chain_queries.append(f"""
                SELECT DISTINCT e1.customer_sk
                FROM events e1
                JOIN events e2 ON e1.{join_keys[0]} = e2.{join_keys[0]} AND e1.date_sk < e2.date_sk
                JOIN events e3 ON e2.{join_keys[1]} = e3.{join_keys[1]} AND e2.date_sk < e3.date_sk
                JOIN events e4 ON e3.{join_keys[2]} = e4.{join_keys[2]} AND e3.date_sk < e4.date_sk
                WHERE e1.event_type = '{event_types[0]}' AND e2.event_type = '{event_types[1]}'
                  AND e3.event_type = '{event_types[2]}' AND e4.event_type = '{event_types[3]}'
                  AND e1.{join_keys[0]} IS NOT NULL AND e2.{join_keys[1]} IS NOT NULL
                  AND e3.{join_keys[2]} IS NOT NULL
            """)

candidate_map = dict(zip(candidate_names, chain_queries))

template = """
SELECT '{candidate}' AS candidate,
       count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / max(lc.positive_count) AS coverage,
       avg(l.habitual_returner)::DOUBLE AS purity,
       count(*) AS matched_count
FROM ({chain_query}) m
JOIN habitual_returner_labels l USING (customer_sk)
CROSS JOIN label_counts lc
"""

con.loop(
    template,
    prefix=prefix,
    candidate=candidate_names,
    chain_query=chain_queries,
    where=lambda candidate, chain_query: candidate_map[candidate] == chain_query,
    top_k=0.008,
    order_by=[('coverage','desc'),('purity','desc')],
)

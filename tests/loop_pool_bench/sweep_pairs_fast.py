import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)

# Standardized column -> original physical column, by activity/date role.
specs = [
 ('store_sales','sold','ss_sold_date_sk','ss_customer_sk',None,'ss_item_sk','ss_ticket_number','ss_cdemo_sk',None,'ss_hdemo_sk',None,'ss_addr_sk',None,'ss_store_sk',None,None,None,'ss_promo_sk',None,'ss_sold_time_sk',None),
 ('store_returns','returned','sr_returned_date_sk','sr_customer_sk',None,'sr_item_sk','sr_ticket_number','sr_cdemo_sk',None,'sr_hdemo_sk',None,'sr_addr_sk',None,'sr_store_sk',None,None,None,None,'sr_reason_sk','sr_return_time_sk',None),
 ('catalog_sales','sold','cs_sold_date_sk','cs_bill_customer_sk','cs_ship_customer_sk','cs_item_sk','cs_order_number','cs_bill_cdemo_sk','cs_ship_cdemo_sk','cs_bill_hdemo_sk','cs_ship_hdemo_sk','cs_bill_addr_sk','cs_ship_addr_sk','cs_call_center_sk','cs_catalog_page_sk','cs_ship_mode_sk','cs_warehouse_sk','cs_promo_sk',None,'cs_sold_time_sk',None),
 ('catalog_sales','shipped','cs_ship_date_sk','cs_bill_customer_sk','cs_ship_customer_sk','cs_item_sk','cs_order_number','cs_bill_cdemo_sk','cs_ship_cdemo_sk','cs_bill_hdemo_sk','cs_ship_hdemo_sk','cs_bill_addr_sk','cs_ship_addr_sk','cs_call_center_sk','cs_catalog_page_sk','cs_ship_mode_sk','cs_warehouse_sk','cs_promo_sk',None,'cs_sold_time_sk',None),
 ('catalog_returns','returned','cr_returned_date_sk','cr_returning_customer_sk','cr_refunded_customer_sk','cr_item_sk','cr_order_number','cr_returning_cdemo_sk','cr_refunded_cdemo_sk','cr_returning_hdemo_sk','cr_refunded_hdemo_sk','cr_returning_addr_sk','cr_refunded_addr_sk','cr_call_center_sk','cr_catalog_page_sk','cr_ship_mode_sk','cr_warehouse_sk',None,'cr_reason_sk','cr_returned_time_sk',None),
 ('web_sales','sold','ws_sold_date_sk','ws_bill_customer_sk','ws_ship_customer_sk','ws_item_sk','ws_order_number','ws_bill_cdemo_sk','ws_ship_cdemo_sk','ws_bill_hdemo_sk','ws_ship_hdemo_sk','ws_bill_addr_sk','ws_ship_addr_sk',None,'ws_web_page_sk','ws_ship_mode_sk','ws_warehouse_sk','ws_promo_sk',None,'ws_sold_time_sk','ws_web_site_sk'),
 ('web_sales','shipped','ws_ship_date_sk','ws_bill_customer_sk','ws_ship_customer_sk','ws_item_sk','ws_order_number','ws_bill_cdemo_sk','ws_ship_cdemo_sk','ws_bill_hdemo_sk','ws_ship_hdemo_sk','ws_bill_addr_sk','ws_ship_addr_sk',None,'ws_web_page_sk','ws_ship_mode_sk','ws_warehouse_sk','ws_promo_sk',None,'ws_sold_time_sk','ws_web_site_sk'),
 ('web_returns','returned','wr_returned_date_sk','wr_returning_customer_sk','wr_refunded_customer_sk','wr_item_sk','wr_order_number','wr_returning_cdemo_sk','wr_refunded_cdemo_sk','wr_returning_hdemo_sk','wr_refunded_hdemo_sk','wr_returning_addr_sk','wr_refunded_addr_sk',None,'wr_web_page_sk',None,None,None,'wr_reason_sk','wr_returned_time_sk',None),
]
std_cols = ['customer_primary','customer_alt','item_sk','transaction_sk','cdemo_primary','cdemo_alt','hdemo_primary','hdemo_alt','address_primary','address_alt','location_sk','page_sk','ship_mode_sk','warehouse_sk','promo_sk','reason_sk','time_sk','site_sk']

def expr(column):
    return column if column else 'NULL::INTEGER'

parts = []
for spec in specs:
    table, date_kind, date_col, *values = spec
    projections = ', '.join(f'{expr(value)} AS {name}' for name, value in zip(std_cols, values))
    parts.append(f"SELECT '{table}' AS activity, '{date_kind}' AS date_kind, {date_col} AS date_sk, {projections} FROM {table} WHERE {date_col} IS NOT NULL")

events_cte = '\nUNION ALL\n'.join(parts)
prefix = f"WITH events AS ({events_cte}), label_stats AS (SELECT count(*) FILTER (WHERE habitual_returner=1) AS positives FROM habitual_returner_labels)"

candidates = []
for left in specs:
    left_table, left_date_kind = left[0], left[1]
    left_available = {name: original for name, original in zip(std_cols, left[3:]) if original}
    for right in specs:
        right_table, right_date_kind = right[0], right[1]
        right_available = {name: original for name, original in zip(std_cols, right[3:]) if original}
        for conceptual in ['customer','item','transaction','cdemo','hdemo','address','location','page','ship_mode','warehouse','promo','reason','time','site']:
            left_keys = [key for key in left_available if key == conceptual + '_sk' or key.startswith(conceptual + '_')]
            right_keys = [key for key in right_available if key == conceptual + '_sk' or key.startswith(conceptual + '_')]
            for left_key in left_keys:
                for right_key in right_keys:
                    for customer_key in [key for key in left_available if key.startswith('customer_')]:
                        physical_left_key = left_available[left_key]
                        physical_right_key = right_available[right_key]
                        physical_customer = left_available[customer_key]
                        name = (f'{left_table}.{left[2]}->{right_table}.{right[2]} '
                                f'by {conceptual}:{physical_left_key}={physical_right_key}; customer={physical_customer}')
                        candidates.append(f"""
SELECT '{name}' AS candidate, e1.{customer_key} AS customer_sk
FROM events e1
JOIN events e2
  ON e1.{left_key} = e2.{right_key}
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = '{left_table}' AND e1.date_kind = '{left_date_kind}'
  AND e2.activity = '{right_table}' AND e2.date_kind = '{right_date_kind}'
  AND e1.{customer_key} IS NOT NULL AND e1.{left_key} IS NOT NULL
""")

result = con.loop(
    """
    SELECT any_value(candidate) AS candidate,
           count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / ls.positives AS coverage,
           coalesce(avg(l.habitual_returner)::DOUBLE, 0.0) AS purity,
           least(count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / ls.positives,
                 coalesce(avg(l.habitual_returner)::DOUBLE, 0.0)) AS score,
           count(*) AS matched
    FROM (SELECT DISTINCT candidate, customer_sk FROM ({candidate_sql})) m
    CROSS JOIN label_stats ls
    JOIN habitual_returner_labels l USING (customer_sk)
    GROUP BY ls.positives
    """,
    prefix=prefix,
    candidate_sql=candidates,
    top_k=0.02,
    order_by=[('score','desc'),('coverage','desc'),('purity','desc')],
)
result.to_csv('pair_results.csv', index=False)

import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='8GB', threads=4)
meta = {
 'store_sales': {'date':'ss_sold_date_sk','customer':['ss_customer_sk'],'item':['ss_item_sk'],'order':['ss_ticket_number'],'cdemo':['ss_cdemo_sk'],'hdemo':['ss_hdemo_sk'],'addr':['ss_addr_sk'],'time':['ss_sold_time_sk'],'channel':['ss_store_sk']},
 'store_returns': {'date':'sr_returned_date_sk','customer':['sr_customer_sk'],'item':['sr_item_sk'],'order':['sr_ticket_number'],'cdemo':['sr_cdemo_sk'],'hdemo':['sr_hdemo_sk'],'addr':['sr_addr_sk'],'time':['sr_return_time_sk'],'channel':['sr_store_sk']},
 'catalog_sales': {'date':'cs_sold_date_sk','customer':['cs_bill_customer_sk','cs_ship_customer_sk'],'item':['cs_item_sk'],'order':['cs_order_number'],'cdemo':['cs_bill_cdemo_sk','cs_ship_cdemo_sk'],'hdemo':['cs_bill_hdemo_sk','cs_ship_hdemo_sk'],'addr':['cs_bill_addr_sk','cs_ship_addr_sk'],'time':['cs_sold_time_sk'],'channel':['cs_catalog_page_sk'],'ship_mode':['cs_ship_mode_sk'],'warehouse':['cs_warehouse_sk']},
 'catalog_returns': {'date':'cr_returned_date_sk','customer':['cr_refunded_customer_sk','cr_returning_customer_sk'],'item':['cr_item_sk'],'order':['cr_order_number'],'cdemo':['cr_refunded_cdemo_sk','cr_returning_cdemo_sk'],'hdemo':['cr_refunded_hdemo_sk','cr_returning_hdemo_sk'],'addr':['cr_refunded_addr_sk','cr_returning_addr_sk'],'time':['cr_returned_time_sk'],'channel':['cr_catalog_page_sk'],'ship_mode':['cr_ship_mode_sk'],'warehouse':['cr_warehouse_sk']},
 'web_sales': {'date':'ws_sold_date_sk','customer':['ws_bill_customer_sk','ws_ship_customer_sk'],'item':['ws_item_sk'],'order':['ws_order_number'],'cdemo':['ws_bill_cdemo_sk','ws_ship_cdemo_sk'],'hdemo':['ws_bill_hdemo_sk','ws_ship_hdemo_sk'],'addr':['ws_bill_addr_sk','ws_ship_addr_sk'],'time':['ws_sold_time_sk'],'channel':['ws_web_page_sk'],'ship_mode':['ws_ship_mode_sk'],'warehouse':['ws_warehouse_sk']},
 'web_returns': {'date':'wr_returned_date_sk','customer':['wr_refunded_customer_sk','wr_returning_customer_sk'],'item':['wr_item_sk'],'order':['wr_order_number'],'cdemo':['wr_refunded_cdemo_sk','wr_returning_cdemo_sk'],'hdemo':['wr_refunded_hdemo_sk','wr_returning_hdemo_sk'],'addr':['wr_refunded_addr_sk','wr_returning_addr_sk'],'time':['wr_returned_time_sk'],'channel':['wr_web_page_sk']},
}

names=[]
queries=[]
for first_table, first in meta.items():
  for second_table, second in meta.items():
    semantic_groups = set(first) & set(second) - {'date'}
    if first_table.split('_')[0] != second_table.split('_')[0]:
      semantic_groups.discard('channel')
      semantic_groups.discard('order')
    for semantic in semantic_groups:
      for first_key in first[semantic]:
        for second_key in second[semantic]:
          for output_customer in first['customer']:
            name=f'{first_table}.{output_customer}>{second_table}:{first_key}={second_key}'
            query=f"""SELECT DISTINCT e1.{output_customer} AS customer_sk
                      FROM {first_table} e1 JOIN {second_table} e2
                        ON e1.{first_key}=e2.{second_key}
                       AND e1.{first['date']} < e2.{second['date']}
                      WHERE e1.{output_customer} IS NOT NULL AND e1.{first_key} IS NOT NULL"""
            names.append(name); queries.append(query)
lookup=dict(zip(names,queries))

template="""
WITH matched AS ({chain_query})
SELECT '{candidate}' AS candidate,
 count(*) FILTER (WHERE l.habitual_returner=1)::DOUBLE/max(lc.positive_count) AS coverage,
 avg(l.habitual_returner)::DOUBLE AS purity, count(*) AS matched_count
FROM matched m JOIN habitual_returner_labels l USING(customer_sk)
CROSS JOIN label_counts lc
"""
con.loop(template,
 prefix="WITH label_counts AS MATERIALIZED (SELECT count(*) FILTER (WHERE habitual_returner=1) AS positive_count FROM habitual_returner_labels)",
 candidate=names, chain_query=queries,
 where=lambda candidate,chain_query: lookup[candidate]==chain_query,
 top_k=0.025, order_by=[('coverage','desc'),('purity','desc')])

import duckdb

con=duckdb.connect('db.duckdb',read_only=True,memory_limit='8GB',threads=4)
meta={
 'store_sales': {'date':'ss_sold_date_sk','customer':['ss_customer_sk'],'item':['ss_item_sk'],'order':['ss_ticket_number'],'cdemo':['ss_cdemo_sk'],'hdemo':['ss_hdemo_sk'],'addr':['ss_addr_sk'],'time':['ss_sold_time_sk'],'channel':['ss_store_sk']},
 'store_returns': {'date':'sr_returned_date_sk','customer':['sr_customer_sk'],'item':['sr_item_sk'],'order':['sr_ticket_number'],'cdemo':['sr_cdemo_sk'],'hdemo':['sr_hdemo_sk'],'addr':['sr_addr_sk'],'time':['sr_return_time_sk'],'channel':['sr_store_sk']},
 'catalog_sales': {'date':'cs_sold_date_sk','customer':['cs_bill_customer_sk','cs_ship_customer_sk'],'item':['cs_item_sk'],'order':['cs_order_number'],'cdemo':['cs_bill_cdemo_sk','cs_ship_cdemo_sk'],'hdemo':['cs_bill_hdemo_sk','cs_ship_hdemo_sk'],'addr':['cs_bill_addr_sk','cs_ship_addr_sk'],'time':['cs_sold_time_sk'],'channel':['cs_catalog_page_sk'],'ship_mode':['cs_ship_mode_sk'],'warehouse':['cs_warehouse_sk']},
 'catalog_returns': {'date':'cr_returned_date_sk','customer':['cr_refunded_customer_sk','cr_returning_customer_sk'],'item':['cr_item_sk'],'order':['cr_order_number'],'cdemo':['cr_refunded_cdemo_sk','cr_returning_cdemo_sk'],'hdemo':['cr_refunded_hdemo_sk','cr_returning_hdemo_sk'],'addr':['cr_refunded_addr_sk','cr_returning_addr_sk'],'time':['cr_returned_time_sk'],'channel':['cr_catalog_page_sk'],'ship_mode':['cr_ship_mode_sk'],'warehouse':['cr_warehouse_sk']},
 'web_sales': {'date':'ws_sold_date_sk','customer':['ws_bill_customer_sk','ws_ship_customer_sk'],'item':['ws_item_sk'],'order':['ws_order_number'],'cdemo':['ws_bill_cdemo_sk','ws_ship_cdemo_sk'],'hdemo':['ws_bill_hdemo_sk','ws_ship_hdemo_sk'],'addr':['ws_bill_addr_sk','ws_ship_addr_sk'],'time':['ws_sold_time_sk'],'channel':['ws_web_page_sk'],'ship_mode':['ws_ship_mode_sk'],'warehouse':['ws_warehouse_sk']},
 'web_returns': {'date':'wr_returned_date_sk','customer':['wr_refunded_customer_sk','wr_returning_customer_sk'],'item':['wr_item_sk'],'order':['wr_order_number'],'cdemo':['wr_refunded_cdemo_sk','wr_returning_cdemo_sk'],'hdemo':['wr_refunded_hdemo_sk','wr_returning_hdemo_sk'],'addr':['wr_refunded_addr_sk','wr_returning_addr_sk'],'time':['wr_returned_time_sk'],'channel':['wr_web_page_sk']},
}
names=[]; queries=[]
# Core: store return -> catalog sale by either bill/ship customer; catalog sale -> catalog return by order.
for cs_customer in meta['catalog_sales']['customer']:
  for table, event in meta.items():
    # Extend right from catalog return.
    for semantic in (set(meta['catalog_returns']) & set(event)) - {'date'}:
      if table.split('_')[0] != 'catalog':
        if semantic in {'channel','order'}: continue
      for left_key in meta['catalog_returns'][semantic]:
        for right_key in event[semantic]:
          name=f"right:{cs_customer}:{table}:{left_key}={right_key}"
          query=f"""SELECT DISTINCT e1.sr_customer_sk AS customer_sk
            FROM store_returns e1
            JOIN catalog_sales e2 ON e1.sr_customer_sk=e2.{cs_customer} AND e1.sr_returned_date_sk<e2.cs_sold_date_sk
            JOIN catalog_returns e3 ON e2.cs_order_number=e3.cr_order_number AND e2.cs_sold_date_sk<e3.cr_returned_date_sk
            JOIN {table} e4 ON e3.{left_key}=e4.{right_key} AND e3.cr_returned_date_sk<e4.{event['date']}
            WHERE e1.sr_customer_sk IS NOT NULL AND e3.{left_key} IS NOT NULL"""
          names.append(name); queries.append(query)
    # Extend left into store return.
    for semantic in (set(event) & set(meta['store_returns'])) - {'date'}:
      if table.split('_')[0] != 'store':
        if semantic in {'channel','order'}: continue
      for left_key in event[semantic]:
        for right_key in meta['store_returns'][semantic]:
          for output_customer in event['customer']:
            name=f"left:{cs_customer}:{table}.{output_customer}:{left_key}={right_key}"
            query=f"""SELECT DISTINCT e0.{output_customer} AS customer_sk
              FROM {table} e0
              JOIN store_returns e1 ON e0.{left_key}=e1.{right_key} AND e0.{event['date']}<e1.sr_returned_date_sk
              JOIN catalog_sales e2 ON e1.sr_customer_sk=e2.{cs_customer} AND e1.sr_returned_date_sk<e2.cs_sold_date_sk
              JOIN catalog_returns e3 ON e2.cs_order_number=e3.cr_order_number AND e2.cs_sold_date_sk<e3.cr_returned_date_sk
              WHERE e0.{output_customer} IS NOT NULL AND e0.{left_key} IS NOT NULL"""
            names.append(name); queries.append(query)
lookup=dict(zip(names,queries))
template="""WITH matched AS ({chain_query})
SELECT '{candidate}' candidate,
 count(*) FILTER(WHERE l.habitual_returner=1)::DOUBLE/max(lc.positive_count) coverage,
 avg(l.habitual_returner)::DOUBLE purity, count(*) matched_count
FROM matched m JOIN habitual_returner_labels l USING(customer_sk) CROSS JOIN label_counts lc"""
con.loop(template,
 prefix="WITH label_counts AS MATERIALIZED (SELECT count(*) FILTER(WHERE habitual_returner=1) positive_count FROM habitual_returner_labels)",
 candidate=names,chain_query=queries,where=lambda candidate,chain_query:lookup[candidate]==chain_query,
 top_k=0.05,order_by=[('coverage','desc'),('purity','desc')])

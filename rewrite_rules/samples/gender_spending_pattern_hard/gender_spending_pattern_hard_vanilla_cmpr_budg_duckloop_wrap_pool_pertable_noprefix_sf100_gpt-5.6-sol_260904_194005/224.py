import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
c = [
    ("quantity", "quantity>=51"),
    ("wholesale", "wholesale_cost>=51"),
    ("list", "list_price>=85"),
    ("sales", "sales_price>=33"),
    ("discount", "ext_discount_amt>0"),
    ("coupon", "coupon_amt>0"),
    ("tax", "ext_tax>=32"),
    ("profit", "net_profit>=0"),
    ("profit", "net_profit>=500"),
    ("ship_cost", "ext_ship_cost>0"),
    ("ship_cost", "ext_ship_cost>=500"),
    ("channel", "channel='store'"),
    ("channel", "channel='web'"),
]
expr = [x[1] for x in c]
base = {e: n for n, e in c}
con.loop(
    """
WITH all_sales AS (
 SELECT ss_net_paid net_paid,cd_gender gender,'store' channel,ss_quantity quantity,ss_wholesale_cost wholesale_cost,ss_list_price list_price,ss_sales_price sales_price,ss_ext_discount_amt ext_discount_amt,ss_coupon_amt coupon_amt,ss_ext_tax ext_tax,ss_net_profit net_profit,0::DECIMAL(7,2) ext_ship_cost FROM store_sales JOIN customer_demographics ON cd_demo_sk=ss_cdemo_sk WHERE ss_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL SELECT cs_net_paid,cd_gender,'catalog',cs_quantity,cs_wholesale_cost,cs_list_price,cs_sales_price,cs_ext_discount_amt,cs_coupon_amt,cs_ext_tax,cs_net_profit,cs_ext_ship_cost FROM catalog_sales JOIN customer_demographics ON cd_demo_sk=cs_bill_cdemo_sk WHERE cs_net_paid IS NOT NULL AND cd_gender IN ('F','M')
 UNION ALL SELECT ws_net_paid,cd_gender,'web',ws_quantity,ws_wholesale_cost,ws_list_price,ws_sales_price,ws_ext_discount_amt,ws_coupon_amt,ws_ext_tax,ws_net_profit,ws_ext_ship_cost FROM web_sales JOIN customer_demographics ON cd_demo_sk=ws_bill_cdemo_sk WHERE ws_net_paid IS NOT NULL AND cd_gender IN ('F','M')
),dist AS (SELECT CAST(({a})AS INTEGER)a,CAST(({b})AS INTEGER)b,CAST(({c})AS INTEGER)c,100.0*SUM(net_paid)FILTER(WHERE gender='F')/SUM(SUM(net_paid)FILTER(WHERE gender='F'))OVER() f_pct,100.0*SUM(net_paid)FILTER(WHERE gender='M')/SUM(SUM(net_paid)FILTER(WHERE gender='M'))OVER() m_pct FROM all_sales GROUP BY a,b,c)
SELECT AVG(ABS(f_pct-m_pct))avg_diff,MIN(LEAST(f_pct,m_pct))min_gender_group_pct,COUNT(*)group_count FROM dist
""",
    a=expr,
    b=expr,
    c=expr,
    where=lambda a, b, c: base[a] != base[b]
    and base[a] != base[c]
    and base[b] != base[c],
    distinct=True,
    order_by=[("avg_diff", "desc")],
)

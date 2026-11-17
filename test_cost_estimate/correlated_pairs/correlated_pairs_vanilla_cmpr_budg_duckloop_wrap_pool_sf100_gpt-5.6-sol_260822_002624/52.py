import duckdb

con = duckdb.connect('db.duckdb', read_only=True, memory_limit='6GB', threads=6)

relations = {
    'pos_outlet': (3, 5), 'pos_campaign': (2, 5), 'mail_campaign': (2, 4),
    'online_campaign': (2, 4), 'pos_cdemo': (4, 5), 'mail_cdemo': (4, 4),
    'online_cdemo': (4, 4), 'pos_hdemo': (2, 5), 'mail_hdemo': (2, 4),
    'online_hdemo': (2, 4), 'mail_support': (3, 4), 'mail_depot': (2, 4),
    'online_depot': (2, 4), 'online_page': (3, 4), 'stock_product': (1, 1),
    'stock_depot': (2, 1), 'pos_location': (1, 5), 'mail_location': (1, 4),
    'online_location': (1, 4),
}
xcols = ['x1', 'x2', 'x3', 'x4']
ycols = ['y1', 'y2', 'y3', 'y4', 'y5']

prefix = """
WITH joined AS (
SELECT 'pos_outlet' relation, o.out_number_employees::DOUBLE x1, o.out_floor_space::DOUBLE x2, o.out_tax_percentage::DOUBLE x3, NULL::DOUBLE x4,
 p.ptx_quantity::DOUBLE y1, p.ptx_wholesale_cost::DOUBLE y2, p.ptx_sales_price::DOUBLE y3, p.ptx_coupon_amt::DOUBLE y4, p.ptx_extended_warranty_months::DOUBLE y5
FROM pos_transaction p JOIN outlet o ON p.ptx_store_sk=o.out_store_sk
UNION ALL SELECT 'pos_campaign', c.cmp_cost::DOUBLE,c.cmp_response_target::DOUBLE,NULL,NULL,p.ptx_quantity::DOUBLE,p.ptx_wholesale_cost::DOUBLE,p.ptx_sales_price::DOUBLE,p.ptx_coupon_amt::DOUBLE,p.ptx_extended_warranty_months::DOUBLE FROM pos_transaction p JOIN campaign c ON p.ptx_promo_sk=c.cmp_promo_sk
UNION ALL SELECT 'mail_campaign', c.cmp_cost::DOUBLE,c.cmp_response_target::DOUBLE,NULL,NULL,m.mor_quantity::DOUBLE,m.mor_wholesale_cost::DOUBLE,m.mor_sales_price::DOUBLE,m.mor_coupon_amt::DOUBLE,NULL FROM mail_order m JOIN campaign c ON m.mor_promo_sk=c.cmp_promo_sk
UNION ALL SELECT 'online_campaign', c.cmp_cost::DOUBLE,c.cmp_response_target::DOUBLE,NULL,NULL,o.onl_quantity::DOUBLE,o.onl_wholesale_cost::DOUBLE,o.onl_sales_price::DOUBLE,o.onl_coupon_amt::DOUBLE,NULL FROM online_order o JOIN campaign c ON o.onl_promo_sk=c.cmp_promo_sk
UNION ALL SELECT 'pos_cdemo',d.prf_purchase_estimate::DOUBLE,d.prf_dep_count::DOUBLE,d.prf_dep_employed_count::DOUBLE,d.prf_dep_college_count::DOUBLE,p.ptx_quantity::DOUBLE,p.ptx_wholesale_cost::DOUBLE,p.ptx_sales_price::DOUBLE,p.ptx_coupon_amt::DOUBLE,p.ptx_extended_warranty_months::DOUBLE FROM pos_transaction p JOIN client_profile d ON p.ptx_cdemo_sk=d.prf_demo_sk
UNION ALL SELECT 'mail_cdemo',d.prf_purchase_estimate::DOUBLE,d.prf_dep_count::DOUBLE,d.prf_dep_employed_count::DOUBLE,d.prf_dep_college_count::DOUBLE,m.mor_quantity::DOUBLE,m.mor_wholesale_cost::DOUBLE,m.mor_sales_price::DOUBLE,m.mor_coupon_amt::DOUBLE,NULL FROM mail_order m JOIN client_profile d ON m.mor_bill_cdemo_sk=d.prf_demo_sk
UNION ALL SELECT 'online_cdemo',d.prf_purchase_estimate::DOUBLE,d.prf_dep_count::DOUBLE,d.prf_dep_employed_count::DOUBLE,d.prf_dep_college_count::DOUBLE,o.onl_quantity::DOUBLE,o.onl_wholesale_cost::DOUBLE,o.onl_sales_price::DOUBLE,o.onl_coupon_amt::DOUBLE,NULL FROM online_order o JOIN client_profile d ON o.onl_bill_cdemo_sk=d.prf_demo_sk
UNION ALL SELECT 'pos_hdemo',h.hh_dep_count::DOUBLE,h.hh_vehicle_count::DOUBLE,NULL,NULL,p.ptx_quantity::DOUBLE,p.ptx_wholesale_cost::DOUBLE,p.ptx_sales_price::DOUBLE,p.ptx_coupon_amt::DOUBLE,p.ptx_extended_warranty_months::DOUBLE FROM pos_transaction p JOIN household_profile h ON p.ptx_hdemo_sk=h.hh_demo_sk
UNION ALL SELECT 'mail_hdemo',h.hh_dep_count::DOUBLE,h.hh_vehicle_count::DOUBLE,NULL,NULL,m.mor_quantity::DOUBLE,m.mor_wholesale_cost::DOUBLE,m.mor_sales_price::DOUBLE,m.mor_coupon_amt::DOUBLE,NULL FROM mail_order m JOIN household_profile h ON m.mor_bill_hdemo_sk=h.hh_demo_sk
UNION ALL SELECT 'online_hdemo',h.hh_dep_count::DOUBLE,h.hh_vehicle_count::DOUBLE,NULL,NULL,o.onl_quantity::DOUBLE,o.onl_wholesale_cost::DOUBLE,o.onl_sales_price::DOUBLE,o.onl_coupon_amt::DOUBLE,NULL FROM online_order o JOIN household_profile h ON o.onl_bill_hdemo_sk=h.hh_demo_sk
UNION ALL SELECT 'mail_support',s.sup_employees::DOUBLE,s.sup_sq_ft::DOUBLE,s.sup_tax_percentage::DOUBLE,NULL,m.mor_quantity::DOUBLE,m.mor_wholesale_cost::DOUBLE,m.mor_sales_price::DOUBLE,m.mor_coupon_amt::DOUBLE,NULL FROM mail_order m JOIN support_center s ON m.mor_call_center_sk=s.sup_call_center_sk
UNION ALL SELECT 'mail_depot',d.dep_warehouse_sq_ft::DOUBLE,d.dep_gmt_offset::DOUBLE,NULL,NULL,m.mor_quantity::DOUBLE,m.mor_wholesale_cost::DOUBLE,m.mor_sales_price::DOUBLE,m.mor_coupon_amt::DOUBLE,NULL FROM mail_order m JOIN depot d ON m.mor_warehouse_sk=d.dep_warehouse_sk
UNION ALL SELECT 'online_depot',d.dep_warehouse_sq_ft::DOUBLE,d.dep_gmt_offset::DOUBLE,NULL,NULL,o.onl_quantity::DOUBLE,o.onl_wholesale_cost::DOUBLE,o.onl_sales_price::DOUBLE,o.onl_coupon_amt::DOUBLE,NULL FROM online_order o JOIN depot d ON o.onl_warehouse_sk=d.dep_warehouse_sk
UNION ALL SELECT 'online_page',w.spg_char_count::DOUBLE,w.spg_image_count::DOUBLE,w.spg_max_ad_count::DOUBLE,NULL,o.onl_quantity::DOUBLE,o.onl_wholesale_cost::DOUBLE,o.onl_sales_price::DOUBLE,o.onl_coupon_amt::DOUBLE,NULL FROM online_order o JOIN site_page w ON o.onl_web_page_sk=w.spg_web_page_sk
UNION ALL SELECT 'stock_product',p.prd_current_price::DOUBLE,NULL,NULL,NULL,s.stk_quantity_on_hand::DOUBLE,NULL,NULL,NULL,NULL FROM stock_level s JOIN product p ON s.stk_item_sk=p.prd_item_sk
UNION ALL SELECT 'stock_depot',d.dep_warehouse_sq_ft::DOUBLE,d.dep_gmt_offset::DOUBLE,NULL,NULL,s.stk_quantity_on_hand::DOUBLE,NULL,NULL,NULL,NULL FROM stock_level s JOIN depot d ON s.stk_warehouse_sk=d.dep_warehouse_sk
UNION ALL SELECT 'pos_location',l.loc_gmt_offset::DOUBLE,NULL,NULL,NULL,p.ptx_quantity::DOUBLE,p.ptx_wholesale_cost::DOUBLE,p.ptx_sales_price::DOUBLE,p.ptx_coupon_amt::DOUBLE,p.ptx_extended_warranty_months::DOUBLE FROM pos_transaction p JOIN client_location l ON p.ptx_addr_sk=l.loc_address_sk
UNION ALL SELECT 'mail_location',l.loc_gmt_offset::DOUBLE,NULL,NULL,NULL,m.mor_quantity::DOUBLE,m.mor_wholesale_cost::DOUBLE,m.mor_sales_price::DOUBLE,m.mor_coupon_amt::DOUBLE,NULL FROM mail_order m JOIN client_location l ON m.mor_bill_addr_sk=l.loc_address_sk
UNION ALL SELECT 'online_location',l.loc_gmt_offset::DOUBLE,NULL,NULL,NULL,o.onl_quantity::DOUBLE,o.onl_wholesale_cost::DOUBLE,o.onl_sales_price::DOUBLE,o.onl_coupon_amt::DOUBLE,NULL FROM online_order o JOIN client_location l ON o.onl_bill_addr_sk=l.loc_address_sk
)
"""

def keep(relation, x, y):
    nx, ny = relations[relation]
    return int(x[1:]) <= nx and int(y[1:]) <= ny

con.loop(
    "SELECT count(*) n_pairs, abs(corr({x},{y})) abs_pearson FROM joined WHERE relation='{relation}' AND {x} IS NOT NULL AND {y} IS NOT NULL",
    prefix=prefix, relation=list(relations), x=xcols, y=ycols, where=keep,
    top_k=0.05, order_by=[('abs_pearson','desc'),('n_pairs','desc')]
)

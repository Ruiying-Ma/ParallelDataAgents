import itertools
import duckdb

prefix = r"""
WITH all_sales AS (
    SELECT cd.cd_gender AS gender, CAST(ss.ss_net_paid AS DOUBLE) AS net_paid,
        'store' AS sales_channel,
        cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound, ib.ib_upper_bound, c.c_birth_year,
        ca.ca_gmt_offset, i.i_current_price, i.i_wholesale_cost,
        p.p_cost, p.p_response_target, d.d_year, d.d_moy, d.d_dom, d.d_dow,
        ss.ss_quantity AS quantity, ss.ss_wholesale_cost AS wholesale_cost,
        ss.ss_list_price AS list_price, ss.ss_sales_price AS sales_price,
        ss.ss_ext_discount_amt AS ext_discount_amt,
        ss.ss_ext_sales_price AS ext_sales_price,
        ss.ss_ext_wholesale_cost AS ext_wholesale_cost,
        ss.ss_ext_list_price AS ext_list_price, ss.ss_ext_tax AS ext_tax,
        ss.ss_coupon_amt AS coupon_amt, ss.ss_net_profit AS net_profit
    FROM store_sales ss
    JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ss.ss_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = ss.ss_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ss.ss_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ss.ss_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ss.ss_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ss.ss_sold_date_sk
    UNION ALL
    SELECT cd.cd_gender, CAST(cs.cs_net_paid AS DOUBLE), 'catalog',
        cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound, ib.ib_upper_bound, c.c_birth_year,
        ca.ca_gmt_offset, i.i_current_price, i.i_wholesale_cost,
        p.p_cost, p.p_response_target, d.d_year, d.d_moy, d.d_dom, d.d_dow,
        cs.cs_quantity, cs.cs_wholesale_cost, cs.cs_list_price, cs.cs_sales_price,
        cs.cs_ext_discount_amt, cs.cs_ext_sales_price, cs.cs_ext_wholesale_cost,
        cs.cs_ext_list_price, cs.cs_ext_tax, cs.cs_coupon_amt, cs.cs_net_profit
    FROM catalog_sales cs
    JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = cs.cs_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = cs.cs_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = cs.cs_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = cs.cs_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = cs.cs_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = cs.cs_sold_date_sk
    UNION ALL
    SELECT cd.cd_gender, CAST(ws.ws_net_paid AS DOUBLE), 'web',
        cd.cd_purchase_estimate, cd.cd_dep_count, cd.cd_dep_employed_count,
        cd.cd_dep_college_count, hd.hd_dep_count, hd.hd_vehicle_count,
        ib.ib_lower_bound, ib.ib_upper_bound, c.c_birth_year,
        ca.ca_gmt_offset, i.i_current_price, i.i_wholesale_cost,
        p.p_cost, p.p_response_target, d.d_year, d.d_moy, d.d_dom, d.d_dow,
        ws.ws_quantity, ws.ws_wholesale_cost, ws.ws_list_price, ws.ws_sales_price,
        ws.ws_ext_discount_amt, ws.ws_ext_sales_price, ws.ws_ext_wholesale_cost,
        ws.ws_ext_list_price, ws.ws_ext_tax, ws.ws_coupon_amt, ws.ws_net_profit
    FROM web_sales ws
    JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
    LEFT JOIN household_demographics hd ON hd.hd_demo_sk = ws.ws_bill_hdemo_sk
    LEFT JOIN income_band ib ON ib.ib_income_band_sk = hd.hd_income_band_sk
    LEFT JOIN customer c ON c.c_customer_sk = ws.ws_bill_customer_sk
    LEFT JOIN customer_address ca ON ca.ca_address_sk = ws.ws_bill_addr_sk
    LEFT JOIN item i ON i.i_item_sk = ws.ws_item_sk
    LEFT JOIN promotion p ON p.p_promo_sk = ws.ws_promo_sk
    LEFT JOIN date_dim d ON d.d_date_sk = ws.ws_sold_date_sk
), stats AS (
    SELECT
        median(cd_purchase_estimate) m_cd_purchase_estimate,
        median(cd_dep_count) m_cd_dep_count,
        median(cd_dep_employed_count) m_cd_dep_employed_count,
        median(cd_dep_college_count) m_cd_dep_college_count,
        median(hd_dep_count) m_hd_dep_count,
        median(hd_vehicle_count) m_hd_vehicle_count,
        median(ib_lower_bound) m_ib_lower_bound,
        median(c_birth_year) m_c_birth_year,
        median(ca_gmt_offset) m_ca_gmt_offset,
        median(i_current_price) m_i_current_price,
        median(i_wholesale_cost) m_i_wholesale_cost,
        median(p_cost) m_p_cost,
        median(p_response_target) m_p_response_target,
        median(d_year) m_d_year, median(d_moy) m_d_moy,
        median(d_dom) m_d_dom, median(d_dow) m_d_dow,
        median(quantity) m_quantity, median(wholesale_cost) m_wholesale_cost,
        median(list_price) m_list_price, median(sales_price) m_sales_price,
        median(ext_discount_amt) m_ext_discount_amt,
        median(ext_sales_price) m_ext_sales_price,
        median(ext_wholesale_cost) m_ext_wholesale_cost,
        median(ext_list_price) m_ext_list_price, median(ext_tax) m_ext_tax,
        median(coupon_amt) m_coupon_amt, median(net_profit) m_net_profit
    FROM all_sales
)
"""

columns = [
    "cd_purchase_estimate", "cd_dep_count", "cd_dep_employed_count",
    "cd_dep_college_count", "hd_dep_count", "hd_vehicle_count",
    "ib_lower_bound", "c_birth_year", "ca_gmt_offset", "i_current_price",
    "i_wholesale_cost", "p_cost", "p_response_target", "d_year", "d_moy",
    "d_dom", "d_dow", "quantity", "wholesale_cost", "list_price",
    "sales_price", "ext_discount_amt", "ext_sales_price",
    "ext_wholesale_cost", "ext_list_price", "ext_tax", "coupon_amt",
    "net_profit",
]
attrs = {
    name: f"CASE WHEN {name} >= m_{name} THEN 1 ELSE 0 END"
    for name in columns
}
attrs["channel_store"] = "CASE WHEN sales_channel = 'store' THEN 1 ELSE 0 END"

combos = []
for trio in itertools.combinations(attrs.items(), 3):
    names = " + ".join(name for name, _ in trio)
    expressions = [expression for _, expression in trio]
    combos.append(f"{expressions[0]} AS attr1, {expressions[1]} AS attr2, {expressions[2]} AS attr3 /* {names} */")

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
con.loop(
    r"""
    WITH grouped AS (
        SELECT {combo}, gender, SUM(net_paid) AS spend
        FROM all_sales CROSS JOIN stats
        WHERE gender IN ('F', 'M')
        GROUP BY attr1, attr2, attr3, gender
    ), totals AS (
        SELECT gender, SUM(spend) AS total_spend FROM grouped GROUP BY gender
    ), cells AS (
        SELECT attr1, attr2, attr3,
            100.0 * COALESCE(MAX(spend) FILTER (WHERE gender = 'F'), 0)
                / MAX(total_spend) FILTER (WHERE gender = 'F') AS f_pct,
            100.0 * COALESCE(MAX(spend) FILTER (WHERE gender = 'M'), 0)
                / MAX(total_spend) FILTER (WHERE gender = 'M') AS m_pct
        FROM grouped JOIN totals USING (gender)
        GROUP BY attr1, attr2, attr3
    )
    SELECT CASE WHEN COUNT(*) = 8 THEN AVG(ABS(f_pct - m_pct)) ELSE -1 END AS avg_diff,
        COUNT(*) AS n_groups
    FROM cells
    """,
    prefix=prefix, combo=combos, top_k=0.004,
    order_by=[("avg_diff", "desc"), ("n_groups", "desc")],
)

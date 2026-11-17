import ast
import itertools
from pathlib import Path
import duckdb

module = ast.parse(Path("sweep_single.py").read_text())
values = {}
for node in module.body:
    if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
        if node.targets[0].id in {"prefix"}:
            values[node.targets[0].id] = ast.literal_eval(node.value)
prefix = values["prefix"]

attrs = {
    "channel_store": "CASE WHEN sales_channel = 'store' THEN 1 ELSE 0 END",
    "married": "CASE WHEN cd_marital_status = 'M' THEN 1 ELSE 0 END",
    "higher_education": "CASE WHEN cd_education_status IN ('4 yr Degree','Advanced Degree') THEN 1 ELSE 0 END",
    "risky_credit": "CASE WHEN cd_credit_rating IN ('High Risk','Unknown') THEN 1 ELSE 0 END",
    "many_dependents": "CASE WHEN cd_dep_count >= 3 THEN 1 ELSE 0 END",
    "employed_dependents": "CASE WHEN cd_dep_employed_count > 0 THEN 1 ELSE 0 END",
    "college_dependents": "CASE WHEN cd_dep_college_count > 0 THEN 1 ELSE 0 END",
    "high_buy_potential": "CASE WHEN hd_buy_potential IN ('5001-10000','10001-50000','50001-100000','100001-500000','500001-1000000','1000000+') THEN 1 ELSE 0 END",
    "household_dependents": "CASE WHEN hd_dep_count > 0 THEN 1 ELSE 0 END",
    "many_vehicles": "CASE WHEN hd_vehicle_count >= 3 THEN 1 ELSE 0 END",
    "preferred_customer": "CASE WHEN c_preferred_cust_flag = 'Y' THEN 1 ELSE 0 END",
    "spring_summer_birth": "CASE WHEN c_birth_month BETWEEN 4 AND 9 THEN 1 ELSE 0 END",
    "us_born": "CASE WHEN c_birth_country = 'UNITED STATES' THEN 1 ELSE 0 END",
    "single_family": "CASE WHEN ca_location_type = 'single family' THEN 1 ELSE 0 END",
    "central_west": "CASE WHEN ca_gmt_offset <= -6 THEN 1 ELSE 0 END",
    "male_sports_tech_category": "CASE WHEN i_category IN ('Men','Sports','Electronics') THEN 1 ELSE 0 END",
    "small_medium_size": "CASE WHEN i_size IN ('small','medium') THEN 1 ELSE 0 END",
    "each_box_units": "CASE WHEN i_units IN ('Each','Box') THEN 1 ELSE 0 END",
    "boxed_container": "CASE WHEN i_container IN ('box','case','carton') THEN 1 ELSE 0 END",
    "active_discount": "CASE WHEN p_discount_active = 'Y' THEN 1 ELSE 0 END",
    "email_promotion": "CASE WHEN p_channel_email = 'Y' THEN 1 ELSE 0 END",
    "weekend": "CASE WHEN d_weekend = 'Y' THEN 1 ELSE 0 END",
    "holiday": "CASE WHEN d_holiday = 'Y' THEN 1 ELSE 0 END",
    "holiday_season": "CASE WHEN d_moy IN (11,12) THEN 1 ELSE 0 END",
}

combos = []
for trio in itertools.combinations(attrs.items(), 3):
    names = " + ".join(name for name, _ in trio)
    expressions = [expression for _, expression in trio]
    combos.append(
        f"{expressions[0]} AS attr1, {expressions[1]} AS attr2, {expressions[2]} AS attr3 /* {names} */"
    )

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)
con.loop(
    r"""
    WITH grouped AS (
        SELECT {combo}, gender, SUM(net_paid) AS spend
        FROM all_sales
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
    SELECT CASE WHEN COUNT(*) = 8 THEN AVG(ABS(f_pct - m_pct)) ELSE -1 END AS avg_diff, COUNT(*) AS n_groups
    FROM cells
    """,
    prefix=prefix,
    combo=combos,
    top_k=0.005,
    order_by=[("avg_diff", "desc"), ("n_groups", "desc")],
)

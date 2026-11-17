import duckdb

con = duckdb.connect("db.duckdb", read_only=True, memory_limit="6GB", threads=6)

candidates = [
    ("quantity", "quantity >= 26"),
    ("quantity", "quantity >= 51"),
    ("quantity", "quantity >= 76"),
    ("wholesale", "wholesale_cost >= 26"),
    ("wholesale", "wholesale_cost >= 51"),
    ("wholesale", "wholesale_cost >= 76"),
    ("list", "list_price >= 43"),
    ("list", "list_price >= 85"),
    ("list", "list_price >= 132"),
    ("sales", "sales_price >= 12"),
    ("sales", "sales_price >= 33"),
    ("sales", "sales_price >= 68"),
    ("discount", "ext_discount_amt > 0"),
    ("discount", "ext_discount_amt >= 538"),
    ("discount", "ext_discount_amt >= 2322"),
    ("tax", "ext_tax >= 5"),
    ("tax", "ext_tax >= 32"),
    ("tax", "ext_tax >= 112"),
    ("item_price", "i_current_price >= 25"),
    ("item_price", "i_current_price >= 50"),
    ("item_price", "i_current_price >= 75"),
    ("channel", "channel = 'store'"),
    ("channel", "channel = 'web'"),
]
labels = [name + "|||" + expr for name, expr in candidates]


def column(label):
    return label.split("|||", 1)[0]


def expr(label):
    return label.split("|||", 1)[1]


con.loop(
    """
    WITH all_sales AS (
        SELECT ss.ss_net_paid AS net_paid, cd.cd_gender AS gender, 'store' AS channel,
               ss.ss_quantity AS quantity, ss.ss_wholesale_cost AS wholesale_cost,
               ss.ss_list_price AS list_price, ss.ss_sales_price AS sales_price,
               ss.ss_ext_discount_amt AS ext_discount_amt, ss.ss_ext_tax AS ext_tax,
               i.i_current_price
        FROM store_sales ss
        JOIN customer_demographics cd ON cd.cd_demo_sk = ss.ss_cdemo_sk
        JOIN item i ON i.i_item_sk = ss.ss_item_sk
        WHERE ss.ss_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT cs.cs_net_paid, cd.cd_gender, 'catalog', cs.cs_quantity,
               cs.cs_wholesale_cost, cs.cs_list_price, cs.cs_sales_price,
               cs.cs_ext_discount_amt, cs.cs_ext_tax, i.i_current_price
        FROM catalog_sales cs
        JOIN customer_demographics cd ON cd.cd_demo_sk = cs.cs_bill_cdemo_sk
        JOIN item i ON i.i_item_sk = cs.cs_item_sk
        WHERE cs.cs_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
        UNION ALL
        SELECT ws.ws_net_paid, cd.cd_gender, 'web', ws.ws_quantity,
               ws.ws_wholesale_cost, ws.ws_list_price, ws.ws_sales_price,
               ws.ws_ext_discount_amt, ws.ws_ext_tax, i.i_current_price
        FROM web_sales ws
        JOIN customer_demographics cd ON cd.cd_demo_sk = ws.ws_bill_cdemo_sk
        JOIN item i ON i.i_item_sk = ws.ws_item_sk
        WHERE ws.ws_net_paid IS NOT NULL AND cd.cd_gender IN ('F', 'M')
    ), dist AS (
        SELECT CAST(COALESCE(({a}), FALSE) AS INTEGER) AS attr_a,
               CAST(COALESCE(({b}), FALSE) AS INTEGER) AS attr_b,
               CAST(COALESCE(({c}), FALSE) AS INTEGER) AS attr_c,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'F')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'F')) OVER () AS f_pct,
               100.0 * SUM(net_paid) FILTER (WHERE gender = 'M')
                   / SUM(SUM(net_paid) FILTER (WHERE gender = 'M')) OVER () AS m_pct
        FROM all_sales GROUP BY attr_a, attr_b, attr_c
    )
    SELECT CASE WHEN COUNT(*) = 8 THEN AVG(ABS(f_pct - m_pct)) END AS avg_diff,
           MIN(LEAST(f_pct, m_pct)) AS min_gender_group_pct, COUNT(*) AS group_count
    FROM dist
    """.replace("{a}", "{" + "a" + "}")
    .replace("{b}", "{" + "b" + "}")
    .replace("{c}", "{" + "c" + "}"),
    a=[expr(x) for x in labels],
    b=[expr(x) for x in labels],
    c=[expr(x) for x in labels],
    where=lambda a, b, c: next(n for n, e in candidates if e == a)
    != next(n for n, e in candidates if e == b)
    and next(n for n, e in candidates if e == a)
    != next(n for n, e in candidates if e == c)
    and next(n for n, e in candidates if e == b)
    != next(n for n, e in candidates if e == c),
    distinct=True,
    top_k=0.005,
    order_by=[("avg_diff", "desc")],
)

import csv
from pathlib import Path

source = Path('sweep_pairs_fast.py').read_text()
exec(source.split('candidates = []')[0])

full_names = {
    row['candidate'] for row in csv.DictReader(open('pair_results.csv'))
    if row['coverage'] and float(row['coverage']) >= 0.999999
}

pair_metas = []
for left in specs:
    left_table, left_date_kind = left[0], left[1]
    left_available = {name: original for name, original in zip(std_cols, left[3:]) if original}
    for right in specs:
        right_table, right_date_kind = right[0], right[1]
        right_available = {name: original for name, original in zip(std_cols, right[3:]) if original}
        if left_table == right_table or (('sales' in left_table) == ('sales' in right_table)):
            continue
        for conceptual in ['customer','item','transaction','location','page','ship_mode','warehouse','promo','reason','site']:
            left_keys = [key for key in left_available if key == conceptual + '_sk' or key.startswith(conceptual + '_')]
            right_keys = [key for key in right_available if key == conceptual + '_sk' or key.startswith(conceptual + '_')]
            for left_key in left_keys:
                for right_key in right_keys:
                    for customer_key in [key for key in left_available if key.startswith('customer_')]:
                        name = (f'{left_table}.{left[2]}->{right_table}.{right[2]} '
                                f'by {conceptual}:{left_available[left_key]}={right_available[right_key]}; '
                                f'customer={left_available[customer_key]}')
                        if name in full_names and conceptual in {'customer', 'item', 'transaction'}:
                            pair_metas.append((name, left, right, left_key, right_key, customer_key))

prefix_parts = []
for pair_name, left, right, left_key, right_key, customer_key in pair_metas:
    prefix_parts.append(f"""
SELECT DISTINCT 'prefix' AS row_type, '{pair_name}' AS prefix_id,
       e1.{customer_key} AS selected_customer_sk,
       e2.activity, e2.date_kind, e2.date_sk,
       {', '.join('e2.' + col for col in std_cols)}, e1.positives
FROM events_labeled e1
JOIN events_labeled e2
  ON e1.{left_key} = e2.{right_key}
 AND e1.date_sk < e2.date_sk
WHERE e1.activity = '{left[0]}' AND e1.date_kind = '{left[1]}'
  AND e2.activity = '{right[0]}' AND e2.date_kind = '{right[1]}'
  AND e1.{customer_key} IS NOT NULL AND e1.{left_key} IS NOT NULL
""")

prefix_rows = '\nUNION ALL\n'.join(prefix_parts)
null_ints = ', '.join(f'NULL::INTEGER AS {col}' if col == 'selected_customer_sk' else col for col in [])
prefix = f"""WITH events AS ({events_cte}),
label_stats AS (
  SELECT count(*) FILTER (WHERE habitual_returner=1) AS positives
  FROM habitual_returner_labels
),
events_labeled AS (
  SELECT events.*, label_stats.positives
  FROM events CROSS JOIN label_stats
),
prefix_rows AS ({prefix_rows}),
name AS (
  SELECT 'event' AS row_type, NULL::VARCHAR AS prefix_id,
         NULL::INTEGER AS selected_customer_sk,
         activity, date_kind, date_sk, {', '.join(std_cols)}, positives
  FROM events_labeled
  UNION ALL
  SELECT row_type, prefix_id, selected_customer_sk,
         activity, date_kind, date_sk, {', '.join(std_cols)}, positives
  FROM prefix_rows
)"""

candidates = []
for pair_name, left, middle, left_key, middle_key, customer_key in pair_metas:
    middle_available = {name: original for name, original in zip(std_cols, middle[3:]) if original}
    for right in specs:
        right_available = {name: original for name, original in zip(std_cols, right[3:]) if original}
        for conceptual in ['customer','item','transaction','location','page','ship_mode','warehouse','promo','reason','site']:
            middle_keys = [key for key in middle_available if key == conceptual + '_sk' or key.startswith(conceptual + '_')]
            right_keys = [key for key in right_available if key == conceptual + '_sk' or key.startswith(conceptual + '_')]
            for second_key in middle_keys:
                for third_key in right_keys:
                    chain_name = (f'{pair_name} THEN {right[0]}.{right[2]} '
                                  f'by {conceptual}:{middle_available[second_key]}={right_available[third_key]}')
                    candidates.append(f"""
SELECT '{chain_name}' AS candidate, p.selected_customer_sk AS customer_sk, p.positives
FROM name p
JOIN name e3
  ON p.{second_key} = e3.{third_key}
 AND p.date_sk < e3.date_sk
WHERE p.row_type = 'prefix' AND p.prefix_id = '{pair_name}'
  AND e3.row_type = 'event' AND e3.activity = '{right[0]}' AND e3.date_kind = '{right[1]}'
  AND p.{second_key} IS NOT NULL
""")

result = con.loop(
    """
    SELECT any_value(candidate) AS candidate,
           count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / any_value(m.positives) AS coverage,
           coalesce(avg(l.habitual_returner)::DOUBLE, 0.0) AS purity,
           least(count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / any_value(m.positives),
                 coalesce(avg(l.habitual_returner)::DOUBLE, 0.0)) AS score,
           count(*) AS matched
    FROM (SELECT DISTINCT candidate, customer_sk, positives FROM ({candidate_sql})) m
    JOIN habitual_returner_labels l USING (customer_sk)
    """,
    prefix=prefix,
    candidate_sql=candidates,
    top_k=0.02,
    order_by=[('score','desc'),('coverage','desc'),('purity','desc')],
)
result.to_csv('triple_results.csv', index=False)
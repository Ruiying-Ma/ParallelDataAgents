
    SELECT any_value(candidate) AS candidate,
           count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / any_value(m.positives) AS coverage,
           coalesce(avg(l.habitual_returner)::DOUBLE, 0.0) AS purity,
           least(count(*) FILTER (WHERE l.habitual_returner = 1)::DOUBLE / any_value(m.positives),
                 coalesce(avg(l.habitual_returner)::DOUBLE, 0.0)) AS score,
           count(*) AS matched
    FROM (SELECT DISTINCT candidate, customer_sk, positives FROM ({candidate_sql})) m
    JOIN habitual_returner_labels l USING (customer_sk)
    
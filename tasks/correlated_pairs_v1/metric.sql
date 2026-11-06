-- Score a candidate pair (x, y); PASS = n_pairs >= 10000 AND abs_pearson >= 0.9.
-- Fill: x, y = your two columns; FROM = one table, or two tables joined ON your predicate P.
SELECT count(*)                                     AS n_pairs,
       abs(corr(x, y))                              AS abs_pearson,
       count(*) >= 10000 AND abs(corr(x, y)) >= 0.9 AS pass
FROM (SELECT {{x}} AS x, {{y}} AS y FROM {{FROM}}) s
WHERE x IS NOT NULL AND y IS NOT NULL;

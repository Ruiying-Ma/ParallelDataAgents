-- Score a candidate pair (x, y); VALID = n_pairs >= 10000. Among valid pairs, higher abs_pearson is better.
-- Fill: x, y = your two columns; FROM = one table, or two tables joined ON your predicate P.
SELECT count(*)                                     AS n_pairs,
       abs(corr(x, y))                              AS abs_pearson,
       count(*) >= 10000                            AS valid
FROM (SELECT {{x}} AS x, {{y}} AS y FROM {{FROM}}) s
WHERE x IS NOT NULL AND y IS NOT NULL;

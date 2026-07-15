# Hints

Methodology:
1. Potentially in a loop: 
  1.1. Formulate hypotheses for candidate patterns
  1.2. Sweep candidates with duckloop's `con.loop()` with `top_k=0` — never a raw Python for-loop against the full data or the sample data. 
  1.3. If no perfect pattern (100% coverage and 100% purity) is found, you have not searched enough — sweep more candidates as in 1.2.
2. If you find a candidate that reaches 100% coverage and 100% purity on the sample, validate it on the full data. If the validation fails, continue testing on the sample to find potential candidates. Never run on the full data for candidates that don't reach 100% coverage and 100% purity on the sample.

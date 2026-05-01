# TPC-DS Functional Dependency Tasks — No Added FKs

## Conventions

- **α-task**: chain T0→T1→…→Tn; attributes from T1…Tn; **new target column added to T0**
- **β-task**: chain T1→T2→…→Tn; attributes from T1…Tn; **new target column added to T1**
- All joins use only **native TPC-DS foreign keys**
- To enforce chain shape (not star), direct FK columns from T0 (or T1) that skip
  intermediate tables are **dropped from the working dataset** for that task
- Mapping function F is a pure CASE expression — no aggregation

---

## n = 2

### Task T3A0 — CLOSE — target in T0

**Chain:** `store_sales (T0) → store (T1) → date_dim (T2)`

Native FKs used:
- `store_sales.ss_store_sk → store.s_store_sk`
- `store.s_closed_date_sk → date_dim.d_date_sk`   ← store's closing date

FK columns **dropped from dataset** (eliminate star shortcuts from T0):
- `store_sales.ss_sold_date_sk`  (direct T0→date_dim bypass)

"Close" rationale: `store` and `date_dim` are directly linked via a native FK;
the chain is only 2 hops, both within the store-sales operational domain.

**Attributes:**
| # | Table | Column | Domain |
|---|-------|--------|--------|
| a1 | `store` (T1) | `s_market_id` | Integer 1–10, identifies the retail market |
| a2 | `date_dim` (T2) | `d_year` | Year the store closed |

**New target column on T0:** `store_sales.ss_store_era_class`

**Mapping F:**
```sql
ss_store_era_class =
  CASE
    WHEN s_market_id <= 3  AND d_year <= 1998 THEN 'Core Market — Pioneer'
    WHEN s_market_id <= 3  AND d_year >  1998 THEN 'Core Market — Expansion'
    WHEN s_market_id <= 7  AND d_year <= 1998 THEN 'Growth Market — Pioneer'
    WHEN s_market_id <= 7  AND d_year >  1998 THEN 'Growth Market — Expansion'
    ELSE                                           'Emerging Market'
  END
```

**Realism:** Each sales transaction is stamped with the strategic era-class of its
store (market tier × closure cohort) for capital-reinvestment attribution reporting.

**SQL:**
```sql
SELECT
  ss.ss_ticket_number,
  s.s_market_id,
  d.d_year,
  CASE
    WHEN s.s_market_id <= 3 AND d.d_year <= 1998 THEN 'Core Market — Pioneer'
    WHEN s.s_market_id <= 3 AND d.d_year >  1998 THEN 'Core Market — Expansion'
    WHEN s.s_market_id <= 7 AND d.d_year <= 1998 THEN 'Growth Market — Pioneer'
    WHEN s.s_market_id <= 7 AND d.d_year >  1998 THEN 'Growth Market — Expansion'
    ELSE                                               'Emerging Market'
  END AS ss_store_era_class
FROM store_sales ss
JOIN store    s ON ss.ss_store_sk   = s.s_store_sk        -- hop 1
JOIN date_dim d ON s.s_closed_date_sk = d.d_date_sk;      -- hop 2
-- Dropped from dataset: ss_sold_date_sk
```

---

### Task T2A1 — DISTANT — target in T1

**Chain:** `web_site (T1) → date_dim (T2)`

Native FK used:
- `web_site.web_open_date_sk → date_dim.d_date_sk`  ← site's launch date

"Distant" rationale: `web_site` is a sales-channel infrastructure entity;
`date_dim` is a pure calendar lookup. Their only connection is the launch-date FK —
they belong to entirely different conceptual domains (channel vs. time).
No fact table is involved; this is a pure dimension-to-dimension chain.

**Attributes:**
| # | Table | Column | Domain |
|---|-------|--------|--------|
| a1 | `web_site` (T1) | `web_mkt_id` | Integer 1–6, identifies the digital market segment |
| a2 | `date_dim` (T2) | `d_quarter_name` | e.g. `'2000Q3'` |

**New target column on T1:** `web_site.web_launch_cohort`

**Mapping F:**
```sql
half_year = CASE WHEN SUBSTRING(d_quarter_name,5,2) IN ('Q1','Q2') THEN 'H1'
                 ELSE 'H2' END

mkt_tier  = CASE WHEN web_mkt_id <= 2 THEN 'Primary'
                 WHEN web_mkt_id <= 4 THEN 'Regional'
                 ELSE                     'Emerging' END

web_launch_cohort =
  CASE
    WHEN mkt_tier = 'Primary'  AND half_year = 'H1' THEN 'Primary Portal — Spring Cohort'
    WHEN mkt_tier = 'Primary'  AND half_year = 'H2' THEN 'Primary Portal — Fall Cohort'
    WHEN mkt_tier = 'Regional' AND half_year = 'H1' THEN 'Regional — Spring Cohort'
    WHEN mkt_tier = 'Regional' AND half_year = 'H2' THEN 'Regional — Fall Cohort'
    ELSE                                                 'Emerging Cohort'
  END
```

**Realism:** Digital commerce analysts group web properties into launch cohorts
(market tier × launch half-year) for long-run performance benchmarking studies.

**SQL:**
```sql
SELECT
  ws.web_site_sk,
  ws.web_mkt_id,
  d.d_quarter_name,
  CASE
    WHEN ws.web_mkt_id <= 2
         AND SUBSTRING(d.d_quarter_name,5,2) IN ('Q1','Q2') THEN 'Primary Portal — Spring Cohort'
    WHEN ws.web_mkt_id <= 2
         AND SUBSTRING(d.d_quarter_name,5,2) IN ('Q3','Q4') THEN 'Primary Portal — Fall Cohort'
    WHEN ws.web_mkt_id <= 4
         AND SUBSTRING(d.d_quarter_name,5,2) IN ('Q1','Q2') THEN 'Regional — Spring Cohort'
    WHEN ws.web_mkt_id <= 4
         AND SUBSTRING(d.d_quarter_name,5,2) IN ('Q3','Q4') THEN 'Regional — Fall Cohort'
    ELSE                                                         'Emerging Cohort'
  END AS web_launch_cohort
FROM web_site ws
JOIN date_dim d ON ws.web_open_date_sk = d.d_date_sk;     -- hop 1
-- Target web_launch_cohort lives in web_site (T1); no T0 needed
```

---

## n = 3

### Task T4A0 — CLOSE — target in T0

**Chain:** `store_sales (T0) → customer (T1) → household_demographics (T2) → income_band (T3)`

Native FKs used:
- `store_sales.ss_customer_sk          → customer.c_customer_sk`
- `customer.c_current_hdemo_sk         → household_demographics.hd_demo_sk`
- `household_demographics.hd_income_band_sk → income_band.ib_income_band_sk`

FK columns **dropped from dataset**:
- `store_sales.ss_hdemo_sk`  (direct T0→household_demographics bypass, skips customer)

"Close" rationale: All three dimension tables form a tight demographic cluster —
customer → household profile → income tier. They are semantically adjacent and
the chain follows a natural hierarchical decomposition of customer identity.

**Attributes:**
| # | Table | Column | Domain |
|---|-------|--------|--------|
| a1 | `customer` (T1) | `c_preferred_cust_flag` | `'Y'` / `'N'` |
| a2 | `household_demographics` (T2) | `hd_buy_potential` | `'Unknown'`, `'0-500'`, `'501-1000'`, `'1001-5000'`, `'5001-10000'`, `'>10000'` |
| a3 | `income_band` (T3) | `ib_lower_bound` | Numeric lower bound of income bracket |

**New target column on T0:** `store_sales.ss_customer_spend_tier`

**Mapping F:**
```sql
income_tier = CASE WHEN ib_lower_bound < 30000  THEN 'Low'
                   WHEN ib_lower_bound <= 70000 THEN 'Mid'
                   ELSE                              'High' END

ss_customer_spend_tier =
  CASE
    WHEN c_preferred_cust_flag = 'Y'
         AND hd_buy_potential IN ('>10000','5001-10000')
         AND income_tier = 'High'                    THEN 'Premium VIP'
    WHEN c_preferred_cust_flag = 'Y'
         AND income_tier IN ('Mid','High')            THEN 'Loyal Mid-to-High'
    WHEN c_preferred_cust_flag = 'N'
         AND income_tier = 'High'                    THEN 'High-Income Occasional'
    WHEN income_tier = 'Low'                         THEN 'Budget'
    ELSE                                                  'Standard'
  END
```

**Realism:** Each transaction is labelled with a customer spend tier combining
loyalty status, household buy potential, and income band — used by the CRM system
to assign marketing offer thresholds per transaction.

**SQL:**
```sql
SELECT
  ss.ss_ticket_number,
  c.c_preferred_cust_flag,
  hd.hd_buy_potential,
  ib.ib_lower_bound,
  CASE
    WHEN c.c_preferred_cust_flag = 'Y'
         AND hd.hd_buy_potential IN ('>10000','5001-10000')
         AND ib.ib_lower_bound > 70000                THEN 'Premium VIP'
    WHEN c.c_preferred_cust_flag = 'Y'
         AND ib.ib_lower_bound >= 30000               THEN 'Loyal Mid-to-High'
    WHEN c.c_preferred_cust_flag = 'N'
         AND ib.ib_lower_bound > 70000                THEN 'High-Income Occasional'
    WHEN ib.ib_lower_bound < 30000                    THEN 'Budget'
    ELSE                                                   'Standard'
  END AS ss_customer_spend_tier
FROM store_sales              ss
JOIN customer                 c  ON ss.ss_customer_sk         = c.c_customer_sk          -- hop 1
JOIN household_demographics   hd ON c.c_current_hdemo_sk      = hd.hd_demo_sk            -- hop 2
JOIN income_band               ib ON hd.hd_income_band_sk     = ib.ib_income_band_sk;    -- hop 3
-- Dropped from dataset: ss_hdemo_sk (direct T0→household_demographics bypass)
```

---

### Task T3A1 — DISTANT — target in T1

**Chain:** `web_page (T1) → customer (T2) → customer_address (T3)`

Native FKs used:
- `web_page.wp_customer_sk      → customer.c_customer_sk`
- `customer.c_current_addr_sk   → customer_address.ca_address_sk`

"Distant" rationale: `web_page` is a website content/infrastructure entity;
`customer_address` is a physical geography entity. These belong to entirely different
domains (digital channel vs. physical world), connected only through the customer
identity bridge. No fact table is needed.

FK columns **dropped from dataset**:
- None needed — there is no native FK from `web_page` directly to `customer_address`
  in TPC-DS, so the chain is naturally enforced.

**Attributes:**
| # | Table | Column | Domain |
|---|-------|--------|--------|
| a1 | `web_page` (T1) | `wp_char_count` (tiered) | Page content length: <2000→'Brief', 2000–5000→'Standard', >5000→'Rich' |
| a2 | `customer` (T2) | `c_birth_year` (generation) | <1960→'Boomer', 1960–1979→'GenX', ≥1980→'Millennial' |
| a3 | `customer_address` (T3) | `ca_location_type` | `'apartment'` / `'single family'` / `'condo'` / NULL |

**New target column on T1:** `web_page.wp_audience_segment`

**Mapping F:**
```sql
content_tier = CASE WHEN wp_char_count < 2000  THEN 'Brief'
                    WHEN wp_char_count <= 5000 THEN 'Standard'
                    ELSE                            'Rich' END

generation   = CASE WHEN c_birth_year < 1960   THEN 'Boomer'
                    WHEN c_birth_year < 1980   THEN 'GenX'
                    ELSE                            'Millennial' END

wp_audience_segment =
  CASE
    WHEN content_tier = 'Rich'
         AND generation = 'Millennial'
         AND ca_location_type = 'apartment'      THEN 'Digital Native Urban'
    WHEN content_tier = 'Rich'
         AND generation IN ('Boomer','GenX')     THEN 'Engaged Established'
    WHEN content_tier = 'Brief'
         AND generation = 'Millennial'           THEN 'Mobile Young'
    WHEN content_tier = 'Standard'               THEN 'Mainstream'
    ELSE                                              'General'
  END
```

**Realism:** Web content teams classify each page by the audience segment it is
best matched to — derived from the page's content depth, the owning customer's
generation, and their residential setting — for personalisation and A/B test targeting.

**SQL:**
```sql
SELECT
  wp.wp_web_page_sk,
  wp.wp_char_count,
  c.c_birth_year,
  ca.ca_location_type,
  CASE
    WHEN wp.wp_char_count > 5000
         AND c.c_birth_year >= 1980
         AND ca.ca_location_type = 'apartment'   THEN 'Digital Native Urban'
    WHEN wp.wp_char_count > 5000
         AND c.c_birth_year < 1980               THEN 'Engaged Established'
    WHEN wp.wp_char_count < 2000
         AND c.c_birth_year >= 1980              THEN 'Mobile Young'
    WHEN wp.wp_char_count BETWEEN 2000 AND 5000  THEN 'Mainstream'
    ELSE                                              'General'
  END AS wp_audience_segment
FROM web_page         wp
JOIN customer         c  ON wp.wp_customer_sk        = c.c_customer_sk       -- hop 1
JOIN customer_address ca ON c.c_current_addr_sk      = ca.ca_address_sk;     -- hop 2
-- Target wp_audience_segment lives in web_page (T1); no T0 needed
-- No native web_page→customer_address FK exists, so chain is naturally enforced
```

---

### Task T4A1b — CLOSE — target in T0

**Chain:** `store_sales (T0) → customer (T1) → household_demographics (T2) → income_band (T3)`

Native FKs used (identical structural chain to T4A0, different columns):
- `store_sales.ss_customer_sk            → customer.c_customer_sk`
- `customer.c_current_hdemo_sk           → household_demographics.hd_demo_sk`
- `household_demographics.hd_income_band_sk → income_band.ib_income_band_sk`

"Close" rationale: Same tight demographic cluster as T4A0 — customer → household profile →
income tier. Differs in that one determinant is drawn from the fact table itself
(`ss_quantity`), grounding the classification in the actual transaction volume.

FK columns **dropped from dataset**:
- `store_sales.ss_hdemo_sk`  (direct T0→household_demographics bypass, skips customer)

**Attributes:**
| # | Table | Column | Domain |
|---|-------|--------|--------|
| a1 | `store_sales` (T0) | `ss_quantity` (tiered) | ≤10→'Low', 11–50→'Mid', >50→'High' |
| a2 | `income_band` (T3) | `ib_upper_bound` | Upper bound of income bracket: 10 000–200 000 |

**New target column on T0:** `store_sales.ss_service_tier`

**Mapping F:**
```sql
qty_tier     = CASE WHEN ss_quantity <= 10  THEN 'Low'
                    WHEN ss_quantity <= 50  THEN 'Mid'
                    ELSE                         'High' END

income_class = CASE WHEN ib_upper_bound <= 50000   THEN 'Budget'
                    WHEN ib_upper_bound <= 120000  THEN 'Mid'
                    ELSE                                'Premium' END

ss_service_tier =
  CASE
    WHEN qty_tier = 'High' AND income_class = 'Premium' THEN 'Bulk Premium'
    WHEN qty_tier = 'High' AND income_class = 'Mid'     THEN 'Bulk Mid'
    WHEN qty_tier = 'High'                              THEN 'Bulk Budget'
    WHEN qty_tier = 'Mid'  AND income_class = 'Premium' THEN 'Regular Premium'
    WHEN qty_tier = 'Mid'  AND income_class = 'Mid'     THEN 'Regular Mid'
    WHEN qty_tier = 'Mid'                               THEN 'Regular Budget'
    WHEN                      income_class = 'Premium'  THEN 'Small Premium'
    WHEN                      income_class = 'Mid'      THEN 'Small Mid'
    ELSE                                                    'Small Budget'
  END
```

**Realism:** The retail analytics team classifies each store transaction by purchase scale
(quantity tier from the transaction itself) combined with the customer's income ceiling
(from their household income band). This drives inventory restocking thresholds and
targeted loyalty outreach: bulk buyers from premium households receive white-glove service
alerts; small-basket budget shoppers receive couponing nudges.

**SQL:**
```sql
SELECT
  ss.ss_ticket_number,
  ss.ss_quantity,
  ib.ib_upper_bound,
  CASE
    WHEN ss.ss_quantity > 50  AND ib.ib_upper_bound > 120000 THEN 'Bulk Premium'
    WHEN ss.ss_quantity > 50  AND ib.ib_upper_bound > 50000  THEN 'Bulk Mid'
    WHEN ss.ss_quantity > 50                                  THEN 'Bulk Budget'
    WHEN ss.ss_quantity > 10  AND ib.ib_upper_bound > 120000 THEN 'Regular Premium'
    WHEN ss.ss_quantity > 10  AND ib.ib_upper_bound > 50000  THEN 'Regular Mid'
    WHEN ss.ss_quantity > 10                                  THEN 'Regular Budget'
    WHEN                          ib.ib_upper_bound > 120000 THEN 'Small Premium'
    WHEN                          ib.ib_upper_bound > 50000  THEN 'Small Mid'
    ELSE                                                         'Small Budget'
  END AS ss_service_tier
FROM store_sales              ss
JOIN customer                 c  ON ss.ss_customer_sk        = c.c_customer_sk       -- hop 1
JOIN household_demographics   hd ON c.c_current_hdemo_sk     = hd.hd_demo_sk         -- hop 2
JOIN income_band               ib ON hd.hd_income_band_sk    = ib.ib_income_band_sk; -- hop 3
-- Dropped from dataset: ss_hdemo_sk (direct T0→household_demographics bypass)
-- Mode key T4A1b distinguishes this from T4A0 (same chain, 1 attr drawn from T0 itself)
```

---

## n = 4

**Note on available chains:** The only native 4-hop dimension chain in TPC-DS is:
`web_page → customer → household_demographics → income_band`
(via `wp_customer_sk`, `c_current_hdemo_sk`, `hd_income_band_sk`).
Both n=4 tasks use this chain but differ in: (a) whether a T0 fact table is present,
(b) which columns are selected from shared tables, and (c) what the target represents.

### Task T5A0 — CLOSE — target in T0

**Chain:**
`catalog_sales (T0) → web_page (T1) → customer (T2) → household_demographics (T3) → income_band (T4)`

Native FKs used:
- `catalog_sales.cs_catalog_page_sk`  — wait, this goes to `catalog_page`, not `web_page`.

Correction — `web_sales` has `ws_web_page_sk → web_page`:
`web_sales (T0) → web_page (T1) → customer (T2) → household_demographics (T3) → income_band (T4)`

Native FKs used:
- `web_sales.ws_web_page_sk             → web_page.wp_web_page_sk`
- `web_page.wp_customer_sk              → customer.c_customer_sk`
- `customer.c_current_hdemo_sk          → household_demographics.hd_demo_sk`
- `household_demographics.hd_income_band_sk → income_band.ib_income_band_sk`

FK columns **dropped from dataset**:
- `web_sales.ws_bill_customer_sk`   (direct T0→customer bypass, skips web_page)
- `web_sales.ws_bill_hdemo_sk`      (direct T0→household_demographics bypass)

"Close" rationale: The chain traverses tightly coupled entities — a web sales event,
the specific page that facilitated it, the customer who owns the page, their household
profile, and their income tier. All five entities are operationally linked in the
e-commerce customer journey.

**Attributes:**
| # | Table | Column | Domain |
|---|-------|--------|--------|
| a1 | `web_page` (T1) | `wp_type` | `'ad'`, `'dynamic'`, `'feedback'`, `'general'`, `'order'`, `'protected'`, `'welcome'` |
| a2 | `customer` (T2) | `c_preferred_cust_flag` | `'Y'` / `'N'` |
| a3 | `household_demographics` (T3) | `hd_vehicle_count` | Integer −1–4 |
| a4 | `income_band` (T4) | `ib_upper_bound` | Numeric upper bound of income bracket |

**New target column on T0:** `web_sales.ws_offer_eligibility`

**Mapping F:**
```sql
income_class = CASE WHEN ib_upper_bound <= 30000  THEN 'Low'
                    WHEN ib_upper_bound <= 70000  THEN 'Mid'
                    ELSE                               'High' END

ws_offer_eligibility =
  CASE
    WHEN wp_type IN ('ad','order')
         AND c_preferred_cust_flag = 'Y'
         AND income_class = 'High'               THEN 'VIP Premium Offer'
    WHEN wp_type IN ('ad','order')
         AND c_preferred_cust_flag = 'Y'         THEN 'VIP Standard Offer'
    WHEN wp_type = 'general'
         AND hd_vehicle_count >= 2
         AND income_class = 'High'               THEN 'Auto-Segment High'
    WHEN c_preferred_cust_flag = 'N'
         AND income_class = 'Low'                THEN 'Budget Targeting'
    ELSE                                              'General Offer'
  END
```

**Realism:** The e-commerce promotion engine stamps each web order with an offer
eligibility class (page intent × loyalty × vehicle ownership as lifestyle proxy ×
income tier) to determine which discount or loyalty reward applies at checkout.

**SQL:**
```sql
SELECT
  ws.ws_order_number,
  wp.wp_type,
  c.c_preferred_cust_flag,
  hd.hd_vehicle_count,
  ib.ib_upper_bound,
  CASE
    WHEN wp.wp_type IN ('ad','order')
         AND c.c_preferred_cust_flag = 'Y'
         AND ib.ib_upper_bound > 70000             THEN 'VIP Premium Offer'
    WHEN wp.wp_type IN ('ad','order')
         AND c.c_preferred_cust_flag = 'Y'         THEN 'VIP Standard Offer'
    WHEN wp.wp_type = 'general'
         AND hd.hd_vehicle_count >= 2
         AND ib.ib_upper_bound > 70000             THEN 'Auto-Segment High'
    WHEN c.c_preferred_cust_flag = 'N'
         AND ib.ib_upper_bound <= 30000            THEN 'Budget Targeting'
    ELSE                                                'General Offer'
  END AS ws_offer_eligibility
FROM web_sales              ws
JOIN web_page               wp ON ws.ws_web_page_sk          = wp.wp_web_page_sk        -- hop 1
JOIN customer               c  ON wp.wp_customer_sk          = c.c_customer_sk          -- hop 2
JOIN household_demographics hd ON c.c_current_hdemo_sk       = hd.hd_demo_sk           -- hop 3
JOIN income_band             ib ON hd.hd_income_band_sk      = ib.ib_income_band_sk;   -- hop 4
-- Dropped: ws_bill_customer_sk, ws_bill_hdemo_sk (direct T0 bypasses)
```

---

### Task T4A1 — DISTANT — target in T1

**Chain:** `web_page (T1) → customer (T2) → household_demographics (T3) → income_band (T4)`

Native FKs used (same structural chain, no T0):
- `web_page.wp_customer_sk              → customer.c_customer_sk`
- `customer.c_current_hdemo_sk          → household_demographics.hd_demo_sk`
- `household_demographics.hd_income_band_sk → income_band.ib_income_band_sk`

"Distant" rationale: `web_page` is a digital content entity; `income_band` is an
abstract financial classification lookup with no organic connection to web content.
The chain crosses three domain boundaries: content → identity → household → finance.

FK columns **dropped from dataset**: None needed — no native FK from `web_page`
directly to `household_demographics` or `income_band` exists in TPC-DS.

**Attributes** (all different from T5A0 to maximise diversity):
| # | Table | Column | Domain |
|---|-------|--------|--------|
| a1 | `web_page` (T1) | `wp_char_count` (tiered) | <2000→'Brief', 2000–5000→'Standard', >5000→'Rich' |
| a2 | `customer` (T2) | `c_birth_year` (generation) | <1960→'Boomer', 1960–1979→'GenX', ≥1980→'Millennial' |
| a3 | `household_demographics` (T3) | `hd_dep_count` | Number of dependants (0, 1, 2, 3+) |
| a4 | `income_band` (T4) | `ib_lower_bound` | Numeric lower bound of income bracket |

**New target column on T1:** `web_page.wp_content_value_tier`

**Mapping F:**
```sql
content_depth = CASE WHEN wp_char_count < 2000  THEN 'Brief'
                     WHEN wp_char_count <= 5000 THEN 'Standard'
                     ELSE                            'Rich' END

generation    = CASE WHEN c_birth_year < 1960   THEN 'Boomer'
                     WHEN c_birth_year < 1980   THEN 'GenX'
                     ELSE                            'Millennial' END

wp_content_value_tier =
  CASE
    WHEN content_depth = 'Rich'
         AND ib_lower_bound >= 70000
         AND hd_dep_count = 0                   THEN 'Premium Childless Affluent'
    WHEN content_depth = 'Rich'
         AND hd_dep_count >= 2                  THEN 'Rich Content Family'
    WHEN content_depth = 'Brief'
         AND generation = 'Millennial'          THEN 'Snackable Youth'
    WHEN ib_lower_bound < 30000                 THEN 'Value Reach'
    ELSE                                             'Broad Audience'
  END
```

**Realism:** Content strategists score each web page with a value tier —
determined by the page's content depth, the age cohort of the page's owner-customer,
the household's dependent load (a proxy for time constraints), and income band —
to guide content investment decisions and ad-rate card pricing.

**SQL:**
```sql
SELECT
  wp.wp_web_page_sk,
  wp.wp_char_count,
  c.c_birth_year,
  hd.hd_dep_count,
  ib.ib_lower_bound,
  CASE
    WHEN wp.wp_char_count > 5000
         AND ib.ib_lower_bound >= 70000
         AND hd.hd_dep_count = 0                THEN 'Premium Childless Affluent'
    WHEN wp.wp_char_count > 5000
         AND hd.hd_dep_count >= 2               THEN 'Rich Content Family'
    WHEN wp.wp_char_count < 2000
         AND c.c_birth_year >= 1980             THEN 'Snackable Youth'
    WHEN ib.ib_lower_bound < 30000              THEN 'Value Reach'
    ELSE                                             'Broad Audience'
  END AS wp_content_value_tier
FROM web_page               wp
JOIN customer               c  ON wp.wp_customer_sk        = c.c_customer_sk          -- hop 1
JOIN household_demographics hd ON c.c_current_hdemo_sk     = hd.hd_demo_sk            -- hop 2
JOIN income_band             ib ON hd.hd_income_band_sk    = ib.ib_income_band_sk;    -- hop 3
-- Target wp_content_value_tier lives in web_page (T1); no T0 needed
-- No native wp→household_demographics or wp→income_band FK exists
```

---

## Master Summary

| Task | n | Distance | Chain | Target in | Attributes | New column |
|------|---|----------|-------|-----------|------------|------------|
| **T3A0** | 2 | Close   | `store_sales→store→date_dim` | T0 `store_sales` | `store.s_market_id`, `date_dim.d_year` | `ss_store_era_class` |
| **T2A1** | 2 | Distant | `web_site→date_dim` | T1 `web_site` | `web_site.web_mkt_id`, `date_dim.d_quarter_name` | `web_launch_cohort` |
| **T4A0** | 3 | Close   | `store_sales→customer→household_demographics→income_band` | T0 `store_sales` | `customer.c_preferred_cust_flag`, `household_demographics.hd_buy_potential`, `income_band.ib_lower_bound` | `ss_customer_spend_tier` |
| **T3A1** | 3 | Distant | `web_page→customer→customer_address` | T1 `web_page` | `web_page.wp_char_count`, `customer.c_birth_year`, `customer_address.ca_location_type` | `wp_audience_segment` |
| **T5A0** | 4 | Close   | `web_sales→web_page→customer→household_demographics→income_band` | T0 `web_sales` | `web_page.wp_type`, `customer.c_preferred_cust_flag`, `household_demographics.hd_vehicle_count`, `income_band.ib_upper_bound` | `ws_offer_eligibility` |
| **T4A1** | 4 | Distant | `web_page→customer→household_demographics→income_band` | T1 `web_page` | `web_page.wp_char_count`, `customer.c_birth_year`, `household_demographics.hd_dep_count`, `income_band.ib_lower_bound` | `wp_content_value_tier` |
| **T4A1b** | 3 | Close   | `store_sales→customer→household_demographics→income_band` | T0 `store_sales` | `store_sales.ss_quantity`, `income_band.ib_upper_bound` | `ss_service_tier` |

## FK Drops Required (to enforce chain shape, eliminate star shortcuts)

| Task | Drop from | Column | Reason |
|------|-----------|--------|--------|
| T3A0 | `store_sales` | `ss_sold_date_sk` | Direct T0→`date_dim` bypass around `store` |
| T4A0 | `store_sales` | `ss_hdemo_sk` | Direct T0→`household_demographics` bypass around `customer` |
| T5A0 | `web_sales` | `ws_bill_customer_sk` | Direct T0→`customer` bypass around `web_page` |
| T5A0 | `web_sales` | `ws_bill_hdemo_sk` | Direct T0→`household_demographics` bypass |
| T4A1b | `store_sales` | `ss_hdemo_sk` | Direct T0→`household_demographics` bypass around `customer` |
| T3A1, T4A1 | — | — | No drops needed; no native shortcuts exist in these chains |
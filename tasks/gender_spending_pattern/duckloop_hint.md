# Hints

Never fit or train a model (classifiers, trees, regressions — e.g., sklearn).

Methodology:
1. Potentially in a loop: 
  1.1. Formulate hypotheses for candidate patterns in terms of attributes and their binning.
  1.2. Sweep candidates with duckloop's `con.loop()` with `top_k=0` — never a raw Python for-loop against the full data or the sample data. 
  1.3. If no good pattern (i.e., nearly `max_diff > 45` and `TV > 95` on the sample) is found, you have not searched enough — sweep more candidates as in 1.2, including all valid attributes in ALL tables that you haven't tried yet, as well as their binnings.
2. If you find a candidate that reaches nearly `max_diff > 45` and `TV > 95` on the sample, validate it on the full data. If the validation fails, continue testing on the sample to find potential candidates. Never run on the full data for candidates that are far from `max_diff > 45` and `TV > 95` on the sample.

The highly potential candidate attributes I recommend you to test are:
    item.i_category
    item.i_class
    item.i_brand
    item.i_manufact
    item.i_size
    item.i_color
    catalog_page.cp_department
    catalog_page.cp_type
    item.i_current_price
    (derived) sales_channel
    store_sales.ss_sales_price
    catalog_sales.cs_sales_price
    web_sales.ws_sales_price
    store_sales.ss_list_price
    catalog_sales.cs_list_price
    web_sales.ws_list_price
    store_sales.ss_quantity
    catalog_sales.cs_quantity
    web_sales.ws_quantity
    store_sales.ss_coupon_amt
    catalog_sales.cs_coupon_amt
    web_sales.ws_coupon_amt
    store_sales.ss_ext_discount_amt
    catalog_sales.cs_ext_discount_amt
    web_sales.ws_ext_discount_amt
    customer_demographics.cd_marital_status
    customer_demographics.cd_education_status
    customer_demographics.cd_purchase_estimate
    customer_demographics.cd_credit_rating
    household_demographics.hd_buy_potential
    income_band.ib_lower_bound
    income_band.ib_upper_bound

Never bin any attribute using gender-related strategy. Such binning is trivial and is not allowed.
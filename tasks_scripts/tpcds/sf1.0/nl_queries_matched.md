## materialized_customer_yearly_web_vs_store_sales

Display customers (id, first name, last name) who had positive net-paid store sales AND positive net-paid web sales in 2001, where their year-over-year web-sales growth ratio (2002 net_paid / 2001 net_paid) exceeds their year-over-year store-sales growth ratio.


## materialized_store_top_items_by_brand_and_category

Report the total extended sales price per item brand of a specific manufacturer (manufacturer 128), grouped by year, for all sales in a specific month (November, month 11).


## materialized_store_brand_monthly_sales_ranking

For each item category × brand × store × company in 1999, compute the monthly store sales (sum of sales price), the average monthly sales for the year, the previous month's sales (psum), and the following month's sales (nsum) — using a date window covering 1999 plus December 1998 and January 2000 to provide neighbor months. Restrict to combinations where the absolute deviation of the month's sales from the average exceeds 10% of the average. Output category, brand, store name, company name, year, month, average monthly sales, current month's sum_sales, psum, and nsum, sorted by (sum_sales − avg_monthly_sales) and then by store name (and other columns).


## materialized_store_returns_analysis_by_item_and_store

For each item and state, analyze items that were sold in stores in a particular quarter (2001Q1), returned during the same quarter or the next two quarters (2001Q1-Q3), and re-purchased by the same customer through the catalog channel during 2001Q1-Q3. Compute the count, average, standard deviation, and coefficient of variation (stddev/avg) for store-sale quantities, store-return quantities, and catalog-sale quantities.


## materialized_store_sales_by_education_and_state_b

For store sales of items in the state of Tennessee (TN) during 2002 by male, single, college-educated customers, compute the average quantity, average list price, average coupon amount, and average sales price, grouped at three levels and unioned: (1) per item × state, (2) per item only (with state set to null), and (3) a grand total (both item and state set to null).


## materialized_store_catalog_web_channel_profit_summary

Report the total sales (sum of ext_sales_price), total returns (sum of return amount), and net profit (sum of net_profit minus sum of net_loss) for all three sales channels over a 30-day period from 2000-08-23 to 2000-09-22. Roll up the results by channel and channel-specific identifier (store id for store sales, call center id for catalog sales, web page id for web sales).


## materialized_store_item_revenue_vs_category_avg

For each store over a 12-month period (d_month_seq 1176 to 1187), report items whose total store-sales revenue is at most 10% of the average store-sales revenue per item in that store. Output store name, item description, the item's revenue, current price, wholesale cost, and brand.


## materialized_customer_store_refund_summary

Find customers in the state of Tennessee (TN) whose total store-return amount in the year 2000 exceeds 120% of the average customer's total return amount at the same store.


## materialized_store_catalog_web_color_item_sales

Compute the total monthly extended sales price for items in three specific colors (slate, blanched, burnished) sold in February 2001 across all three sales channels (store, catalog, and web) to customers residing in time zone GMT offset -5. Group sales by item id (summed across channels) and sort the output by total sales amount.


## materialized_store_catalog_sales_returns_by_item

Get all items that were sold in stores in April 2001 and returned and re-purchased by the same customer through the catalog channel in the same month or in the six following months (April through October 2001). For these items, compute the sum of net profit from store sales, the sum of net loss from store returns, and the sum of net profit from catalog sales. Group this information by item and store.


## materialized_web_items_revenue_by_category

Compute the revenue ratios across item classes: for each item in a list of given categories (Sports, Books, Home), during a 30-day time period starting 1999-02-22, sold through the web channel, compute the ratio of sales of that item to the sum of all of the sales in that item's class.


## materialized_catalog_returns_effect_on_profit

For catalog sales of items with current price between $0.99 and $1.49, compute the net sales (catalog sales price minus refunded cash, with NULL refunds treated as 0) per warehouse state and item, separately for the 30-day period before 2000-03-11 and the 30-day period from 2000-03-11 onward. The full date range considered is 2000-02-10 to 2000-04-10.


## materialized_item_count_by_size_and_color

List the distinct product names of items from manufacturer ids 738 through 778 that share their manufacturer with at least one item matching one of 8 specific combinations of category (Women or Men), color, units, and size.


## materialized_quarterly_web_store_sales_by_county

List counties where the percentage growth in web sales is consistently higher than the percentage growth in store sales between Q1→Q2 and between Q2→Q3 of 2000. Output the county, year, and the four growth ratios (web Q2/Q1, store Q2/Q1, web Q3/Q2, store Q3/Q2).


## materialized_catalog_returns_by_warehouse_and_item

For each (item description, warehouse name, sale-week sequence) combination in 1999, count catalog sales without a promotion (p_promo_sk IS NULL), with a promotion (NOT NULL), and the total count. Restrict to sales where: the inventory record's week matches the sale's week, inventory quantity on hand is less than the sale quantity (insufficient stock), the ship date is more than 5 days after the sale date, the customer's household buy potential is '>10000', and the customer's marital status is 'D' (divorced).


## materialized_store_returns_by_seasonal_period

For each store (identified by store name, company id, street number, street name, street type, suite number, city, county, state, and zip code), count the number of items returned during August 2001, broken down into 5 day-range buckets based on (return date − sale date): up to 30 days, 31-60 days, 61-90 days, 91-120 days, and more than 120 days.


## materialized_store_sales_quantity_by_education

Calculate the total store-sales quantity (SUM of ss_quantity) in 2000 across customers fitting one of three demographic profiles defined by combinations of marital status, education status, and sales-price range, and where their address is in one of three state groups (CO/OH/TX, OR/MN/KY, VA/CA/MS) with a corresponding net-profit range.


## materialized_catalog_sales_by_zip_and_category

Report the total catalog sales, grouped by customer zip code, for customers in selected geographical regions (9 specific zip-code prefixes or states CA/WA/GA) or who made large purchases (sales price > $500) for Q2 2001.


## materialized_catalog_web_returns_net_loss_analysis

For each channel (web, catalog, store) in December 2001, considering only items with at least one matching large return (return amount > $10,000) and positive net profit, net paid, and quantity, compute per item: the quantity ratio (sum of return quantity / sum of sale quantity) and the currency ratio (sum of return amount / sum of net paid). Rank items within each channel by each ratio ascending and keep items whose rank is in the top 10 by either ratio; UNION the results across all three channels and order by channel and ranks.


## materialized_customer_channel_preference_by_geography

Count customers grouped by gender, marital status, education status, purchase estimate, and credit rating, who live in states KY, GA, or NM, and who purchased from stores during April through June 2001 (months 4 to 6) but did NOT purchase from the catalog channel or the web channel during the same period. Display the customer count three times (cnt1, cnt2, cnt3) to emulate a reporting-tool scenario.


## materialized_inventory_change_analysis_by_item

For all items with current price between $0.99 and $1.49, compute the total inventory quantity on hand in the 30-day period before 2000-03-11 and the 30-day period from 2000-03-11 onward. Group by warehouse and item, and report only those (warehouse, item) combinations where the ratio of after-period inventory to before-period inventory falls between 2/3 and 3/2.


## materialized_top_store_customers_by_city

For Monday store-sales tickets in 1999, 2000, or 2001 at 'large' stores (with 200-295 employees) made by customers with dependent count = 6 OR vehicle count > 2, list per ticket: customer last name, first name, store city (first 30 characters), ticket number, total coupon amount, and total net profit.


## materialized_item_return_to_sales_ratio_by_channel

For items in the 'Books' category, compute net sales count (sales quantity − return quantity, NULL returns treated as 0) and net sales amount (ext_sales_price − return amount) for each (year, brand, class, category, manufacturer) combination summed across catalog, store, and web channels. Pair year 2001 (prev) with 2002 (curr) by matching item attributes, and return only rows where the 2002 sales count is less than 90% of the 2001 sales count. Output prev_year, year, item attributes, prev/curr sales counts, sales-count difference, and sales-amount difference.


## materialized_web_cumulative_sales_by_category

For web sales over a 12-month period (d_month_seq 1200 to 1211), aggregate sum(ws_net_paid) using ROLLUP on (category, class) — yielding per-(category, class), per-category (class null), and grand-total (both null) rows. Output total sum, category, class, the location-hierarchy level (sum of grouping bits), and the rank within parent group (rank by total_sum descending).


## materialized_customer_lifetime_value_by_channel

Find customers whose year-over-year growth in catalog spending (from 2001 to 2002) exceeds both their year-over-year growth in store spending and their year-over-year growth in web spending. Spending is computed as ((ext_list_price - ext_wholesale_cost - ext_discount_amt) + ext_sales_price) / 2. Report the customer's ID, first name, last name, and preferred-customer flag.


## materialized_web_returns_by_reason_and_demographics

For each web-return reason (description truncated to 20 characters), compute the average web-sales quantity, average refunded cash, and average return fee. Restrict to web returns where: the year is 2000; the refunding customer's and returning customer's demographics match (same marital status and same education status) one of three profiles — (Married + Advanced Degree, sales price $100-150), (Single + College, $50-100), or (Widowed + 2-yr Degree, $150-200); and the refund address is in the United States in one of three state groups (IN/OH/NJ with net profit $100-200, WI/CT/KY with $150-300, or LA/IA/AR with $50-250).


## materialized_store_sales_customer_history_analysis

For 'cross-channel' items where the catalog ext_list_price total exceeds twice the catalog refund total, find combinations of (product, store, billing-address fields, customer-current-address fields) for items with colors in (purple, burlywood, indian, spring, floral, medium) and current price between $64 and $79, sold and also returned in stores by customers whose marital status differs from when they first purchased. Self-join the year 1999 cross_sales set with the year 2000 set on the same item and store, keeping pairs where the 2000 transaction count is no greater than the 1999 count. Output product name, store name, store zip and billing/current address fields, the 1999 year and transaction count, the 1999 totals of (wholesale cost, list price, coupon amount), the 2000 totals of (wholesale cost, list price, coupon amount), and the 2000 year and transaction count.


## materialized_item_price_range_and_returns_analysis

List all items and their current prices, sold through the catalog channel, from manufacturers (677, 940, 694, 808), with current price in the $30 range from $68 to $98, that had at least one inventory quantity-on-hand record between 100 and 500 during the 60-day period from 2000-02-01 to 2000-04-01.


## materialized_customers_only_in_web_channel

Count distinct (customer last name, first name, date) tuples that appear in store_sales but do NOT appear in catalog_sales and do NOT appear in web_sales (i.e., 'store-only' shoppers on those dates), within a 12-month period (d_month_seq 1200-1211).


## materialized_catalog_web_customers_by_county

Find all customers who purchased items in category 'Women' and class 'maternity' through the web or catalog in December 1998. For these customers, compute their total store-sales revenue (sum of extended sales price) over the three following months (d_month_seq+1 through d_month_seq+3) at stores located in the same county and state as the customer's address. Build a histogram by partitioning customers into $50 revenue segments (revenue/50 rounded), reporting segment id, customer count per segment, and segment base value (segment × 50).


## materialized_channel_net_profit_by_type

Report sales, returns, and net profit (computed as gross profit minus net loss) in the store, catalog, and web channels for a 14-day window starting 2000-08-23. Rollup results by sales channel and channel-specific identifier (store id for store sales, catalog page id for catalog sales, and web site id for web sales).


## materialized_warehouse_conditional_avg_sales

Categorize store sales transactions into 5 buckets by quantity sold (1-20, 21-40, 41-60, 61-80, 81-100). For each bucket, return the average extended discount amount if the bucket's transaction count exceeds a specified threshold (74129, 122840, 56580, 10097, and 165306 respectively); otherwise return the average net paid.


## materialized_exclusive_catalog_web_customers

Over a 12-month period (d_month_seq 1200 to 1211), build distinct (customer, item) pairs from store_sales (ssci) and from catalog_sales (csci). Full-outer-join the two on (customer, item) and report three counts: pairs that appear only in store sales (store_only), only in catalog sales (catalog_only), and in both store and catalog (store_and_catalog).


## materialized_store_sales_by_gmt_offset

Report the sum of store sales prices broken down by day of the week (Sunday through Saturday) for stores in time zone GMT offset -5 during the year 2000, grouped by store name and store id.


## materialized_store_sales_state_ranking

For store sales over a 12-month period (d_month_seq 1200 to 1211), aggregate net profit using ROLLUP on (state, county) — yielding per-(state, county), per-state, and grand-total rows. Output total net profit, state, county, location-hierarchy level (sum of grouping bits), and rank-within-parent (rank by total net profit descending within parent group). A subquery filter restricts to states with rank ≤ 5 within their own state partition (effectively retaining all states since each state's rank is 1).


## materialized_store_sales_by_category_and_month

For each combination of (category, class, brand, store name, company name, month-of-year) of store sales in 1999, restricted to items in specified categories/classes (Books/Electronics/Sports with classes computers/stereo/football OR Men/Jewelry/Women with classes shirts/birdal/dresses), compute the monthly sum of sales price and the average monthly sales (window-averaged per (category, brand, store, company)). Return only rows where the absolute deviation of the month's sales from the average exceeds 10% of the average.


## materialized_catalog_category_sales_by_month

For each item in specified categories (Sports, Books, Home) sold through the catalog channel during a 30-day period starting 1999-02-22, compute the total catalog-sales revenue (extended sales price) and the ratio of that item's revenue to the total revenue of all items in the same class.


## materialized_catalog_orders_by_warehouse_and_ship_mode

For catalog-sales orders shipped during a 12-month period (d_month_seq 1200 to 1211), count orders bucketed by ship-time (ship date − sale date): up to 30 days, 31-60, 61-90, 91-120, and more than 120 days. Group by warehouse name (first 20 characters), ship-mode type, and call-center name (lowercased).


## materialized_store_items_by_category_and_date

For each item in specified categories (Sports, Books, Home) sold through stores during a 30-day period starting 1999-02-22, compute the total store-sales revenue (sum of ext_sales_price) and the ratio (×100) of that item's revenue to the total revenue of all items in the same class.


## materialized_web_store_cumulative_sales_revenue

For each item, compute the daily cumulative web sales and cumulative store sales (running sum of sales price by date) over a 12-month window (d_month_seq 1200-1211). Full-outer-join the two streams by (item, date), then compute the running maximum of each (web_cumulative, store_cumulative). Return rows where the running max of cumulative web sales exceeds the running max of cumulative store sales.


## materialized_high_inventory_items_by_category

List all items and their current prices, sold through the store channel, from manufacturers (129, 270, 821, 423), with current price in the $30 range from $62 to $92, that had at least one inventory quantity-on-hand record between 100 and 500 during the 60-day period from 2000-05-25 to 2000-07-24.


## materialized_store_brand_sales_december_analysis

Report the total extended sales price for store sales in November 2000, grouped by year, brand id, and brand, considering only items with manager id = 1. Sort by year, then by total sales price descending, then by brand id.


## materialized_store_sales_by_city_demographics

For 'out-of-town' store-sales tickets (where the customer's current city differs from the city of the address used at time of purchase), report per ticket: customer name, current city, bought city, ticket number, sum of extended sales price, sum of extended tax, and sum of extended list price. Restrict to: store sales on days 1-2 of any month during 1999, 2000, or 2001, at stores located in 'Fairview' or 'Midway', by customers with dependent count = 4 OR vehicle count = 3.


## materialized_store_top_and_bottom_items_by_revenue

For store id 4, identify items whose average net profit exceeds 90% of the baseline average net profit (computed over store-4 sales with NULL address key, grouped by store). Rank these items in ascending order of average net profit and again in descending order, taking the top 10 of each. Join the two lists by rank and output rank, the product from the ascending list (column 'best_performing'), and the product from the descending list (column 'worst_performing').


## materialized_store_returns_lost_sales_analysis

For each customer, sum (sale quantity − return quantity) × sale price for store sales that have at least one matching store return with reason description 'reason 28'. Output customer id and the sum.


## materialized_customer_yearly_sales_web_vs_store

Find customers whose year-over-year web-sales growth ratio (2002 over 2001) is larger than their year-over-year store-sales growth ratio. Sales are measured as ext_list_price minus ext_discount_amt; only customers with positive sales in 2001 in both channels are considered.


## materialized_channel_sales_by_return_reason

Across all three channels (store, web, catalog), compute the count and total ext_sales_price of sales where a channel-specific key is NULL — store sales with NULL ss_store_sk, web sales with NULL ws_ship_customer_sk, catalog sales with NULL cs_ship_addr_sk — grouped by channel, the literal name of the null-checked column, year, quarter-of-year, and item category.


## materialized_store_electronics_sales_by_hour

For each year × item-category combination, calculate the total extended sales price of store transactions in November 2000 for items with manager id 1. Sort the results by the total sales price in descending order.


## materialized_monthly_inventory_variance_by_warehouse

Iteration 1: For each item × warehouse × month-of-year in 2001, compute the mean, standard deviation, and coefficient of variation (stddev/mean) of inventory quantity on hand. Iteration 2: Restrict to combinations whose coefficient of variation exceeds 1.0, then pair (self-join) each January (moy=1) record with the corresponding February (moy=2) record for the same item and warehouse, reporting the mean and coefficient of variation for both months.


## materialized_store_item_category_monthly_ranking

For each manufacturer × quarter-of-year combination, compute the total store sales price and the average quarterly sales (window-averaged per manufacturer) for items matching specific category/class/brand combinations (Books/Children/Electronics with given classes and brands, OR Women/Music/Men with given classes and brands), over a 12-month window (d_month_seq 1200-1211). Return rows whose absolute deviation of quarterly sales from the average exceeds 10% of the average.


## materialized_store_returns_by_reason_and_category

For items returned during the calendar weeks containing 2000-06-30, 2000-09-27, or 2000-11-17, compute the total return quantity per item in each of the three channels (store, catalog, web). Restrict to items that have returns in all three channels. Output the item id, each channel's return quantity, each channel's deviation expressed as (channel_qty / total) / 3 × 100, and the average of the three channels' return quantities.


## materialized_web_returns_by_state_and_reason

Produce a count of distinct web-sales order numbers, the total extended shipping cost, and the total net profit, for web orders shipped during a 60-day period from 1999-02-01 to 1999-04-02 to customers in Illinois (IL), via the web site whose company name is 'pri', where the order was filled from more than one warehouse (the same order_number has rows from at least two distinct warehouses) AND the order was returned (the order_number appears in web_returns).


## materialized_catalog_call_center_monthly_sales

For each item category × brand × call center in 1999, compute the monthly catalog sales (sum of cs_sales_price), the average monthly sales for the year, the previous month's sales (psum), and the following month's sales (nsum) — using a date window covering 1999 plus December 1998 and January 2000 to provide neighbor months. Restrict to combinations where the absolute deviation of the month's sales from the average exceeds 10% of the average. Output category, brand, call center name, year, month, average monthly sales, current month's sum_sales, psum, and nsum, sorted by (sum_sales − avg_monthly_sales) and call center name.


## materialized_top_customers_cross_channel_purchases

Identify 'frequently sold' store items that were sold more than 4 times on any single day during four consecutive years (2000-2003). Compute the maximum total store-sales amount (quantity * sales_price) made by any single customer over those four years. Identify 'best store customers' as those whose total store sales exceed 50% of that maximum. Then, in February 2000, compute the total catalog-sales and web-sales (quantity * list_price), unioned together and grouped by customer last name and first name, made by these best customers buying these frequent items.


## materialized_weekly_store_sales_by_day

For each store and each pair of corresponding weeks 52 weeks apart (one in d_month_seq 1212-1223 and the other in 1224-1235), compute the ratio of weekly store sales price by day of the week (Sunday through Saturday) of the earlier week to the later week. Report store name, store id, the earlier week's sequence, and the seven day-by-day ratios.


## materialized_store_brand_holiday_season_sales

For store sales in November 1999 of items with manager id 28, calculate the total extended sales price grouped by brand id and brand. Order results by total sales price descending.


## materialized_customers_with_large_return_amounts

List all customers living in 'Edgewood' city whose household income band's lower bound is at least 38,128 and upper bound is at most 88,128 (= 38128+50000), and who have at least one store-returns record matching the customer's demographics. Output customer id and concatenated 'last_name, first_name'.


## materialized_store_sales_city_demographics_analysis

For 'out-of-town' store purchases (where the customer's current city differs from the city of the address used at time of purchase), report per ticket: customer name, customer's current city, the bought city (address-at-purchase city), ticket number, total coupon amount, and total net profit. Restrict to: store sales on weekends (Saturdays or Sundays) during 1999, 2000, or 2001, in stores located in cities 'Fairview' or 'Midway', by customers with dependent count = 4 OR vehicle count = 3.


## materialized_store_gross_margin_by_category

Compute the store-sales gross profit margin (sum of net profit divided by sum of extended sales price) for items sold in stores in Tennessee (TN) during 2001, grouped at three rollup levels: per (category, class), per category (class set to null), and grand total (both null). Rank the gross margin in ascending order within each parent group, and include the location-hierarchy level.


## materialized_store_item_quarterly_sales_ranking

For store sales over a 12-month period (d_month_seq 1200 to 1211), compute the total sales (sum of sales_price × quantity) using an 8-dimensional ROLLUP across (category, class, brand, product name, year, quarter-of-year, month-of-year, store id). For each grouping, rank by total sales descending within category, returning rows whose rank within category is at most 100.


## materialized_top_item_families_by_channel

Compute the monthly extended sales price total per manufacturer for items in the Electronics category, sold in May 1998 to customers in time zone GMT offset -5, summed across all three channels (store, catalog, web). Output manufacturer id and total sales (sum of extended sales prices), sorted by total sales.


## materialized_catalog_excess_discount_revenue

Compute the total extended discount amount for catalog sales of items from a specific manufacturer (manufact_id 977) over a 90-day period starting 2000-01-27, including only sales whose discount exceeded 130% of the average discount of the same item in the same period.


## materialized_store_brand_sales_by_manager

Select the top revenue-generating brands and manufacturers (by total extended sales price) of items bought from stores in November 1998 with manager id 8, where the customer's zip code (first 5 digits) does not match the store's zip code.


## materialized_store_revenue_by_zip_code

Compute the net profit, by store name, for store sales in Q2 1998 where the store's zip-code prefix (first two digits) matches the prefix of any of 400 specified zip codes that also have more than 10 preferred customers residing there.


## materialized_catalog_sales_by_gender_and_geography

Compute the average quantity, list price, coupon amount, sales price, net profit, birth year, and number of dependents for all items purchased through catalog sales in 1998 by female customers with 'Unknown' education status who were born in months January, February, June, August, September, or December and live in states MS, IN, ND, OK, NM, or VA. Group results using ROLLUP on item, country, state, and county.


## materialized_unique_customers_across_all_channels

Count the number of distinct (customer last name, first name, date) tuples that appear in store_sales AND catalog_sales AND web_sales (i.e., the same customer name made purchases in all three channels on the same date), within a 12-month period (d_month_seq 1200–1211).


## materialized_web_catalog_weekly_sales_comparison

Report the ratios of weekly web and catalog sales increases from one year (2001) to the next year (2002) for each week. That is, compute the increase of Monday, Tuesday, ... Sunday sales from one year (2001) to the following (2002).


## materialized_store_sales_count_by_hour_of_day

Count store-sales transactions at the store named 'ese' broken into 8 half-hour time-of-day buckets (8:30-9, 9-9:30, 9:30-10, 10-10:30, 10:30-11, 11-11:30, 11:30-12, 12-12:30), where the customer's household demographics fit one of three profiles: dependent count 4 with vehicle count ≤ 6, dependent count 2 with vehicle count ≤ 4, or dependent count 0 with vehicle count ≤ 2. Return all eight counts as a single row.


## materialized_store_customers_by_ticket_size_and_county

List customers (last name, first name, salutation, preferred-customer flag), their ticket number, and the item count per ticket, where: household buy potential is 'Unknown' or '>10000', dependent-count to vehicle-count ratio is greater than 1 (vehicle count > 0), the purchase was in stores located in Orange County, Bronx County, Franklin Parish, or Williamson County during 1999, 2000, or 2001 on the first two days of any month, and the ticket has between 1 and 5 items.


## materialized_web_orders_pending_by_ship_time

For web sales orders shipped during a 12-month period (d_month_seq 1200 to 1211), count orders bucketed by ship-time (ship date − sale date): up to 30 days, 31-60, 61-90, 91-120, and more than 120 days. Group by the first 20 characters of the warehouse name, ship-mode type, and web site name.


## materialized_web_orders_by_ship_date

Produce a count of distinct web-sales order numbers, the total extended shipping cost, and the total net profit, for web orders shipped during a 60-day period from 1999-02-01 to 1999-04-02 to customers in Illinois (IL), via the web site whose company name is 'pri', where the order was filled from more than one warehouse (the same order_number has rows from at least two distinct warehouses) and the order was not returned.


## materialized_web_to_store_sales_ratio_by_hour

Compute the ratio of the number of web sales transactions whose sold-time falls in t_hour 8 or 9 (morning) to those whose t_hour falls in 19 or 20 (evening), for customers with household dependent count = 6 buying via web pages whose character count is between 5000 and 5200. Output the AM/PM ratio.


## materialized_demographics_avg_quantity_and_price

Compute the average quantity, list price, coupon amount, and sales price for promotional items sold in stores in 2000 where the promotion is not offered by email or by an event. Restrict the results to male, single, college-educated customers.


## materialized_store_item_category_monthly_sales

For each manager × month-of-year combination over a 12-month period (d_month_seq 1200 to 1211), compute the total store-sales price and the average monthly sales for that manager (averaged over months). Restrict items to specific category/class/brand combinations (Books/Children/Electronics with given classes and brands, OR Women/Music/Men with given classes and brands). Return only rows where the absolute deviation of the month's sales from the manager's average exceeds 10% of the average.


## materialized_store_catalog_web_item_hourly_revenue

Compute the total extended sales price by brand and time-of-day (hour, minute) across all three sales channels (web, catalog, store) for items with manager id 1 sold during 'breakfast' or 'dinner' meal time in November 1999. Sort by total sales price descending.


## materialized_store_sales_net_profit_by_color

For store sales of peach-colored items in market id 8 where the same ticket also appears in store returns (i.e., the item was both bought and returned), the customer's birth country differs from the upper-case of their current country of residence, and the customer's zip code matches the store's zip code: list each (customer last name, first name, store name) and the sum of net-paid amounts, including only combinations whose sum of net paid exceeds 5% of the overall average net-paid (averaged over all such customer × store × state × color × item-attribute groups).


## materialized_store_sales_count_by_time_of_day

Compute the count of store-sales transactions at the store named 'ese' to customers with household dependent count = 7, made during the half-hour from 20:30 to 21:00 (t_hour=20 AND t_minute≥30).


## materialized_channel_net_profit_comparison

Report extended sales (sum of ext_sales_price), returns (sum of return amount), and net profit (net_profit minus net_loss, with NULL losses treated as 0) in the store, catalog, and web channels for a 30-day window from 2000-08-23 to 2000-09-22, restricted to items with current price greater than $50 and promotions NOT advertised on television. Roll up results by sales channel and channel-specific identifier (store id for store sales, catalog page id for catalog sales, web site id for web sales).


## materialized_catalog_returns_by_call_center

Display total catalog-returns net loss in November 1998 grouped by call center id, call center name, manager, marital status, and education status. Restrict to customers who are either married with 'Unknown' education status OR widowed with 'Advanced Degree' education status, whose household buy potential starts with 'Unknown', and whose current address is in time zone GMT offset -7. Sort by total net loss descending.


## materialized_customer_demographics_by_state

For groups of customers grouped by state, gender, marital status, dependent count, employed-dependent count, and college-dependent count, who have purchased from stores AND from either the catalog or the web during the first three quarters of 2002, report: state, gender, marital status, dependent count with its min/max/avg, employed-dependent count with its min/max/avg, and college-dependent count with its min/max/avg. The count of customers in the group is displayed three times to emulate a reporting-tool scenario.


## materialized_web_items_excess_discount_revenue

Compute the total extended discount amount on web sales of items from manufacturer 350 over a 90-day period from 2000-01-27 to 2000-04-26, including only sales whose extended discount exceeded 130% of the average extended discount for the same item over the same period.


## materialized_store_returns_duration_analysis

Get all items that were sold in stores in September 1999, returned by the same customer (matching ticket and item) in months September through December 1999, and re-purchased by the same customer through the catalog channel in the years 1999, 2000, or 2001. For these items, compute the total store-sales quantity, total store-returns quantity, and total catalog-sales quantity, grouped by item and store.


## materialized_customer_returns_by_state_web

Find customers and their detailed customer data who currently live in Georgia (GA) and who have returned items they bought on the web in 2002 for a total return amount more than 20% higher than the average customer's total return amount in the same return-address state. Order the output by customer detail columns.


## materialized_catalog_orders_by_ship_mode_and_county

Report the number of distinct orders, total shipping costs, and total net profits from catalog sales shipped during a 60-day period starting 2002-02-01, where the order's ship address is in Georgia (GA), the order's call center is in Williamson County, the order was filled from an alternate warehouse (i.e., the same order has rows from at least two different warehouses), and the order was not returned.


## materialized_catalog_sales_by_coupon_and_category

Compute the average quantity, list price, coupon amount, and sales price per item, for promotional items sold through the catalog channel in 2000 where the promotion was not offered by email or by an event. Restrict the results to male, single, college-educated customers.


## materialized_store_promotional_sales_ratio

Compute the total store-sales extended price from promotions (where the promotion channel is direct-mail, email, or TV), the total store-sales extended price overall, and their ratio (promotions / total × 100), restricted to category 'Jewelry' in November 1998, with both the customer and the store in time zone GMT offset -5.


## materialized_cross_category_item_sales_analysis

Identify items (by brand, class, category) sold in all three sales channels (store, catalog, web) over a three-year window (1999 to 2001). Compute the average of quantity * list price across all sales of these items in all three channels during those years (the 'average sale'). Then, for these items in November 2001 (month 11 of year 1999+2), compute the total sales (quantity * list_price) and total number of sales rolled up for each channel, brand, class, and category — including only those (channel, brand, class, category) groups whose total sales exceeded the average sale.


## materialized_customer_count_by_store_ticket_size

List customers with buy potential '>10000' or 'Unknown' whose dependent-count to vehicle-count ratio exceeds 1.2 (with vehicle count > 0), who made store purchases (with between 15 and 20 items per ticket) in the beginning (days 1-3) or end (days 25-28) of any month during 1999, 2000, or 2001, in stores located in Williamson County. Show customer name fields, preferred-customer flag, ticket number, and item count per ticket.


## materialized_catalog_customer_returns_by_state

Find customers and their detailed customer data who currently live in Georgia (GA) and who have returned items bought from the catalog channel in 2000 for a total return amount (including tax) more than 20% higher than the average customer's total return amount in the same return-address state. Order the output by customer details.


## materialized_store_sales_by_education_and_state

Calculate the average sales quantity, average extended sales price, average extended wholesale cost, and total extended wholesale cost for store sales in 2001 across different customer types defined by combinations of marital status (Married/Single/Widowed), education status (Advanced Degree/College/2-yr Degree), household dependent count, sales price range, customer state (TX/OH/OR/NM/KY/VA/MS), and net-profit range.


## materialized_store_catalog_web_category_sales

Compute the total monthly extended sales price for items in the 'Music' category sold in September 1998 across all three sales channels (store, catalog, and web) to customers residing in time zone GMT offset -5. Group sales by item id (summed across channels) and sort the output by item id and total sales amount.


## materialized_cross_channel_item_sales_comparison

Retrieve items whose extended sales revenue was approximately equivalent (within ±10% of each other) across all three channels — store, catalog, and web — during the calendar week containing 2000-01-03. For each such item, output the item id, the per-channel revenues (store, catalog, web), each channel's revenue as a percentage of the cross-channel average (×100), and that average.


## materialized_store_sales_by_list_price_range

Calculate the average list price, count of non-null list prices, and count of distinct list prices for six store-sales buckets. Each bucket is defined by a quantity range (0-5, 6-10, 11-15, 16-20, 21-25, 26-30) AND at least one of: a list-price range, a coupon-amount range, or a wholesale-cost range (each range with bucket-specific bounds).


## materialized_catalog_web_shipping_revenue_by_month

Compute web and catalog sales (price × quantity) and net paid (net_paid × quantity) by warehouse. Report figures for each month (January through December) of 2001, restricted to sales whose sold-time falls within an 8-hour window (t_time from 30838 to 59638 seconds) and whose ship carrier is 'DHL' or 'BARIAN'. Group by warehouse name, square footage, city, county, state, country, ship carriers (literal 'DHL,BARIAN'), and year. Also report monthly sales per warehouse square foot.


## materialized_web_sales_by_zip_and_category

Report the total web sales price grouped by customer zip code and city, for sales in Q2 2001 where the customer's zip-code prefix (first 5 digits) is in 9 specific zip prefixes, OR the item's id matches one of 10 specific items (item_sk 2, 3, 5, 7, 11, 13, 17, 19, 23, 29).


## materialized_customer_count_by_market_and_demographics

Count customers grouped by gender, marital status, education status, purchase estimate, credit rating, dependent count, employed-dependent count, and college-dependent count, who live in 5 specified counties (Rush, Toole, Jefferson, Dona Ana, La Porte) and have purchased from stores AND from either the web or catalog channel during the first four months (January–April) of 2002.


## materialized_avg_inventory_by_warehouse_and_item

For each product name, brand, class, and category, calculate the average inventory quantity on hand over a 12-month period (d_month_seq from 1200 to 1211). Roll up the results by product name, brand, class, and category.


## materialized_channel_sales_return_comparison

For year 2000, find (item, customer) combinations whose non-returned store sales (where there is no matching store_return) are paired with at least one non-returned web or catalog sale. For each such combination report the year, item, customer, the ratio of store sales quantity to the sum of (web + catalog) sales quantities, store quantity, store wholesale cost, store sales price, the combined other-channel quantity, wholesale cost, and sales price. Order by year, item, customer, then store metrics descending, then other-channel metrics, then ratio.


## materialized_state_customers_above_avg_sales

List all the states with at least 10 customers who during January 2001 bought items in stores with a current price at least 20% higher than the average current price of items in the same category.



# business.sqlite — Schema Description

## Overview

`business.sqlite` is a business database containing companies, employees, and salary records.

---

## Tables

### `geolocation`

Maps zip code prefixes to geographic coordinates, city names, and state codes.

The table is accurate and fully clean — anything that may appear anomalous (e.g., coordinates that seem far from the state's typical region) is valid data and should not be treated as errors. Use all data in this table as correct and reliable.

| Column | Type | Description |
|---|---|---|
| `geolocation_zip_code_prefix` | INTEGER | 5-digit CEP prefix (00001–99999) |
| `geolocation_lat` | REAL | Latitude in decimal degrees |
| `geolocation_lng` | REAL | Longitude in decimal degrees |
| `geolocation_city` | TEXT | City name (lower-case; may include accent variants) |
| `geolocation_state` | TEXT | 2-letter state code |

**Notes**
- No primary key; a zip prefix may appear in multiple rows (different lat/lng points within the same postal zone).
- The same ZIP code prefix may correspond to multiple city names (due to accent variants or genuinely different neighborhoods within the same zone). The latitude and longitude for a given (zip_code_prefix, state, city) are determined from rows in the geolocation table that exactly match all three attributes. If multiple matches exist, use the average of their coordinates as the location.


---

### `company`

One row per company.

| Column | Type | Constraints | Description |
|---|---|---|---|
| `company_id` | INTEGER | PRIMARY KEY | Sequential integer identifier |
| `company_city` | TEXT | NOT NULL | City where the company is located |
| `company_state` | TEXT | NOT NULL | 2-letter state code |
| `company_zip_code_prefix` | INTEGER | NOT NULL | Zip prefix of the company's address; must exist in `geolocation` |
| `wfh_policy` | INTEGER | NOT NULL | `1` = company allows remote work; `0` = on-site only |
| `salary_raise_rate` | REAL | NOT NULL | Annual salary raise rate |
| `salary_raise_interval` | INTEGER | NOT NULL | Years between raises |
| `base_salary` | INTEGER | NOT NULL | Starting salary for new hires (BRL) |
| `num_employees` | INTEGER | NOT NULL | Number of employees |
| `avg_employee_age` | REAL | NOT NULL | Average age across all employees of this company |

---

### `employee`

One row per employee.

| Column | Type | Constraints | Description |
|---|---|---|---|
| `eid` | INTEGER | PRIMARY KEY | Sequential integer identifier |
| `cid` | INTEGER | NOT NULL, FK → `company(company_id)` | Employer company |
| `age` | INTEGER | NOT NULL | Employee's age |
| `email` | TEXT | NOT NULL, UNIQUE | Email address |
| `phone` | TEXT | NOT NULL | Mobile phone |
| `gender` | TEXT | NOT NULL | `'F'` or `'M'` |
| `address_city` | TEXT | NOT NULL | Employee's home city |
| `address_state` | TEXT | NOT NULL | Employee's home state (2-letter code) |
| `address_zip_code_prefix` | INTEGER | NOT NULL | Employee's home zip prefix |
| `avg_annual_salary` | REAL | NOT NULL | Average annual salary for this employee |


**Notes**
- If remote work is allowed, employees may live anywhere. Otherwise, they must reside within 100 km of their company.


### `salary`

One row per (employee, year).

| Column | Type | Constraints | Description |
|---|---|---|---|
| `employee_id` | INTEGER | NOT NULL, FK → `employee(eid)` | Owning employee |
| `year` | INTEGER | NOT NULL | Calendar year |
| `annual_salary` | REAL | NOT NULL | Gross annual salary in BRL for that year |
| *(composite PK)* | | PRIMARY KEY (`employee_id`, `year`) | One row per employee per year |

**Notes**:
- Annual fluctuation: In addition to scheduled salary raises, small variations of annual salary are normal.
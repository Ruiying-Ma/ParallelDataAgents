## geolocation
This is the same table stored in E_commerce.sqlite. Before using it, first clean it (if necessary) to ensure that there is no anomaly (e.g., duplicates, conflicts)
geolocation_zip_code_prefix
geolocation_lat
geolocation_lng
geolocation_city
geolocation_state

## salary
employee_id: referencing to employee.eid
year: four digit year
annual_salary: a float number of the total annual salary of the employee in this year

*Requirement*:
- For each employee, he/she has exactly one annual salary entry for each year in between [2025-(age-22), 2025]
- The annual salary for each employee increases by the salary_raise_rate of his/her company every salary_raise_interval years; within each raise interval period, the annual salaries float by [-1%, 1%]
- For each employee, the first year's annual salary approximates the base salary of his/her company, with a [-1%, 1%] float


## employee
eid: employee's unique identifier
cid: company's unique identifier; reference company.company_id
age: employee's age; must be in-between [22, 70]
email: must be real-world like (e.g., must have real domain names)
phone: must be real-world like (must be a valid phone number according to the employee address)
gender: F or M
address_city
address_state
address_zip_code_prefix
avg_annual_salary: the salary of this employee averaged across years (match the salary table)

*Requirement*:
- email: no duplicates; unique for every employee
- address_city, address_state, and address_zip_code_prefix must match geolocation table
- avg_annual_salary must be consistent with salary table
- if a company allows wfh, ~35% of the employees can be at arbitrary addresses, and for the remaining employees, their address distance to the company's address must be within 1-hour drive (estimate using the geolocation table)
- if a company doens't allow wfh, all employees address distance to the company's address must be within 1-hour drive


## company
company_id: company's unique identifier
wfh_policy: whether the company supports wfh
company_city
company_state
company_zip_code_prefix
salary_raise_rate: a float number in between [0.05, 0.15]
salary_raise_interval: an integer in between [5, 8]
base_salary: an integer in between [8,000, 280,000]; the distribution should reflect real-world distribution (e.g., zipf, where lower base salary is more common)
num_employees: the number of employees (match the employee table)
avg_employee_age: the average age of the employees (match the employee table)

*Requirment*
- company_city, company_state, company_zip_code_prefix must match geolocation table
- larger salary_raise_rate should have larger salary_raise_interval
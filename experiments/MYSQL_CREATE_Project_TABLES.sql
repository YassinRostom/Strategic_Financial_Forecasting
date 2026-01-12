-- Create db and select Schema
create database gea_customer_payments
;
use gea_customer_payments
;
-- 1. Create table for openstat_description
create table gea_customer_payments.openstat_description (
	openstat VARCHAR(10) PRIMARY KEY,
    action_taken MEDIUMTEXT,
    def MEDIUMTEXT
)
;
-- 2. Load data into openstat_description
LOAD DATA INFILE "C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/openstat_description.csv"
INTO TABLE gea_customer_payments.openstat_description
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
;
-- 3. Create table for openstat_action_owner
create table gea_customer_payments.openstat_action_owner (
	status_description TINYTEXT,
    openstat VARCHAR(10) PRIMARY KEY,
    action_owner TINYTEXT,
    process_point TINYTEXT
)
;
-- 4. Load data into openstat_action_owner
LOAD DATA INFILE "C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/openstat_action_owner.csv"
INTO TABLE gea_customer_payments.openstat_action_owner
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS
;
-- 5. Create table for past_due
create table gea_customer_payments.past_due (
new_status TINYTEXT,
updated_category TINYTEXT,
invoice_number VARCHAR(20),
invoice_type VARCHAR(10),
invoice_status_code VARCHAR(10),
po_number VARCHAR(20),
customer_code VARCHAR(20),
customer_group TINYTEXT,
customer_name TINYTEXT,
sales_region VARCHAR(50),
country_name VARCHAR(50),
corp_region_name VARCHAR(50),
color VARCHAR(20),
carc_flag VARCHAR(10),
customer_type VARCHAR(50),
open_amount VARCHAR(20),
total_pd VARCHAR(20),
commited_to_pay_in_month VARCHAR(20),
curent VARCHAR(20),
cd_in_month VARCHAR(20),
cd_nxt_month VARCHAR(20),
range_01_30 VARCHAR(20),
range_31_60 VARCHAR(20),
range_61_90 VARCHAR(20),
range_91_180 VARCHAR(20),
range_181_365 VARCHAR(20),
over_365 VARCHAR(20),
original_amount VARCHAR(20),
invoice_date VARCHAR(20),
due_date VARCHAR(20),
ship_date VARCHAR(20),
days_past_due VARCHAR(20),
forecasted_payment_date VARCHAR(20),
collector_name VARCHAR(50),
dispute_number VARCHAR(20),
dispute_amount VARCHAR(20),
dispute_date VARCHAR(20),
dispute_target_date VARCHAR(20),
dispute_owner VARCHAR(50),
dispute_closure_date VARCHAR(20),
dispute_reason_code VARCHAR(50),
dispute_status VARCHAR(50),
actual_day_closed VARCHAR(20),
fiscal_month VARCHAR(20),
av_department_description VARCHAR(20),
av_division VARCHAR(20),
site VARCHAR(50),
av_platform VARCHAR(50),
transaction_type_code VARCHAR(10),
receivable_type VARCHAR(20),
av_company_code VARCHAR(20),
bill_to_location VARCHAR(50),
customer_account_manager VARCHAR(10),
past_due_bucket VARCHAR(50),
subcode_desc VARCHAR(50),
openstat VARCHAR(20),
sp_date VARCHAR(20),
sp MEDIUMTEXT,
collector_expected_payment_date VARCHAR(50),
dispute_amount2 VARCHAR(20),
dispute_date2 VARCHAR(20),
arc_closure_date VARCHAR(20),
dispute_owner2 VARCHAR(50),
dispute_status2 VARCHAR(50),
cc_msg MEDIUMTEXT,
lookup VARCHAR(50),
disputes_flag VARCHAR(20),
pd_cd_in_qtr VARCHAR(50),
amt_in_000s VARCHAR(50),
dispute_dollar_symbol VARCHAR(20),
lockheed_platform_no VARCHAR(20),
gecars_collector VARCHAR(50),
legacy_customer_code VARCHAR(20),
lockheed_customer_line_item_no VARCHAR(20),
gecars_cust_number VARCHAR(20),
customer_line_item VARCHAR(50),
organisation VARCHAR(20),
platform VARCHAR(50),
order_type VARCHAR(50),
inv_type VARCHAR(20),
service_request_ref VARCHAR(20),
sales_order VARCHAR(50),
repair_order_number VARCHAR(20),
common_name MEDIUMTEXT,
airline_customers VARCHAR(20),
sales_director VARCHAR(50),
bga_unison_mike_wilking_org VARCHAR(20),
usg_comments VARCHAR(50),
in_gecars VARCHAR(10),
do_number VARCHAR(20),
project_number VARCHAR(20),
org_code VARCHAR(20),
sales_channel VARCHAR(20),
delivery_number VARCHAR(20),
delivery_detail VARCHAR(50),
dispute_comb VARCHAR(50),
dispute_high_level_category VARCHAR(50),
dispute_days VARCHAR(20),
dispute_bucket VARCHAR(20),
sales_director_unison TINYTEXT,
oe_or_am VARCHAR(50),
unison_customer_code_updated VARCHAR(50),
pl VARCHAR(50),
cmt_number VARCHAR(50),
industrial_owner_name VARCHAR(50),
category TINYTEXT,
timestamp VARCHAR(50),
business_area VARCHAR(50),
disputed_all_ar VARCHAR(50),
disputed_past_due VARCHAR(50),
disputed_not_past_due VARCHAR(50),
payment_term VARCHAR(50),
past_dues VARCHAR(20)
)
;
-- 6. Load data into past_due
LOAD DATA INFILE "C:/ProgramData/MySQL/MySQL Server 8.0/Uploads/past_due.csv"
INTO TABLE gea_customer_payments.past_due
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 ROWS;
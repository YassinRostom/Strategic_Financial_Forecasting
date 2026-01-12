import numpy as np
import pandas as pd
from mysql.connector import connect

from prefect import flow, task
from main.etl.prefect_log import logger

class db_connector:
    def __init__(self,db_name):
        '''
            MySQL database profile settings
        '''
        self.host = "localhost" 
        self.user = "root"
        self.password = "Fato2025f"
        self.database = db_name
        self.connection = None

    def connect(self):
        '''
            Connect to MySQL database
        '''
        self.connection = connect(
            host=self.host,
            user=self.user,
            password=self.password,
            database=self.database
        )

        logger().info(f"Successful Connection = {self.connection}")
        print(f"\nSuccessful Connection = {self.connection}")
      
    def fetch_data(self, mysql_query):
        '''
            fetch and return database table data (rows) in a lst
            parameters:
                mysql_query (str): MySQL query to select the required columns from the required table
            return:
                lst_table_data (lst of tuples): selected table data (rows)
        '''
        db_cursor = self.connection.cursor()
        db_cursor.execute(mysql_query)
        lst_table_data = db_cursor.fetchall() # return table data (rows) in a list of tuples
        
        return lst_table_data
        
    def close(self):
        '''
            close database connection
        '''
        self.connection.close()

@task
def extract_openstat_action_owner():
    '''
        Extract the data from the openstat_action_owner in the data warehouse (MySQL)

        return:
            lst_openstat_action_owner (lst of tuples)
    '''
    try:

        # Connect to MySQL database using a connector
        mysql = db_connector("gea_customer_payments")
        mysql.connect()

        # SQL Query to read openstat_action_owner table
        query_openstat_action_owner = """
                select openstat,
                    action_owner,
                    process_point
                from gea_customer_payments.openstat_action_owner
                """
        # Run the SQL Query and fetch the data
        lst_openstat_action_owner = mysql.fetch_data(query_openstat_action_owner)

        # Close MySQL db connection
        mysql.close()

        logger().info("Successful extract openstat_action_owner table from MySQL into => lst_openstat_action_owner")
        print("Successful extract openstat_action_owner table from MySQL into => lst_openstat_action_owner")
        print("===============================================================================")

        return lst_openstat_action_owner # return a lst of tuples that contain data

    except Exception as e:
        logger().critical(f"{e}")
        print(e)

@task
def extract_openstat_description():
    '''
        Extract the data from the openstat_description in the data warehouse (MySQL)

        return:
            lst_openstat_description (lst of tuples)      
    '''
    try:
        # Connect to MySQL database using a connector
        mysql = db_connector("gea_customer_payments")
        mysql.connect()

        # SQL Query to read openstat_description table
        query_openstat_description = """
                select  openstat,
                        action_taken,
                        def
                from gea_customer_payments.openstat_description
                """
        
        # Run the SQL Query and fetch the data
        lst_openstat_description = mysql.fetch_data(query_openstat_description)

        # Close MySQL connection
        mysql.close()

        logger().info("Successful extract openstat_description table from MySQL into => lst_openstat_description")
        print("Successful extract openstat_description table from MySQL into => lst_openstat_description")
        print("===============================================================================")
        
        return lst_openstat_description # return a lst of tuples that contain data

    except Exception as e:
        logger().critical(f"{e}")
        print(e)

@task
def extract_past_due():
    '''
        Extract the data from the past_due in the data warehouse (MySQL)

        return:
            lst_past_due (lst of tuples)     
    '''
    try:
        # Connect to MySQL database using a connector
        mysql = db_connector("gea_customer_payments")
        mysql.connect()        

        # SQL Query to read past_due table
        query_past_due = """
                select new_status,
                    invoice_number,
                    customer_code,
                    customer_group,
                    customer_name,
                    sales_region,
                    country_name,
                    corp_region_name,
                    customer_type,
                    open_amount,
                    total_pd,
                    commited_to_pay_in_month,
                    curent,
                    cd_in_month,
                    cd_nxt_month,
                    range_01_30,
                    range_31_60,
                    range_61_90,
                    range_91_180,
                    range_181_365,
                    over_365,
                    original_amount,
                    invoice_date,
                    due_date,
                    days_past_due,
                    collector_name,
                    dispute_number,
                    dispute_amount,
                    dispute_date,
                    dispute_target_date,
                    dispute_owner,
                    dispute_closure_date,
                    dispute_reason_code,
                    dispute_status,
                    av_division,
                    site,
                    receivable_type,
                    past_due_bucket,
                    subcode_desc,
                    openstat,
                    sp_date,
                    sp,
                    collector_expected_payment_date,
                    cc_msg,
                    disputes_flag,
                    dispute_dollar_symbol,
                    gecars_collector,
                    legacy_customer_code,
                    gecars_cust_number,
                    order_type,
                    repair_order_number,
                    common_name,
                    sales_director,
                    project_number,
                    sales_channel,
                    dispute_comb,
                    dispute_high_level_category,
                    dispute_days,
                    dispute_bucket,
                    industrial_owner_name,
                    category,
                    business_area,
                    disputed_all_ar,
                    disputed_past_due,
                    disputed_not_past_due,
                    past_dues
                from gea_customer_payments.past_due
                """

        # Run the SQL Query and fetch the data        
        lst_past_due = mysql.fetch_data(query_past_due)

        # Close MySQL connection
        mysql.close()

        logger().info("Successful extract past_due table from MySQL into => lst_past_due")
        print("Successful extract past_due table from MySQL into => lst_past_due")
        print("===============================================================================")

        return lst_past_due # return a lst of tuples that contain data

    except Exception as e:
        logger().critical(f"{e}")
        print(e)

@task
def set_df_columns_openstat_action_owner(lst_openstat_action_owner):
    '''
        Create a df and set the column names

        return:
            df_openstat_action_owner (DataFrame): A pandas DataFrame of the openstat_action_owner table in the data warehouse (MySQL)
    '''

    # Create a pandas df
    df_openstat_action_owner = pd.DataFrame(lst_openstat_action_owner)

    # Set the df column names
    df_openstat_action_owner.columns = ["openstat","action_owner","process_point"]

    return df_openstat_action_owner

@task
def set_df_columns_openstat_description(lst_openstat_description):
    '''
        Create a df and set the column names

        return:
            df_openstat_description (DataFrame): A pandas DataFrame of the openstat_description table in the data warehouse (MySQL)
    '''

    # Create a pandas df
    df_openstat_description = pd.DataFrame(lst_openstat_description)

    # Set the df column names    
    df_openstat_description.columns = ["openstat","action_taken","def"]

    return df_openstat_description

@task
def set_df_columns_past_due(lst_past_due):
    '''
        Create a df and set the column names

        return:
            df_past_due (DataFrame): A pandas DataFrame of the past_due table in the data warehouse (MySQL)
    '''

    # Create a pandas df
    df_past_due = pd.DataFrame(lst_past_due)

    # Set df column name
    df_past_due.columns = ["new_status","invoice_number","customer_code","customer_group","customer_name","sales_region","country_name","corp_region_name",
                        "customer_type","open_amount","total_pd","commited_to_pay_in_month","curent","cd_in_month","cd_nxt_month","range_01_30","range_31_60",
                        "range_61_90","range_91_180","range_181_365","over_365","original_amount","invoice_date","due_date","days_past_due","collector_name","dispute_number",
                        "dispute_amount","dispute_date","dispute_target_date","dispute_owner","dispute_closure_date","dispute_reason_code","dispute_status","av_division",
                        "site","receivable_type","past_due_bucket","subcode_desc","openstat","sp_date","sp","collector_expected_payment_date","cc_msg","disputes_flag","dispute_dollar_symbol",
                        "gecars_collector","legacy_customer_code","gecars_cust_number","order_type","repair_order_number","common_name","sales_director","project_number","sales_channel","dispute_comb",
                        "dispute_high_level_category","dispute_days","dispute_bucket","industrial_owner_name","category","business_area","disputed_all_ar","disputed_past_due","disputed_not_past_due","past_dues"]

    return df_past_due

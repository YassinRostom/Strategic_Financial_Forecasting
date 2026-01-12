import numpy as np
import pandas as pd
from main.etl.extract import db_connector

# Orchestration tools
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def get_records():
    '''
        Aim: get data from the past_due_dim and past_due_fact tables in the data mart (MySQL)
        return:
            lst_records (lst of tuples): only contains the fields required for training and developing the XGBoost ML model
    '''
    try:

        # Connect to MySQL database
        mysql = db_connector("datamart_gea_customer_payments")
        mysql.connect()

        # SQL Query to join the past_due_fact and past_due_dim tables and get the requires fields
        query = """
            SELECT fact.uuid, 
            	   invoice_number,
                   customer_name,
            	   country_name, 
            	   receivable_type, 
                   invoice_date, 
            	   due_date, 
            	   open_amount, 
            	   disputes_flag, 
            	   total_pd, 
            	   days_past_due, 
            	   past_dues 
               FROM datamart_gea_customer_payments.past_due_fact fact
            		left JOIN datamart_gea_customer_payments.past_due_dim dim
            			ON fact.uuid = dim.uuid
                """
        # Run the SQL Query and fetch the data
        lst_records = mysql.fetch_data(query)

        # Close MySQL db connection
        mysql.close()

        logger().info("Successfully got records from data mart: past_due_fact and past_due_dim")
        print("Successfully got records from data mart: past_due_fact and past_due_dim")
        print("===============================================================================")

        return lst_records # return a lst of tuples that contain the required fields

    except Exception as e:
        logger().critical(f"{e}")
        print(e)

@task
def set_df_columns(lst_records):
    '''
        Aim: create a DataFrame and set the column names
        return: df (DataFrame)
    '''

    # Create a df
    df = pd.DataFrame(lst_records)

    # Set the df column names
    df.columns = ["uuid","invoice_number","customer_name","country_name","receivable_type","invoice_date","due_date",
                  "open_amount","disputes_flag","total_pd","days_past_due","past_dues_flag"]

    return df

@task
def df_groupby(df):
    '''
        Aim: While inspecting the dataset it was determined that we have alot of rows with the same invoice number but different 
            days_past_due. That is caused because GE Employees add a new entry with an updated days_past_due value rather
            than updating the exisiting record.
            Therefore, this function groups by the invoice_number and max days_past_due to get the latest record.
        
        return:
            return: df_merge (DataFrame) with the latest record of each invoice_number
    '''
    # Group by invoice number and max days_past_due
    df_filtered = df.groupby(["invoice_number"]).agg({"days_past_due":"max"})
    df_filtered = df_filtered.reset_index()   

    # Merge the df_filtered with df to only keep the rows of intrest
    # Merge on the two columns "invoice_number" and "days_past_due" (Max)
    df_merge = pd.merge(df,df_filtered,how='inner',left_on=["invoice_number","days_past_due"],right_on=["invoice_number","days_past_due"])

    # Due to rows that have duplicated invoice_number and days_past_due the size of the df_merge is 22555 and it should be 22093 (similar to df_filtered)
    # Drop duplicates that have the same invoice_number and days_past_due
    df_merge = df_merge.drop_duplicates(subset=["invoice_number", "days_past_due"])

    return df_merge




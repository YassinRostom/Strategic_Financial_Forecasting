import numpy as np
import pandas as pd
from mysql.connector import connect, Error
from sqlalchemy import create_engine, text
from math import ceil

# Orchestration libraries
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def create_ml_table_datamart():
    '''
        Aim: Create a table in the datamart to save the ml predications 
    '''
    try:

        # Establish a connection with MySQL
        connection = connect(
            host="localhost",
            user="root",
            password="Fato2025f",
            database="datamart_gea_customer_payments"
        )

        logger().info(f"Successful Connection = {connection}")
        print(f"\nSuccessful Connection = {connection}")

        # Create a cursor instance
        db_cursor = connection.cursor()

        # MySQL Query to create ml_pred table
        sql_query = """
            create table datamart_gea_customer_payments.ml_pred (
                uuid INT PRIMARY KEY,
                invoice_number VARCHAR(20),
                customer_name TINYTEXT,
                country_name VARCHAR(50),
                receivable_type VARCHAR(20),
                invoice_date DATETIME,
                due_date DATETIME,
                open_amount DECIMAL(20,2),
                total_pd DECIMAL(20,2),
                days_past_due INT,
                past_dues_flag BOOLEAN,
                days_until_due INT,
                ml_past_dues_flag BOOLEAN,
                ml_past_dues_prob DECIMAL(20,5),
                ml_risk_status VARCHAR(20)
            )
            """
        
        # Execute MySQL Query
        db_cursor.execute(sql_query)

        logger().info("New table created = ml_pred")
        print("New table created = ml_pred")        
        print("===============================================================================")

        # Close MySQL connection
        connection.close()
    except Exception as e:
        logger().critical(f"{e}")
        print(e)

@task
def load_df_ml(df_ml_with_org):
    '''
        Aim: Load df_ml_with_org to the datamart table (ml_pred)

        Argument: df_ml_with_org (Dataframe) contains the ml predications + required columns from the orginal df
    '''

    # Enigne to connect to MySQL
    engine = create_engine("mysql+mysqlconnector://root:Fato2025f@localhost/datamart_gea_customer_payments")
    connection = engine.connect()

    # Truncate the exisiting rows in the ml_pred table
    try:
        connection.execute(text("TRUNCATE TABLE datamart_gea_customer_payments.ml_pred"))
    except Exception as e:
        logger().critical(f"{e}")
        print(e)

    logger().info("Loading df_ml_with_org into MySQL Data Mart table (ml_pred) - Inprogress...")
    print(f"\nLoading df_ml_with_org into MySQL Data Mart table (ml_pred) - Inprogress...")

    failed_row_batch = []
    failed_batch_flag = False
    insert_batch_counter = 0
    batch_size = 1000

    # Logic to insert rows in batches
    # The batch size is set to 1,000 and to improve perfomance I used method = multi
    # The one by one insertation is do-able for small tables but when tested with 
    # large tables that contain +100,000 rows it took more than 20 minutes to insert the records.
    for i in range(0,len(df_ml_with_org),batch_size):
        try:
            insert_batch_counter += 1
            df_ml_with_org.iloc[i:i+batch_size].to_sql(name="ml_pred", con=engine, if_exists='append', index=False, chunksize=batch_size, method='multi')
        except Exception as e:
            insert_batch_counter -= 1

            logger().critical(f"{e.orig}")
            print(f"Error: {e.orig}") # debug
            failed_row_batch.append(df_ml_with_org.iloc[i:i+batch_size].values.tolist()) # append failed row batch 
            failed_batch_flag = True
            
    if failed_batch_flag == True:
        # This list includes all the rows within a failed batch (1,000)
        # The challenge will be to analyse the batch and determine which rows caused the issue
        # Alternative method to debug is to insert 1 row at a time and log the rows which cause errors but that takes 20 mins

        # logger().critical(f"Failed row batches = {failed_row_batch}") # debug
        # print(f"Failed row batches = {failed_row_batch}")   # debug - list of list
        failed_batch_flag = False

    numb_batch_insert = ceil(len(df_ml_with_org)/batch_size)

    logger().info(f"Number of Batches to insert = {numb_batch_insert}")
    logger().info(f"Number of Batches inserted succesfully = {insert_batch_counter}")
    logger().info(f"Number of Batches Failed insertion = {numb_batch_insert- insert_batch_counter}")

    print(f"\nNumber of Batches to insert = {numb_batch_insert}")
    print(f"Number of Batches inserted succesfully = {insert_batch_counter}")
    print(f"Number of Batches Failed insertion = {numb_batch_insert- insert_batch_counter}")
    print("===============================================================================")
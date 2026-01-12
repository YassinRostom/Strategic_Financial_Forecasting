import numpy as np
import pandas as pd
from mysql.connector import connect, Error
from sqlalchemy import create_engine
# from sqlalchemy.exc import SQLAlchemyError
from math import ceil

# Orchestration tools
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def create_datamart_tables():
    '''
        Create data mart database and tables:
            1. Databse = datamart_gea_customer_payments
            2. Table #1: openstat_info
            3. Table #2: past_due_dim
            4. Table #3: past_due_fact
        
        Logic: Only create the database/tables if they do not exist in MySQL

        return:
            db_tables_exisit (boo): True means db exists and data is already inserted. 
                                    False means db did not exisit, so it was created and data was populated.
    '''
    try:
        # Establish a connection with MySQL (Note: db not defined)
        connection = connect(
            host="localhost",
            user="root",
            password="Fato2025f"
        )

        logger().info(f"Successful Connection = {connection}")
        print(f"\nSuccessful Connection = {connection}")

        # Create a cursor instance
        db_cursor = connection.cursor()

        # SQL Query to list avilable db
        query_show_db = "SHOW DATABASES"

        # Generate an iterator that contains all the db names
        db_cursor.execute(query_show_db)

        # Check if datamart_gea_customer_payments database exists and set the db_tables_exisit flag
        for x in db_cursor:
            if "datamart_gea_customer_payments" in x:
                db_tables_exisit = True

                logger().info("db found")
                print("db found")
                break
            else:
                db_tables_exisit = False

        # db does not exisit hence create db and tables
        if db_tables_exisit == False:
            # Execute MySQL Query to create a db
            db_cursor.execute("CREATE DATABASE datamart_gea_customer_payments")

            logger().info("New db created = datamart_gea_customer_payments")
            print(f"\nNew db created = datamart_gea_customer_payments")

            # MySQL Query to create openstate_info table
            query_create_openstate_info = """
                create table datamart_gea_customer_payments.openstat_info (
                    openstat VARCHAR(10) PRIMARY KEY,
                    action_owner TINYTEXT,
                    process_point TINYTEXT,
                    action_taken MEDIUMTEXT,
                    action_def MEDIUMTEXT
                )
                """
            
            # Execute MySQL Query
            db_cursor.execute(query_create_openstate_info)

            logger().info("New table created = openstate_info")
            print("New table created = openstate_info")

            # MySQL Query to create past_due_dim table
            query_create_past_due_dim = """
                create table datamart_gea_customer_payments.past_due_dim (
                new_status TINYTEXT,
                invoice_number VARCHAR(20),
                customer_name TINYTEXT,
                sales_region VARCHAR(50),
                country_name VARCHAR(50),
                corp_region_name VARCHAR(50),
                customer_type VARCHAR(50),
                cd_nxt_month VARCHAR(20),
                dispute_number VARCHAR(20),
                dispute_owner VARCHAR(50),
                dispute_reason_code VARCHAR(50),
                dispute_status VARCHAR(50),
                av_division VARCHAR(20),
                site VARCHAR(50),
                receivable_type VARCHAR(20),
                past_due_bucket VARCHAR(50),
                openstat VARCHAR(10),
                sp MEDIUMTEXT,
                cc_msg MEDIUMTEXT,
                gecars_collector VARCHAR(50),
                legacy_customer_code VARCHAR(20),
                gecars_cust_number VARCHAR(20),
                order_type VARCHAR(50),
                repair_order_number VARCHAR(20),
                common_name MEDIUMTEXT,
                sales_director VARCHAR(50),
                project_number VARCHAR(20),
                sales_channel VARCHAR(20),
                dispute_high_level_category VARCHAR(50),
                dispute_bucket VARCHAR(20),
                industrial_owner_name VARCHAR(50),
                category TINYTEXT,
                business_area VARCHAR(50),
                uuid INT PRIMARY KEY,
                CONSTRAINT fk_openstat FOREIGN KEY (openstat) REFERENCES openstat_info(openstat)
            )
            """
            
            # Execute MySQL Query 
            db_cursor.execute(query_create_past_due_dim)

            logger().info("New table created = past_due_dim")
            print("New table created = past_due_dim")

            # MySQL Query to create past_due_fact table
            query_create_past_due_fact = """
                create table datamart_gea_customer_payments.past_due_fact (
                    open_amount DECIMAL(20,2),
                    total_pd DECIMAL(20,2),
                    commited_to_pay_in_month DECIMAL(20,2),
                    curent DECIMAL(20,2),
                    cd_in_month DECIMAL(20,2),
                    original_amount DECIMAL(20,2),
                    invoice_date DATETIME,
                    due_date DATETIME,
                    days_past_due INT,
                    dispute_amount DECIMAL(20,2),
                    dispute_date DATETIME,
                    dispute_target_date DATETIME,
                    dispute_closure_date DATETIME,
                    sp_date DATETIME,
                    collector_expected_payment_date DATETIME,
                    disputes_flag BOOLEAN,
                    dispute_days INT,
                    disputed_past_due DECIMAL(20,2),
                    disputed_not_past_due DECIMAL(20,2),
                    past_dues BOOLEAN,
                    uuid INT,
                    unique (uuid),
                    CONSTRAINT fk_uuid FOREIGN KEY (uuid) REFERENCES past_due_dim(uuid)
                )
                """        
            
            # Execute MySQL Query
            db_cursor.execute(query_create_past_due_fact)
            
            logger().info("New table created = past_due_fact")
            print("New table created = past_due_fact")
            print("===============================================================================")

        # Close MySQL connection
        connection.close()

        return db_tables_exisit # False means the db tables were not found. Hence they have been created and populate.
                                # True means the db tables are found, so do not populate them.

    except Exception as e:
        logger().critical(f"{e}")
        print(e)

# ==================================================
# 7. Adjust the df data to be comptable with MySQL.
# ==================================================
@task
def adjust_df_openstat_to_load_into_mysql_datamart(df_openstat):
    # Convert np.nan with None
    df_openstat = df_openstat.replace(np.nan,None) 
    return df_openstat

@task
def adjust_df_past_due_fact_to_load_into_mysql_datamart(df_past_due_fact):
    # Convert np.nan with None
    df_past_due_fact = df_past_due_fact.replace(np.nan,None)
    return df_past_due_fact

@task
def adjust_df_past_due_dim_to_load_into_mysql_datamart(df_past_due_dim):
    '''
        adjust the df_past_due_dim to be compatable with MySQL
            1. Convert np.nan with None
            2. replace all "-" with None
            3. Replace df_past_due_dim openstate column "IS" with None

        parameter:
            df_past_due_dim (DataFrame)

        return:
            df_past_due_dim (DataFrame): adjusted to be compatable with MySQL
    '''
    # Convert np.nan with None
    df_past_due_dim = df_past_due_dim.replace(np.nan,None)

    # In df_past_due_dim must replace - with None becuase in this df the openstate is a FK which means it can not have a 
    # value that does not exisit in the table (openstate_info) which openstate is a PK.

    # replace all "-" with None
    df_past_due_dim["openstat"] = df_past_due_dim["openstat"].replace("-",None)

    # Replace df_past_due_dim openstate column "IS" with None
    df_past_due_dim["openstat"] = df_past_due_dim["openstat"].replace("IS",None)

    return df_past_due_dim

@task
def load_df_openstat(df_openstat):
    '''
        Load df_openstat to the datamart table 
        Note: the batch size was initially set to 10,000 but that proofed hard to trace the row which caused the error.
        Therefore, the batch was set to 1 to allow the rows which caused an error to be logged and easly traced

        parameter:
            df_openstat(DataFrame)
    '''

    # Create a sqlalchemy enigne to connect mysql db
    engine = create_engine("mysql+mysqlconnector://root:Fato2025f@localhost/datamart_gea_customer_payments")

    logger().info("Loading df_openstat into MySQL Data Mart - Inprogress...")
    print(f"\nLoading df_openstat into MySQL Data Mart - Inprogress...")

    failed_rows = []
    failed_row_flag = False
    insert_row_counter = 0

    # Logic to insert the rows into the exisitng data mart table
    for i in range(len(df_openstat)):
        try:
            insert_row_counter += 1
            df_openstat.iloc[[i]].to_sql(name="openstat_info", con=engine, if_exists='append', index=False)
            
        except Exception as e:
            insert_row_counter -= 1 # Subtract 1 because if except is executed that means the row was not inserted 

            logger().critical(f"Error: {e.orig}")
            print(f"Error: {e.orig}")
            failed_rows.append(df_openstat.iloc[i].tolist()) # append failed row
            failed_row_flag = True

    if failed_row_flag == True:
        logger().critical(f"Failed rows = {failed_rows}")
        print(f"Failed rows = {failed_rows}") # lst of lst of failed rows - rows that failed to be inserted into the table (data mart)
        failed_row_flag = False               # reset Flag

    logger().info(f"\nNumber of Rows to insert = {len(df_openstat)}")
    logger().info(f"Number of Rows inserted succesfully = {insert_row_counter}")
    logger().info(f"Number of Rows Failed insertion = {len(df_openstat) - insert_row_counter}")

    print(f"\nNumber of Rows to insert = {len(df_openstat)}")
    print(f"Number of Rows inserted succesfully = {insert_row_counter}")
    print(f"Number of Rows Failed insertion = {len(df_openstat) - insert_row_counter}")
    print("===============================================================================")

@task
def load_df_past_due_dim(df_past_due_dim):
    '''
        Load df_past_due_dim to the datamart table
        Note: The batch size is set to 10 and to improve perfomance I used method = multi
              The one by one insertation is do-able for small tables with less than 1,000 records but when tested with 
              past_due_fact which contain +100,000 rows it took more than 20 minutes to insert the records
    '''
    # Create a sqlalchemy enigne to connect mysql db
    engine = create_engine("mysql+mysqlconnector://root:Fato2025f@localhost/datamart_gea_customer_payments")

    logger().info("Loading df_past_due_dim into MySQL Data Mart - Inprogress...")
    print(f"\nLoading df_past_due_dim into MySQL Data Mart - Inprogress...")

    failed_row_batch = []
    failed_batch_flag = False
    insert_batch_counter = 0
    batch_size = 10000

    # Logic to insert rows in batches
    for i in range(0,len(df_past_due_dim),batch_size):
        try:
            insert_batch_counter += 1
            df_past_due_dim.iloc[i:i+batch_size].to_sql(name="past_due_dim", con=engine, if_exists='append', index=False, chunksize=batch_size, method='multi')
        except Exception as e:
            insert_batch_counter -= 1

            logger().critical(f"{e.orig}")
            print(f"Error: {e.orig}")
            failed_row_batch.append(df_past_due_dim.iloc[i:i+batch_size].values.tolist()) # append failed row batch 
            failed_batch_flag = True
            
    if failed_batch_flag == True:
        # This list includes all the rows within a batch which failed (10,000)
        # The challenge will be to analyse the batch and determine which rows caused the issue
        # Alternative method to debg is to insert 1 row at a time and log the rows which cause errors but that takes 20 mins

        logger().critical(f"Failed row batches = {failed_row_batch}")
        print(f"Failed row batches = {failed_row_batch}")   # list of list
        failed_batch_flag = False

    numb_batch_insert = ceil(len(df_past_due_dim)/batch_size)

    logger().info(f"\nNumber of Batches to insert = {numb_batch_insert}")
    logger().info(f"Number of Batches inserted succesfully = {insert_batch_counter}")
    logger().info(f"Number of Batches Failed insertion = {numb_batch_insert- insert_batch_counter}")

    print(f"\nNumber of Batches to insert = {numb_batch_insert}")
    print(f"Number of Batches inserted succesfully = {insert_batch_counter}")
    print(f"Number of Batches Failed insertion = {numb_batch_insert- insert_batch_counter}")
    print("===============================================================================")

@task
def load_df_past_due_fact(df_past_due_fact):
    '''
        Load df_past_due_fact into datamart
        Note: The batch size is set to 10 and to improve perfomance I used method = multi
              The one by one insertation is do-able for small tables with less than 1,000 records but when tested with 
              past_due_fact which contain +100,000 rows it took more than 20 minutes to insert the records
    '''
    # Create a sqlalchemy enigne to connect mysql db
    engine = create_engine("mysql+mysqlconnector://root:Fato2025f@localhost/datamart_gea_customer_payments")

    logger().info("Loading df_past_due_fact into MySQL Data Mart - Inprogress...")
    print(f"\nLoading df_past_due_fact into MySQL Data Mart - Inprogress...")

    failed_row_batch = []
    failed_batch_flag = False
    insert_batch_counter = 0
    batch_size = 10000

    # Logic to insert rows in batches
    for i in range(0,len(df_past_due_fact),batch_size):
        try:
            insert_batch_counter += 1
            df_past_due_fact.iloc[i:i+batch_size].to_sql(name="past_due_fact", con=engine, if_exists='append', index=False, chunksize=batch_size, method='multi')
        except Exception as e:
            insert_batch_counter -= 1

            logger().critical(f"Error: {e.orig}")
            print(f"Error: {e.orig}")
            # print(f"Error: {e.params}")
            failed_row_batch.append(df_past_due_fact.iloc[i:i+batch_size].values.tolist()) # append failed row
            failed_row_flag = True
            
    if failed_batch_flag == True:
        # This list includes all the rows within a batch which failed
        # The challenge will be to analyse the batch and determine which rows caused the issue
        # Alternative method to debg is to log 1 row at a time and log the rows which cause errors but that takes 20 mins
        logger().critical(f"Failed row batches = {failed_row_batch}")
        print(f"Failed row batches = {failed_row_batch}") # list of list
        failed_batch_flag = False

    numb_batch_insert = ceil(len(df_past_due_fact)/batch_size)

    logger().info(f"\nNumber of Batches to insert = {numb_batch_insert}")
    logger().info(f"Number of Batches inserted succesfully = {insert_batch_counter}")
    logger().info(f"Number of Batches Failed insertion = {numb_batch_insert- insert_batch_counter}")

    print(f"\nNumber of Batches to insert = {numb_batch_insert}")
    print(f"Number of Batches inserted succesfully = {insert_batch_counter}")
    print(f"Number of Batches Failed insertion = {numb_batch_insert- insert_batch_counter}")
    print("===============================================================================")

# 9. Update tables logic
# Step #1: Data Mart --> From MySQL get the max UUID and records (+ generate a df) in past_due_dim and past_due_fact tables
# Step #2: From Stagging --> get the max uuid of the df_past_due_fact and df_past_due_dim
# Step #3: Compare the UUID: If step #2 UUID > step #1 UUID, then insert new records to datamart.
# ==========================================================================================================================
# ==========================================================================================================================
@task
def update_datamart_past_due_dim(df_past_due_dim):
    '''
        Detect any new records and inserts it in the datamart in batches.
        Logic:
        1. Data Mart --> From MySQL get the max UUID and records (+ generate a df) in past_due_dim tables
        2. From Stagging --> get the max UUID of the df_past_due_dim
        3. Compare the UUID: If step #2 UUID > step #1 UUID, then insert new records to datamart.
    '''

    # Step #1: 1. Data Mart --> From MySQL get the max UUID and records in past_due_dim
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

        # SQL Query to determine the max UUID value
        db_cursor.execute("select MAX(UUID) from datamart_gea_customer_payments.past_due_dim")

        datamart_past_due_dim_max_uuid = db_cursor.fetchall()                 # returns a list of tuples like [(131569,)]
        datamart_past_due_dim_max_uuid = datamart_past_due_dim_max_uuid[0][0] # Extract the max uuid as an integer

        # SQL Query to get all the records
        db_cursor.execute("select * from datamart_gea_customer_payments.past_due_dim")
        lst_datamart_past_due_dim = db_cursor.fetchall()
        
        # Close MySQL connection
        connection.close()

        logger().info(f"Data Mart: past_due_dim max uuid = {datamart_past_due_dim_max_uuid}")
        print(f"Data Mart: past_due_dim max uuid = {datamart_past_due_dim_max_uuid}")

    except Exception as e:
        logger().critical(f"{e}")
        print(e)

    # Step #1: 2. Generate a df from the records fetched from MySQL datamart
    # generate a df of the past_due_dim table in the datamart
    df_datamart_past_due_dim = pd.DataFrame(lst_datamart_past_due_dim)

    # set df column names
    df_datamart_past_due_dim.columns = ['new_status','invoice_number','customer_name','sales_region','country_name','corp_region_name','customer_type','cd_nxt_month','dispute_number','dispute_owner','dispute_reason_code',
    'dispute_status','av_division','site','receivable_type','past_due_bucket','openstat','sp','cc_msg','gecars_collector','legacy_customer_code','gecars_cust_number','order_type','repair_order_number',
    'common_name','sales_director','project_number','sales_channel','dispute_high_level_category','dispute_bucket','industrial_owner_name','category','business_area','uuid']

    # Step #2: From Stagging --> get the max UUID
    df_stage_past_due_dim = df_past_due_dim
    df_stage_past_due_dim_max_uuid = df_past_due_dim.agg({"uuid":"max"}).to_list()[0]

    # Step #3: 1. Compare the UUID: If step #2 UUID > step #1 UUID, then insert new records to datamart.
    if df_stage_past_due_dim_max_uuid < datamart_past_due_dim_max_uuid:
        # Max uuid in stagging is less than max uuid in datamart
        logger().critical("Error: Records have been deleted from the data warehouse but still exisits in the data mart.")      
        logger().critical("Solution: Erase the exisitng past_due_dim table in the datamart and re-run the ETL Script.")
    elif df_stage_past_due_dim_max_uuid == datamart_past_due_dim_max_uuid:
        # Max uuid in stagging is equal to max uuid in datamart
        logger().info("No New records detected...")
        logger().info("Data Mart: past_due_dim is up-to-date...")
    elif df_stage_past_due_dim_max_uuid > datamart_past_due_dim_max_uuid:
        # Max uuid in stagging is greater than max uuid in datamart
        new_records = df_stage_past_due_dim_max_uuid - datamart_past_due_dim_max_uuid
        logger().info(f"New records detected in data warehouse = {new_records}")
        logger().info("Update Data mart with new records...")

        # step #3: 2. determine the new records using Anti-Join
        df_x = pd.merge(df_stage_past_due_dim,df_datamart_past_due_dim,how="left",on="uuid",indicator=True)
        df_new_records = df_x[df_x["_merge"] == "left_only"] # this dataframe contains the new records only but the columns are duplicated becuase of the join + _x/_y

        # determine the uuid of the new columns
        lst_new_records_uuid = df_new_records["uuid"].tolist()

        # Extract the new records from df_stage_past_due_dim using the UUID
        df_new_records = df_stage_past_due_dim[df_stage_past_due_dim["uuid"].isin(lst_new_records_uuid)]
        df_new_records #df that contains the new records only

        # Reset the index of the df that contains new records
        df_new_records.reset_index()

        # update the new records uuid based on the max uuid in the data mart
        for i in range(len(df_new_records)):
            df_new_records.loc[df_new_records.index[i],"uuid"] = datamart_past_due_dim_max_uuid + (i + 1)
        
        # load the new records into the datamart
        load_df_past_due_dim(df_new_records)

@task        
def update_datamart_past_due_fact(df_past_due_fact):
    '''
        Detect any new records and inserts it in the datamart in batches.
        Logic:
        1. Data Mart --> From MySQL get the max UUID and records (+ generate a df) in past_due_fact tables
        2. From Stagging --> get the max UUID of the df_past_due_fact
        3. Compare the UUID: If step #2 UUID > step #1 UUID, then insert new records to datamart.
    '''

    # Step #1: 1. Data Mart --> From MySQL get the max UUID and records in past_due_fact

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

        # SQL Query to determine the max UUID value
        db_cursor.execute("select MAX(UUID) from datamart_gea_customer_payments.past_due_fact")
        datamart_past_due_fact_max_uuid = db_cursor.fetchall()                  # returns a list of tuples like [(131569,)]
        datamart_past_due_fact_max_uuid = datamart_past_due_fact_max_uuid[0][0] # Extract the max uuid as an integer

        # SQL Query to get all the table records
        db_cursor.execute("select * from datamart_gea_customer_payments.past_due_fact")
        lst_datamart_past_due_fact = db_cursor.fetchall()
        
        # Close MySQL connection
        connection.close()

        logger().info(f"Data Mart: past_due_fact max uuid = {datamart_past_due_fact_max_uuid}")
        print(f"Data Mart: past_due_fact max uuid = {datamart_past_due_fact_max_uuid}")

    except Exception as e:
        logger().critical(f"{e}")
        print(e)


    # Step #1: 2. Generate a df from the records fetched from MySQL datamart
    df_datamart_past_due_fact = pd.DataFrame(lst_datamart_past_due_fact)

    # set df column names
    df_datamart_past_due_fact.columns = ['open_amount','total_pd','commited_to_pay_in_month','curent','cd_in_month','original_amount','invoice_date','due_date','days_past_due','dispute_amount',
    'dispute_date','dispute_target_date','dispute_closure_date','sp_date','collector_expected_payment_date','disputes_flag','dispute_days','disputed_past_due',
    'disputed_not_past_due','past_dues','uuid']

    # Step #2: From Stagging --> get the max uuid
    df_stage_past_due_fact = df_past_due_fact
    df_stage_past_due_fact_max_uuid = df_past_due_fact.agg({"uuid":"max"}).to_list()[0]

    # Step #3: 1. Compare the UUID: If step #2 UUID > step #1 UUID, then insert new records to datamart.
    if df_stage_past_due_fact_max_uuid < datamart_past_due_fact_max_uuid:
        # Max uuid in stagging is less than max uuid in datamart
        logger().critical("Error: Records have been deleted from the data warehouse but still exisits in the data mart.")      
        logger().critical("Solution: Erase the exisitng past_due_fact table in the datamart and re-run the ETL Script.")
    elif df_stage_past_due_fact_max_uuid == datamart_past_due_fact_max_uuid:
        # Max uuid in stagging is equal to max uuid in datamart
        logger().info("No New records detected...")
        logger().info("Data Mart: past_due_fact is up-to-date...")
    elif df_stage_past_due_fact_max_uuid > datamart_past_due_fact_max_uuid:
        # Max uuid in stagging is greater than max uuid in datamart
        new_records = df_stage_past_due_fact_max_uuid - datamart_past_due_fact_max_uuid
        logger().info(f"New records detected in data warehouse = {new_records}")
        logger().info("Update Data mart with new records...")

        # step #3: 2. determine the new records using Anti-Join
        df_x = pd.merge(df_stage_past_due_fact,df_datamart_past_due_fact,how="left",on="uuid",indicator=True)
        df_new_records = df_x[df_x["_merge"] == "left_only"] # this dataframe contains the new records only but the columns are duplicated becuase of the join + _x/_y

        # determine the uuid of the new columns
        lst_new_records_uuid = df_new_records["uuid"].tolist()

        # Extract the new records from df_stage_past_due_fact using the UUID
        df_new_records = df_stage_past_due_fact[df_stage_past_due_fact["uuid"].isin(lst_new_records_uuid)]
        df_new_records #df that contains the new records only

        # Reset the index of the df that contains new records
        df_new_records.reset_index()

        # update the new records uuid based on the max uuid in the data mart
        for i in range(len(df_new_records)):
            df_new_records.loc[df_new_records.index[i],"uuid"] = datamart_past_due_fact_max_uuid + (i + 1)
        
        # load the new records into the datamart
        load_df_past_due_fact(df_new_records)
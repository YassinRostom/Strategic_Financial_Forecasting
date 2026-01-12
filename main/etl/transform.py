import numpy as np
import pandas as pd
from mysql.connector import connect, Error
from sqlalchemy import create_engine
from sqlalchemy.exc import SQLAlchemyError
from math import ceil

# Orchestration tools
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def transform_openstat(df_openstat_action_owner,df_openstat_description):
    '''
        Merge the dfs to create a new df --> df_openstat
        Then, transform the data:
            1. Update Column Name as required.
            2. Remove leading and trailing spaces

        return
            df_openstat (DataFrame): A pandas dataframe of the transformed data    
    '''

    # Merge (Join) df_openstat_description and df_openstat_action_owner
    df_openstat = pd.merge(df_openstat_action_owner,df_openstat_description,how="outer",on="openstat")

    # update column name
    df_openstat = df_openstat.rename(columns={"def":"action_def"})

    # remove leading and trailing spaces
    df_openstat["openstat"] = df_openstat["openstat"].str.strip()

    logger().info("df_openstat transformed succesfully...")
    
    return df_openstat

@task
def transform_past_due(df_past_due):
    '''
        Transform the past_due table data.
            1. Fill all empty cells with np.nan (null)
            2. Remove the column customer_group from df_past_due as it contains the same data as customer_name column
            3. Remove past_due range buckets columns
            4. Cleanse the original_amount and open_amount currency columns data
            5. Cleanse and convert all column that have currency into Float64
            6. Cleanse all columns which contains numbers (obj or int)
            7. Cleanse days_past_due and dispute_days column data
            8. Transform dispute_number column data
            9. Remove subcode_desc column as it repeats the values of the dispute_reason_code column
            10. Cleanse all columns with a datetime data type
            11. Convert disputes_flag into boolean
            12. Convert past_dues into boolean
            13. Remove dispute_comb and disputed_all_ar column
            14. Remove dispute_dollar_symbol column as its similar to dispute_amount column
            15. Replace dispute_amount column data 0.0 into np.nan
            16. Remove collector_name column as it is equal to ge_cars_collector
            17. Cleanse dispute_bucket column data
            18. Remove duplicates in df_past_due
            19. Add a UUID column to use as Primary Key when spliting the past_due into a fact and dimensions table (Later in Data Modeling)
            20. Fill empty (null) invoice_number rows with a number (starting from 0) by grouping by open_amount and customer_name

        paramter:
            df_openstat (DataFrame): A pandas dataframe of the raw data 

        return:
            df_openstat (DataFrame): A pandas dataframe of the transformed data 
    '''
    # 1. Fill all empty cells with np.nan (null)
    df_past_due["invoice_number"] = df_past_due["invoice_number"].fillna(np.nan)

    # The issue is that the empty cells in the df are "" and not detetced by fillna.
    # Therefore, I have to use replace
    df_past_due = df_past_due.replace("",np.nan)

    # 2. Remove the column customer_group from df_past_due as it contains the same data as customer_name column
    df_past_due = df_past_due.drop('customer_group', axis=1)

    # 3. Remove past_due range buckets columns
    df_past_due = df_past_due.drop(["range_01_30","range_31_60","range_61_90","range_91_180","range_181_365","over_365"], axis=1)

    # 4. Cleanse the original_amount and open_amount currency columns data
    def cleanse_currency(amount):
        '''
            Cleanse the currency column data and convert the datatype from String to Float
            1. Remove leading and trailing spaces
            2. Remove $ sign
            3. Remove , 
            
            return:
                amount: as Float with 2 decimal points
        '''
        amount = amount.strip() 
        amount = amount.replace("$","")
        amount = amount.replace(",","")

        return round(float(amount),2)

    # Cleanse open_amount column data
    df_past_due['open_amount'] = df_past_due['open_amount'].apply(cleanse_currency)

    # Cleanse original_amount column data
    df_past_due['original_amount'] = df_past_due['original_amount'].apply(cleanse_currency)

    # 5. Cleanse and convert all column that have currency into Float64
    def cleanse_currency_with_null(amount):
        '''
            Cleanse and convert all columns data that have currency from strings into Float64
            1. Remove leading and trailing spaces
            2. Remove $ sign
            3. Remove , 
            4. return value as Float with 2 decimal points

            return:
                amount: as Float with 2 decimal points
        '''
        # If the amount is a string apply the cleansing routine
        if isinstance(amount,str):
            amount = amount.strip()     
            amount = amount.replace("$","")
            amount = amount.replace(",","")

        return round(float(amount),2)

    # Apply the cleanse_currency_with_null function to cleanse all the columns that contain currency data
    df_past_due['total_pd'] = df_past_due['total_pd'].apply(cleanse_currency_with_null)
    df_past_due['commited_to_pay_in_month'] = df_past_due['commited_to_pay_in_month'].apply(cleanse_currency_with_null)
    df_past_due['curent'] = df_past_due['curent'].apply(cleanse_currency_with_null)
    df_past_due['cd_in_month'] = df_past_due['cd_in_month'].apply(cleanse_currency_with_null)
    df_past_due['dispute_amount'] = df_past_due['dispute_amount'].apply(cleanse_currency_with_null)
    df_past_due['disputed_all_ar'] = df_past_due['disputed_all_ar'].apply(cleanse_currency_with_null)
    df_past_due['disputed_past_due'] = df_past_due['disputed_past_due'].apply(cleanse_currency_with_null)
    df_past_due['disputed_not_past_due'] = df_past_due['disputed_not_past_due'].apply(cleanse_currency_with_null)

    # 6. Cleanse all columns which contains numbers (obj or int)

    # Remove Trailing and leading spaces
    df_past_due["invoice_number"] = df_past_due["invoice_number"].str.strip()

    # Remove customer_code column because around 100,000 rows are empty.
    # NB: Use legacy_customer_code
    df_past_due = df_past_due.drop("customer_code", axis=1)

    # Remove Trailing and leading spaces
    df_past_due["dispute_number"] = df_past_due["dispute_number"].str.strip()
    df_past_due["legacy_customer_code"] = df_past_due["legacy_customer_code"].str.strip()
    df_past_due["gecars_cust_number"] = df_past_due["gecars_cust_number"].str.strip()
    df_past_due["repair_order_number"] = df_past_due["repair_order_number"].str.strip()
    df_past_due["project_number"] = df_past_due["project_number"].str.strip()

    # 7. Cleanse days_past_due and dispute_days column data

    # bespoke funciton for days_past_due
    def days_past_due_int(amount):
        '''
            Cleanse days_past_due column data
            Values = positive is past due and negative not yet.
            Aim: the current type of this column data is str
                1. Remove trailing and leading spaces.
                2. return as integers
            
            parameters:
                amount (str): days_past_due column data 

            return:
                amount (int): positive or negative integer value
                                
        '''
        # Check if datatype is string
        if isinstance(amount,str):
            amount = amount.strip()

        return int(amount)

    df_past_due["days_past_due"] = df_past_due["days_past_due"].apply(days_past_due_int)

    # bespoke funciton for dispute_days
    # The challenge I have with dispute_days column is that it contains 5091 np.nan which are defined as Float 
    # Hence Step #1: a speciall function will be generated to only deal with str values
    def dispute_days_str(amount):
        '''
            Transform the dispute_days_str column data that are Strings

            parameters:
                amount (str): days_past_due column data 

            return:
                amount (int): positive integer value
        '''
        if isinstance(amount,str):
            amount = amount.strip()
            amount = int(amount)

        return amount

    # Step 1: apply besoke function
    df_past_due["dispute_days"] = df_past_due["dispute_days"].apply(dispute_days_str)

    # Step 2: Convert all column into Int
    # NB: astype('Int64') because the capital I can handle missing values which were not handled by the bespke function
    df_past_due["dispute_days"] = df_past_due["dispute_days"].astype("Int64")

    # 8. Transform dispute_number column data
    # Replace 0 with null becuase the disput_number is a GE identification number
    df_past_due["dispute_number"] = df_past_due["dispute_number"].replace("0",np.nan)

    # 9. Remove subcode_desc column as it repeats the values of the dispute_reason_code column
    df_past_due = df_past_due.drop("subcode_desc", axis=1)

    # 10. Cleanse all columns with a datetime data type
    df_past_due['invoice_date'] = pd.to_datetime(df_past_due['invoice_date'], format='mixed',dayfirst=False)
    df_past_due['due_date'] = pd.to_datetime(df_past_due['due_date'], format='mixed',dayfirst=False)
    df_past_due['dispute_date'] = pd.to_datetime(df_past_due['dispute_date'], format='mixed',dayfirst=False)
    df_past_due['dispute_target_date'] = pd.to_datetime(df_past_due['dispute_target_date'], format='mixed',dayfirst=False)
    df_past_due['dispute_closure_date'] = pd.to_datetime(df_past_due['dispute_closure_date'], format='mixed',dayfirst=False)
    df_past_due['sp_date'] = pd.to_datetime(df_past_due['sp_date'], format='mixed',dayfirst=False)
    df_past_due['collector_expected_payment_date'] = pd.to_datetime(df_past_due['collector_expected_payment_date'], format='mixed',dayfirst=False)

    # 11. Convert disputes_flag into boolean
    def column_int_cast(flag):
        '''
            Convert the string (object) datatype into bool

            paramter:
                flag (str)
            return:
                flag (bool)
        '''
        if isinstance(flag,str):
            flag = flag.strip()
            if flag in "Y":
                return 1
            elif flag in "N":
                return 0
        else:
            return flag
        
    df_past_due["disputes_flag"] = df_past_due["disputes_flag"].apply(column_int_cast)

    # 12. Convert past_dues into boolean
    df_past_due["past_dues"] = df_past_due["past_dues"].apply(column_int_cast)

    # 13. Remove dispute_comb and disputed_all_ar column
    df_past_due = df_past_due.drop("dispute_comb", axis=1)
    df_past_due = df_past_due.drop("disputed_all_ar", axis=1)

    # 14. Remove dispute_dollar_symbol column as its similar to dispute_amount column
    df_past_due = df_past_due.drop("dispute_dollar_symbol", axis=1)

    # 15. Replace dispute_amount column data 0.0 into np.nan
    df_past_due["dispute_amount"] = df_past_due["dispute_amount"].replace(0.0,np.nan)

    # 16. Remove collector_name column as it is equal to ge_cars_collector
    df_past_due = df_past_due.drop("collector_name", axis=1)

    # 17. Cleanse dispute_bucket column data
    df_past_due["dispute_bucket"] = df_past_due["dispute_bucket"].replace("Jan-30","01-30")
    df_past_due["past_due_bucket"] = df_past_due["past_due_bucket"].replace("Jan-30","01-30")

    # 18. Remove duplicates in df_past_due
    df_past_due = df_past_due.drop_duplicates()

    # 19. Add a UUID column to use as Primary Key when spliting the past_due into a fact and dimensions table (Later in Data Modeling)

    # Reset index - Note: this step is just a confirmaiton but it is not really required
    df_past_due = df_past_due.reset_index(drop=True)

    # Generate a uuid column using the row index
    df_past_due["uuid"] = df_past_due.index

    # 20. Fill empty (null) invoice_number rows with a number (starting from 0) by grouping by open_amount and customer_name
    mask = df_past_due['invoice_number'].isnull() # determine the index of the rows with invoice_number NaN (empty)

    # generate a group index using ngroup for the invoices that are null.
    # use group by to give the invoice for the same open_amount and customer_name, the same group index number
    # group index starts from 0 and increments.
    # Note: the normal invoice number is 8 digits. The ones I will fill will not be to differentiate the 
    # the orginal inovice number and artficially generated by me.
    df_past_due.loc[mask, 'invoice_number'] = df_past_due[mask].groupby(['open_amount', 'customer_name']).ngroup()


    logger().info("df_past_due transformed succesfully...")

    return df_past_due

@task
def data_modeling_past_due_fact(df_past_due):
    '''
        Data Modeling: Create a fact table from df_past_due

        paramter:
            df_past_due (DataFrame): A pandas dataframe of the transformed data

        return:
            df_past_due_fact (DataFrame): Fact Table 
    '''
    # Select column names based of object date type
    lst_dt_float_int_bool = list(df_past_due.select_dtypes(include=['datetime64[ns]','float64','int64','bool']))

    # Create Fact table
    df_past_due_fact = df_past_due[lst_dt_float_int_bool]

    logger().info("Data Modeling: Created df_past_due_fact succesfully...")

    return df_past_due_fact

@task
def data_modeling_past_due_dim(df_past_due):
    '''
        Data Modeling: Create a dim table from df_past_due

        paramter:
            df_past_due (DataFrame): A pandas dataframe of the transformed data

        return:
            df_past_due_dim (DataFrame): Fact Table     
    '''
    # Select column names based of object date type
    lst_obj_col = list(df_past_due.select_dtypes(include='object'))

    # Must append UUID to the lst_obj_col list so it is in the dim table and can be used in the future to join both tables if needed
    lst_obj_col.append("uuid")

    # Create dimension table
    df_past_due_dim = df_past_due[lst_obj_col]

    logger().info("Data Modeling: Created df_past_due_dim succesfully...")

    return df_past_due_dim


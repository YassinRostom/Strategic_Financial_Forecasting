# Import extract.py functions
from main.etl.extract import extract_openstat_action_owner, extract_openstat_description, extract_past_due
from main.etl.extract import set_df_columns_openstat_action_owner, set_df_columns_openstat_description, set_df_columns_past_due

# Import transform.py functions
from main.etl.transform import transform_openstat,transform_past_due
from main.etl.transform import data_modeling_past_due_fact,data_modeling_past_due_dim

# Import load.py functions
from main.etl.load import create_datamart_tables
from main.etl.load import adjust_df_openstat_to_load_into_mysql_datamart
from main.etl.load import adjust_df_past_due_fact_to_load_into_mysql_datamart
from main.etl.load import adjust_df_past_due_dim_to_load_into_mysql_datamart
from main.etl.load import load_df_openstat, load_df_past_due_dim, load_df_past_due_fact
from main.etl.load import update_datamart_past_due_dim, update_datamart_past_due_fact

# Orchestration libraries
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def etl():
    '''
        Main function that orchestrates the flow of the etl tasks.
        Key tasks include:
        1. Extract tables from db (MySQL)
        2. Transform and cleans the data
            2.1. Perform Data Modeling 
        3. Load data into data mart (MySQL)
            3.1. Adjust the data to be compatible with MySQL
            3.2. Load data into MySQL - (Inital insert)
            3.3. Update data mart tables with new records
    '''
    # =======================================================
    # 1. Extract tables from db (MySQL)
    # =======================================================
    lst_openstat_action_owner = extract_openstat_action_owner()
    lst_openstat_description = extract_openstat_description()
    lst_past_due = extract_past_due()
    
    # Create dfs and set column names
    df_openstat_action_owner = set_df_columns_openstat_action_owner(lst_openstat_action_owner)
    df_openstat_description = set_df_columns_openstat_description(lst_openstat_description)
    df_past_due = set_df_columns_past_due(lst_past_due)

    # =======================================================
    # 2. Transform and cleans the data
    # =======================================================

    # Transform #1 - new df (df_openstat) transform and joins df_openstat_description and df_openstat_action_owner
    df_openstat = transform_openstat(df_openstat_action_owner,df_openstat_description)

    # Transform #2 - past_due
    df_past_due = transform_past_due(df_past_due)

    # Data Modeling - split df_past_due into into a fact and dim tables
    df_past_due_fact = data_modeling_past_due_fact(df_past_due)
    df_past_due_dim = data_modeling_past_due_dim(df_past_due)

    # =======================================================
    # 3. Load data into data mart (MySQL)
    # =======================================================
    db_tables_exisit = create_datamart_tables()

    # Adjust the data to be compatible with MySQL
    df_openstat = adjust_df_openstat_to_load_into_mysql_datamart(df_openstat)
    df_past_due_fact = adjust_df_past_due_fact_to_load_into_mysql_datamart(df_past_due_fact)
    df_past_due_dim = adjust_df_past_due_dim_to_load_into_mysql_datamart(df_past_due_dim)

    if db_tables_exisit == False:
        # Load data into MySQL - (Inital insert)
        load_df_openstat(df_openstat)
        load_df_past_due_dim(df_past_due_dim)
        load_df_past_due_fact(df_past_due_fact)
    else:
        # Update data mart tables with new records
        update_datamart_past_due_dim(df_past_due_dim)
        update_datamart_past_due_fact(df_past_due_fact)

# if __name__ == "__main__":
#     etl.serve(name="etl-deployment",interval=300) # Auto-run every 5 minutes
#     # etl()

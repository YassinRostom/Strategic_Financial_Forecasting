import cProfile
import pstats
import csv
import os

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

def profile_to_csv(func,arg_1=None,arg_2=None):
    '''
        Aim: Generate a profile .csv file that contains the functions that took the longest time to run.

        Argument:
            func: the function being profiled
            arg_1: argument 1 for func, if func takes arg
            arg_2: argument 2 for func, if func takes arg
    
    '''

    # Create a Profile object that will be enabled before the function is called and disabled strightafterwards
    profiler = cProfile.Profile()
    profiler.enable()

    if arg_1 is None and arg_2 is None:
        # Functions without arg
        result = func() 
    elif arg_1 is not None and arg_2 is None:
        # Functions with arg_1
        result = func(arg_1)
    else:
        # Functions with arg_1 and arg_2
        result = func(arg_1,arg_2) 

    profiler.disable()

    # Sort out the profile stat results descending based on cumtime
    stats = pstats.Stats(profiler)
    stats.sort_stats('cumtime')

    # Write the results into a .csv 
    with open("tests/profiling_stats.csv", 'a', newline='') as f:
        
        writer = csv.writer(f)
        # Counter to only log the 10 functions with the highest cumalative time
        i = 0 
        
        for func_info, stat in stats.stats.items():
            if (i >= 10):
                # Exit after 10 iterations 
                return result  
            else:
                i = i+1 

            # Tuple unpacking of the func_info and stat
            filename_, lineno, func_name = func_info
            cc, nc, tt, ct, _ = stat 

            # Write to .csv 
            writer.writerow([f"{func.__name__}", f"{func_name} ({filename_} : {lineno})", nc, round(tt * 1000,6), round(ct * 1000,6)])

def etl_profile():
    '''
        Aim: profile each function that is used in the etl process.
    
    '''
    # Remove results (.csv) file name, if it exisists from the previous run
    profile_results = 'tests/profiling_stats.csv'
    if(os.path.exists(profile_results)):
        os.remove(profile_results)
        print("File Removed Succesfully!")
        
    # Generate the results (.csv) file column headers
    with open("tests/profiling_stats.csv", 'a', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['Function', 'Details', 'Call Count', 'Total Time (ms)', 'Cumulative Time (ms)'])

    # =======================================================
    # 1. Extract tables from db (MySQL)
    # =======================================================
    lst_openstat_action_owner = profile_to_csv(extract_openstat_action_owner)
    lst_openstat_description = profile_to_csv(extract_openstat_description)
    lst_past_due = profile_to_csv(extract_past_due)
    
    # Create dfs and set column names
    df_openstat_action_owner = profile_to_csv(set_df_columns_openstat_action_owner, lst_openstat_action_owner)
    df_openstat_description = profile_to_csv(set_df_columns_openstat_description, lst_openstat_description)
    df_past_due = profile_to_csv(set_df_columns_past_due, lst_past_due)

    # =======================================================
    # 2. Transform and cleans the data
    # =======================================================

    # Transform #1 - new df (df_openstat) transform and joins df_openstat_description and df_openstat_action_owner
    df_openstat = profile_to_csv(transform_openstat, df_openstat_action_owner, df_openstat_description)

    # Transform #2 - past_due
    df_past_due = profile_to_csv(transform_past_due, df_past_due)

    # Data Modeling - split df_past_due into into a fact and dim tables
    df_past_due_fact = profile_to_csv(data_modeling_past_due_fact, df_past_due)
    df_past_due_dim = profile_to_csv(data_modeling_past_due_dim, df_past_due)

    # =======================================================
    # 3. Load data into data mart (MySQL)
    # =======================================================
    db_tables_exisit = profile_to_csv(create_datamart_tables)

    # Adjust the data to be compatible with MySQL
    df_openstat = profile_to_csv(adjust_df_openstat_to_load_into_mysql_datamart, df_openstat)
    df_past_due_fact = profile_to_csv(adjust_df_past_due_fact_to_load_into_mysql_datamart, df_past_due_fact)
    df_past_due_dim = profile_to_csv(adjust_df_past_due_dim_to_load_into_mysql_datamart, df_past_due_dim)

    if db_tables_exisit == False:
        # Load data into MySQL - (Inital insert)
        profile_to_csv(load_df_openstat, df_openstat)
        profile_to_csv(load_df_past_due_dim, df_past_due_dim)
        profile_to_csv(load_df_past_due_fact, df_past_due_fact)
    else:
        # Update data mart tables with new records
        profile_to_csv(update_datamart_past_due_dim, df_past_due_dim)
        profile_to_csv(update_datamart_past_due_fact, df_past_due_fact)

if __name__ == '__main__':
    etl_profile()
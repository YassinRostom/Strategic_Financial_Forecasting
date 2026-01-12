from main.ml.get_data import get_records, set_df_columns, df_groupby
from main.ml.feature_eng import feature_eng

from main.ml.model import xgboost_train_save, xgboost_deploy, merge_ml_with_org
from main.ml.upload_ml_mysql import create_ml_table_datamart, load_df_ml

# Orchestration libraries
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def ml_workflow(ml_train=False):
    '''
        Main function that orchestrates the flow of the machine learning tasks.
        Key tasks include:
        1. Get data from datamart (get_data.py)
        2. Apply Feature Engineering (feature_eng.py)
        3. Develop ML Model (model.py) -------------> This step will not be executed everytime the ml_workflow runs
            3.1. Train Model
            3.2. Save Trained ML Model and input features scaler (.pkl)
        4. Deploy and Apply trained ML Model on full dataset (model.py)
            4.1. Deploy trained ML Model
            4.2. Concatenate ML Model outputs (predicted late payment and predicted late payment probability) into the orginal df
            4.3. Apply a function that determine the risk level from the predicted late payment probability
        5. Upload machine learning predications df into MySQL (upload_ml_mysql.py)
            5.1. Create table in datamart to save the machine learning predications
            5.2. Upload the machine learning predictions into the data mart table
        6. Visualise in Power BI
            6.1. Predicited risk level of the invoices in 2025 (Also show 2024)
            6.3. Display model accuracy to keep track of the model's perfomance ovetime and determine when re-training is required 

        Argument: 
           - ml_train (Boolean): if True re-train the XGBoost model     
    '''

    # 1. Get data from datamart (get_data.py)
    lst_records = get_records()
    df = set_df_columns(lst_records)
    df_merge = df_groupby(df)

    # 2. Apply Feature Engineering (feature_eng.py)
    df_xg = feature_eng(df_merge)

    # 3. Develop ML Model (model.py) -------------> This step will not be executed everytime the ml_workflow runs
    # Only re-train model if ml_train is True
    # NB: In Dashboard, I will add an accuracy metric to keep track of the model's performance overtime. If model accuracy decreases, the model will be re-trained.
    if ml_train == True:
        # 3.1. Train Model
        # 3.2. Save Trained ML Model and input features scaler
        xgboost_train_save(df_xg)

    # 4. Deploy and Apply trained ML Model on full dataset
    # 4.1. Deploy trained ML Model
    df_xg_result = xgboost_deploy(df_xg) 

    # 4.2. Concatenate ML Model outputs (predicted late payment and predicted late payment probability) into the orginal df
    # 4.3. Apply a function that determine the risk level from the predicted late payment probability
    df_ml_with_org = merge_ml_with_org(df_xg_result,df_merge)

    # 5. Load ml predications df into MySQL (upload_ml_mysql.py)
    # 5.1. Create Table in datamart to save the machine learning predications
    create_ml_table_datamart()

    # 5.2. Upload the machine learning predictions into the data mart table
    load_df_ml(df_ml_with_org)
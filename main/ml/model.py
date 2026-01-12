import pandas as pd
import numpy as np
import joblib
from sklearn.model_selection import train_test_split
from xgboost import XGBClassifier
from sklearn.preprocessing import StandardScaler

# Orchestration libraries
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def xgboost_train_save(df_xg):
    '''
        Aim: Train the model and save as .pkl file
        Tasks:
            1. Init XGBoost model and setup hyperparameters
            2. Train XGBoost model
            3. Save the model and scaler (.pkl)
        
        argument: df_xg (Dataframe) to train the model
    '''
    # Split df_xg into taget (X) and label (y) datasets
    X = df_xg.drop(['uuid','past_dues_flag'], axis=1) 
    # Scale the model input features
    # NB: The scalling will be mainly useful for the "days_until_due" as it has continue values
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    y = df_xg['past_dues_flag']               # 0 = Paid on Time , 1 = Paid Late

    # Split the dataset into training and testing
    # NB: The dataset results are imbalance --> past_dues_flag: 0 (14,591 rows) and  1 (6470 rows - 30%) 
    # Therefore must set stratify=y to ensure that class distributation is maintained in train/test datasets
    X_train, X_test, y_train, y_test = train_test_split(
        X_scaled, y,
        test_size=0.3,                        # 30% testing / 70% Training
        random_state=42,
        stratify=y                            # Ensures class balance in train / test datastes
    )

    # Initialize XGBoost model
    xgb_model = XGBClassifier(
        objective='binary:logistic',  # Binary classification
        eval_metric='auc',            # ROC AUC becasue dataset is imbalanced
        scale_pos_weight=1.5,         # Give more weight to minority class (Late Payments)
        use_label_encoder=False,      
        n_estimators=300,             # Set Number of decision trees
        learning_rate=0.01,           # Set how quickly the model learns
        max_depth=3,                  # Set the decision tree complexity
        # Metrics to help prevent overfitting the model
        reg_alpha=1,                 # L1 reg reduce model complexity by zeroing weak features
        reg_lambda=1,                # L2 reg increase model stability by shrinking weights
        subsample=0.5,               # Set fraction of training data (rows) sampled by each decision tree
        colsample_bytree = 0.5,      # Set fraction of training data (features) sampled by each decision tree
        random_state=42,
    )

    # Train the model
    xgb_model.fit(X_train, y_train)

    # # Test the model using the X_test and save the results in y_pred
    # y_pred = xgb_model.predict(X_test)

    # # Determine the predication probablity that an ivoice is late "past_dues_flag = 1"
    # # Note: I could use the probabilities to determine the invoice risk level
    # y_prob = xgb_model.predict_proba(X_test)[:, 1]

    # Save the trained ml model
    joblib.dump(xgb_model, 'main/ml/xgb_model.pkl')

    # Save the ml model input features scaler
    joblib.dump(scaler, 'main/ml/scaler.pkl')

    logger().info("XGBoost Model Trained and Saved Succesfully")
    print(f"\nXGBoost Model Trained and Saved Succesfully")
    print("===============================================================================")

@task
def xgboost_deploy(df_xg):
    '''
        Aim: Apply the trained ML model to the full dataset
        Tasks:
            1. Deploy trained ML Model
            2. Concatenate ML Model outputs (predicted late payment and predicted late payment probability) into the orginal df
            3. Apply the function that determine the risk level based on probability
        
        argument: df_xg (Dataframe) contains the full data that I want to apply to the trained model
    '''
    # 1. Deploy trained ML Model
    # Load the trained ML Model .pkl file
    load_xgb_model = joblib.load('main/ml/xgb_model.pkl')

    # Load the input features scaler .pkl file
    load_scaler = joblib.load('main/ml/scaler.pkl')

    # Store the uuid
    uuid_array = df_xg['uuid']

    # Set the model features (input)
    X = df_xg.drop(['uuid','past_dues_flag'], axis=1)  # Drop uuid and target
    X_scaled = load_scaler.transform(X)

    # Set the model label (output)
    y = df_xg['past_dues_flag']               # 0 = Paid on Time , 1 = Paid Late

    # predict the results
    model_pred = load_xgb_model.predict(X_scaled)

    # # predict the results probablity
    model_pred_prob = load_xgb_model.predict_proba(X_scaled)[:, 1]

    # 2. Concatenate ML Model outputs (predicted late payment and predicted late payment probability) into the orginal df 
    # Add a new column "ml_past_dues_flag" which contains the ML Model predications
    df_xg["ml_past_dues_flag"] = model_pred

    # Add a new column "ml_past_dues_prob" which contains the ML Model predications probability
    df_xg["ml_past_dues_prob"] = model_pred_prob

    # Add uuid (primary key) to use to join with orginal dataframe (df_merge)
    # NB: I had to drop the uuid before applying the ml model becuase uuid is not wihtin the input features
    df_xg['uuid'] = uuid_array

    logger().info("XGBoost Model Deployed Succesfully")
    print(f"\nXGBoost Model Deployed Succesfully")
    print("===============================================================================")

    return df_xg

@task
def merge_ml_with_org(df_xg_result,df_merge):
    '''
        Aim: Merge the XGBoost model predications with the required columns from orginal df 
        return: df_ml_with_org (DataFrame) that contains the orginal df (df_merge) fields + the ml model predications.
    '''
    # Merge ML Output with the orginal df
    df_ml_with_org = pd.merge(df_merge,df_xg_result,how='inner')
    df_ml_with_org = df_ml_with_org[['uuid','invoice_number','customer_name','country_name','receivable_type','invoice_date',
                                    'due_date','open_amount','total_pd','days_past_due','past_dues_flag','days_until_due',
                                    'ml_past_dues_flag','ml_past_dues_prob']]


    def predict_risk_status(prob):
        '''
            Aim: Determine the risk level based on the predicted probability.
                 The risk level thresholds are determined using a precision_recall_curve (Check experiments\machine_learning\ML_workflow_dev.ipynb)
            
            argument: prb (float)
            
            return: (str)
        '''
        if prob >= 0.6:
            return 'High'
        elif prob >= 0.3:
            return 'Medium'
        else:
            return 'Low'

    df_ml_with_org['ml_risk_status'] = df_ml_with_org['ml_past_dues_prob'].apply(predict_risk_status)

    return df_ml_with_org
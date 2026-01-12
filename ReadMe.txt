Strategic Financial Forecasting using ML
=======================================================

Prerequisites:
- Python 3.12.4
- Visual Studio Code (recommended IDE)
- MySQL 8.0.41
- PowerBI 2.142.1277.0 64-bit 
- Google Chrome (recommended browser)

Instructions to deploy the data pipeline:
1. Open VS Code --> select "File" -->  select "Open Folder..." --> select Project folder
2. Create a virtual environment by running the command: python -m venv venv
3. In command prompt 1, activate the virtual environment by running the command: venv
NB: running venv also launches a local orchestration server that will be used to run and monitor all the data pipeline tasks
4. From command prompt 1, open the local orchestration server by selecting: http://127.0.0.1:4200
NB: Leave command prompt 1 running.
5. Start a new command prompt 2 in VS Code, run the command: venv
5. In command prompt 2 in VS Code, run the command: python -m main.data_pipeline
6. Open local orchestration server (http://127.0.0.1:4200) in google chrome to view the dashboard
7. In the dashboard --> select "deployment" to view the data pipeline scheduled jobs

Video 1 will show the steps to deploy the data pipeline.

Directory Structure Overview
----------------------------

Here's a detailed explanation of the main directories and their contents for the "Quick Fix" web application:

/5591020_CODE
- /experiments: Stores the Jupyter Notebooks that were used for development.
- /tests: Contains the unit, integration and performance tests to validate the functionality of the data pipeline modules.
- /Dashboards: Includes Power BI dashboard
- /main: 
	- data_pipeline.py: Orchestrates all the data pipeline tasks 
	- /etl: 
		- etl_main.py: Orchestrates the etl tasks
		- extract.py: extracts the raw data from MySQL
		- transform.py: Transforms raw data and perform data modeling
		- load.py: Loads transformed data into data mart (MySQL)		
		- prefect_log.py: logging class that applies colours based on the log severity level
	- /ml: 
		- ml_workflow.py: Orchestrates the ML workflow tasks
		- get_data.py: get transformed data from data mart
		- feature_eng.py: Apply feature engineering on the data set to train the XGBoost model
		- model.py: Contains the functions to train, test and deploy the XGBoost model
		- upload_ml_mysql.py: Load ML predictions into the data mart in a dedicated table that will be used by Power BI for the dashboard
		- scaler.pkl: Serialised object for feature transformation
		- xgb_model.pkl: Serialised XGBoost model for deployment

import great_expectations as gx
from great_expectations.core.batch import BatchRequest
from great_expectations.core.expectation_suite import ExpectationSuite
from great_expectations.core.expectation_configuration import ExpectationConfiguration

def gx_datamart_past_due_dim():
    '''
        Aim: Use Great Expectations Test suite to validate the data in the datamart table (past_due_dim).
        The data validation tests include:
            - Completness: To vaidate table primary key (UUID) does not include any null values.
            - Schema: To validate the expected number of columns exsist with the correct data types.
            - Uniquness: To validate the table primary key (UUID) are distinct.
    '''

    # Init Data Context
    context = gx.get_context(mode="file", project_root_dir="tests/")

    # Configure Data Source (MySQL)
    datasource_config = {
        "name": "my_mysql_datasource",
        "class_name": "Datasource",
        "execution_engine": {
            "class_name": "SqlAlchemyExecutionEngine",
            "connection_string": "mysql+mysqlconnector://root:Fato2025f@localhost/datamart_gea_customer_payments",
        },
        "data_connectors": {
            "default_runtime_data_connector_name": {
                "class_name": "RuntimeDataConnector",
                "batch_identifiers": ["default_identifier_name"],
            },
            "default_inferred_data_connector_name": {
                "class_name": "InferredAssetSqlDataConnector",
                "include_schema_name": True,
            },
        },
    }

    # Save configuration into DataContext
    context.add_datasource(**datasource_config)

    # Use table name to load data (data asset) 
    table_to_validate = "datamart_gea_customer_payments.past_due_dim"

    batch_request = BatchRequest(
        datasource_name = "my_mysql_datasource",
        data_connector_name = "default_inferred_data_connector_name",
        data_asset_name = table_to_validate)

    # Create a Test suite
    suite = ExpectationSuite(expectation_suite_name="test_suite_past_due_dim")

    # Define Expectations
    # Check the table Primary Key completeness
    exp_1 = ExpectationConfiguration(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "uuid"})
       
    # Check the table schema
    exp_2 = ExpectationConfiguration(
        expectation_type="expect_table_column_count_to_equal",
        kwargs={"value": 34})

    exp_3 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "new_status", "type_": "TINYTEXT"})
    exp_4 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "invoice_number", "type_": "VARCHAR"})
    exp_5 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "customer_name", "type_": "TINYTEXT"})
    exp_6 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "sales_region", "type_": "VARCHAR"})
    exp_7 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "country_name", "type_": "VARCHAR"})
    exp_8 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "corp_region_name", "type_": "VARCHAR"})
    exp_9 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "customer_type", "type_": "VARCHAR"})
    exp_10 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "cd_nxt_month", "type_": "VARCHAR"})
    exp_11 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_number", "type_": "VARCHAR"})
    exp_12 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_owner", "type_": "VARCHAR"})
    exp_13 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_reason_code", "type_": "VARCHAR"})
    exp_14 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_status", "type_": "VARCHAR"})
    exp_15 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "av_division", "type_": "VARCHAR"})
    exp_16 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "site", "type_": "VARCHAR"})
    exp_17 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "receivable_type", "type_": "VARCHAR"})
    exp_18 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "past_due_bucket", "type_": "VARCHAR"})
    exp_19 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "openstat", "type_": "VARCHAR"})
    exp_20 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "sp", "type_": "MEDIUMTEXT"})
    exp_21 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "cc_msg", "type_": "MEDIUMTEXT"})
    exp_22 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "gecars_collector", "type_": "VARCHAR"})
    exp_23 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "legacy_customer_code", "type_": "VARCHAR"})
    exp_24 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "gecars_cust_number", "type_": "VARCHAR"})
    exp_25 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "order_type", "type_": "VARCHAR"})
    exp_26 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "repair_order_number", "type_": "VARCHAR"})
    exp_27 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "common_name", "type_": "MEDIUMTEXT"})
    exp_28 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "sales_director", "type_": "VARCHAR"})
    exp_29 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "project_number", "type_": "VARCHAR"})
    exp_30 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "sales_channel", "type_": "VARCHAR"})
    exp_31 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_high_level_category", "type_": "VARCHAR"})
    exp_32 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_bucket", "type_": "VARCHAR"})
    exp_33 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "industrial_owner_name", "type_": "VARCHAR"})
    exp_34 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "category", "type_": "TINYTEXT"})
    exp_35 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "business_area", "type_": "VARCHAR"})
    exp_36 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "uuid", "type_": "INTEGER"})

    # Check the table Primary Key Uniquenss
    exp_37 = ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_unique",
        kwargs={"column": "uuid"})

    # Add expxectations to suite
    suite.add_expectation(exp_1)
    suite.add_expectation(exp_2)
    suite.add_expectation(exp_3)
    suite.add_expectation(exp_4)
    suite.add_expectation(exp_5)
    suite.add_expectation(exp_6)
    suite.add_expectation(exp_7)
    suite.add_expectation(exp_8)
    suite.add_expectation(exp_9)
    suite.add_expectation(exp_10)
    suite.add_expectation(exp_11)
    suite.add_expectation(exp_12)
    suite.add_expectation(exp_13)
    suite.add_expectation(exp_14)
    suite.add_expectation(exp_15)
    suite.add_expectation(exp_16)
    suite.add_expectation(exp_17)
    suite.add_expectation(exp_18)
    suite.add_expectation(exp_19)
    suite.add_expectation(exp_20)
    suite.add_expectation(exp_21)
    suite.add_expectation(exp_22)
    suite.add_expectation(exp_23)
    suite.add_expectation(exp_24)
    suite.add_expectation(exp_25)
    suite.add_expectation(exp_26)
    suite.add_expectation(exp_27)
    suite.add_expectation(exp_28)
    suite.add_expectation(exp_29)
    suite.add_expectation(exp_30)
    suite.add_expectation(exp_31)
    suite.add_expectation(exp_32)
    suite.add_expectation(exp_33)
    suite.add_expectation(exp_34)
    suite.add_expectation(exp_35)
    suite.add_expectation(exp_36)
    suite.add_expectation(exp_37)

    # Add Suite to the Data Context
    try:
        # Create the suite, if does not exist
        context.add_expectation_suite(expectation_suite=suite)
        print("Warning: test Suit Already Exisits!!")
    except Exception:
        # Update Suite, if it exisits
        context.save_expectation_suite(expectation_suite=suite)
        print("Test Suit Updated!!")

    # Create a Validator to run Expectations    
    validator = context.get_validator(batch_request=batch_request, expectation_suite_name="test_suite_past_due_dim")

    # Run the validation
    results = validator.validate()

    # Check (Assert) the results
    if results["success"] == True:
        print(f"\033[32m {table_to_validate} - Data Validated Passed \033[0m")  
    else:
        # raise Exception(f"{table_to_validate} - Data Validation Failed!!!!") # debug
        # print(f"{results}") # debug the results
        print(f"\033[31m {table_to_validate} - Data Validated Failed \033[0m")
        
def gx_datamart_past_due_fact():
    '''
        Aim: Use Great Expectations Test suite to validate the data in the datamart table (past_due_fact).
        The data validation tests include:
            - Completness: To vaidate table primary key (UUID) does not include any null values.
            - Schema: To validate the expected number of columns exsist with the correct data types.
            - Uniquness: To validate the table primary key (UUID) are distinct.
    '''

    # Instantiate Data Context
    context = gx.get_context(mode="file", project_root_dir="tests/")

    # Configure Data Source (MySQL)
    datasource_config = {
        "name": "my_mysql_datasource",
        "class_name": "Datasource",
        "execution_engine": {
            "class_name": "SqlAlchemyExecutionEngine",
            "connection_string": "mysql+mysqlconnector://root:Fato2025f@localhost/datamart_gea_customer_payments",
        },
        "data_connectors": {
            "default_runtime_data_connector_name": {
                "class_name": "RuntimeDataConnector",
                "batch_identifiers": ["default_identifier_name"],
            },
            "default_inferred_data_connector_name": {
                "class_name": "InferredAssetSqlDataConnector",
                "include_schema_name": True,
            },
        },
    }

    # Save configuration into DataContext
    context.add_datasource(**datasource_config)

    # Use table name to load data (data asset) 
    table_to_validate = "datamart_gea_customer_payments.past_due_fact"

    batch_request = BatchRequest(
        datasource_name = "my_mysql_datasource",
        data_connector_name = "default_inferred_data_connector_name",
        data_asset_name = table_to_validate)

    # Create a Test suite
    suite = ExpectationSuite(expectation_suite_name="test_suite_past_due_fact")

    # Define Expectations
    # Check the Primary Key table completeness
    exp_1 = ExpectationConfiguration(
        expectation_type="expect_column_values_to_not_be_null",
        kwargs={"column": "uuid"})
       
    # Check the table schema
    exp_2 = ExpectationConfiguration(
        expectation_type="expect_table_column_count_to_equal",
        kwargs={"value": 21})

    # Check the table Primary Key Uniquenss
    exp_3 = ExpectationConfiguration(
        expectation_type="expect_column_values_to_be_unique",
        kwargs={"column": "uuid"})

    # Check the table schema
    exp_4 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "open_amount", "type_": "DECIMAL"})
    exp_5 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "total_pd", "type_": "DECIMAL"})
    exp_6 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "commited_to_pay_in_month", "type_": "DECIMAL"})
    exp_7 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "curent", "type_": "DECIMAL"})
    exp_8 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "cd_in_month", "type_": "DECIMAL"})
    exp_9 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "original_amount", "type_": "DECIMAL"})
    exp_10 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "invoice_date", "type_": "DATETIME"})
    exp_11 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "due_date", "type_": "DATETIME"})
    exp_12 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "days_past_due", "type_": "INTEGER"})
    exp_13 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_amount", "type_": "DECIMAL"})
    exp_14 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_date", "type_": "DATETIME"})
    exp_15 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_target_date", "type_": "DATETIME"})
    exp_16 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_closure_date", "type_": "DATETIME"})
    exp_17 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "sp_date", "type_": "DATETIME"})
    exp_18 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "collector_expected_payment_date", "type_": "DATETIME"})
    exp_19 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "disputes_flag", "type_": "TINYINT"})
    exp_20 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "dispute_days", "type_": "INTEGER"})
    exp_21 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "disputed_past_due", "type_": "DECIMAL"})
    exp_22 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "disputed_not_past_due", "type_": "DECIMAL"})
    exp_23 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "past_dues", "type_": "TINYINT"})
    exp_24 = ExpectationConfiguration(expectation_type="expect_column_values_to_be_of_type", kwargs={"column": "uuid", "type_": "INTEGER"})

    # Add expxectations to suite
    suite.add_expectation(exp_1)
    suite.add_expectation(exp_2)
    suite.add_expectation(exp_3)
    suite.add_expectation(exp_4)
    suite.add_expectation(exp_5)
    suite.add_expectation(exp_6)
    suite.add_expectation(exp_7)
    suite.add_expectation(exp_8)
    suite.add_expectation(exp_9)
    suite.add_expectation(exp_10)
    suite.add_expectation(exp_11)
    suite.add_expectation(exp_12)
    suite.add_expectation(exp_13)
    suite.add_expectation(exp_14)
    suite.add_expectation(exp_15)
    suite.add_expectation(exp_16)
    suite.add_expectation(exp_17)
    suite.add_expectation(exp_18)
    suite.add_expectation(exp_19)
    suite.add_expectation(exp_20)
    suite.add_expectation(exp_21)
    suite.add_expectation(exp_22)
    suite.add_expectation(exp_23)
    suite.add_expectation(exp_24)

    # Add Suite to the Data Context
    try:
        # Create the suite, if does not exist
        context.add_expectation_suite(expectation_suite=suite)
        print("Warning: test Suit Already Exisits!!")
    except Exception:
        # Update Suite, if it exisits
        context.save_expectation_suite(expectation_suite=suite)
        print("Test Suit Updated!!")

    # Create a Validator to run Expectations    
    validator = context.get_validator(batch_request=batch_request, expectation_suite_name="test_suite_past_due_fact")

    # Run the validation
    results = validator.validate()

    # Chec (Assert) the results
    if results["success"] == True:
        print(f"\033[32m {table_to_validate} - Data Validated Passed \033[0m")
    else:
        # raise Exception(f"{table_to_validate} - Data Validation Failed!!!!") # debug
        # print(f"{results}") # debug
        print(f"\033[31m {table_to_validate} - Data Validated Failed \033[0m")
        

if __name__ == "__main__":
    print("Start Validating: past_due_dim")
    gx_datamart_past_due_dim()
    print("===============================")

    print(f"\nStart Validating: past_due_fact")
    gx_datamart_past_due_fact()
    print("===============================")
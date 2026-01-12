import pytest
from unittest.mock import MagicMock, patch

# extract.py
from main.etl.extract import extract_openstat_action_owner, extract_openstat_description, extract_past_due
from main.etl.extract import set_df_columns_openstat_action_owner
from main.etl.extract import set_df_columns_openstat_description
from main.etl.extract import set_df_columns_past_due


class Tests_extract:

    @patch('main.etl.extract.db_connector')
    def test_extract_openstat_action_owner(self,mock_db_connector):
        '''
            Aim: test the logic of extract_openstat_action_owner while mocking the db_connector class - Positive Testing
        '''     
        # Create a mock instance
        mock_instance = MagicMock()

        # Setup the return value = mock_instance
        mock_db_connector.return_value = mock_instance

        # Setup the return values of the methods of the class db_connector mock instance
        mock_instance.connect.return_value = True
        mock_instance.close.return_value = True

        # Fetch data return this data sample for testing
        mock_instance.fetch_data.return_value = [('0', 'GENPACT', 'Call'),('1', 'GENPACT', 'Email')]
        
        result = extract_openstat_action_owner()

        # Check if test results are equal to expected results
        assert result == [('0', 'GENPACT', 'Call'),('1', 'GENPACT', 'Email')]


    @patch('main.etl.extract.db_connector')
    def test_extract_openstat_action_owner_fail(self,mock_db_connector):
        '''
            Aim: test the logic of extract_openstat_action_owner while mocking the db_connector class - Negative Testing
        '''
        # Create a mock instance
        mock_instance = MagicMock()

        # Setup the return value = mock_instance
        mock_db_connector.return_value = mock_instance


        # Setup the return values of the methods of the class db_connector mock instance
        mock_instance.connect.side_effect = Exception("DB Connection Failed!!")
        mock_instance.close.return_value = True

        # Fetch data return this data sample for testing        
        mock_instance.fetch_data.return_value = [('0', 'GENPACT', 'Call'),('1', 'GENPACT', 'Email')]
        
        result = extract_openstat_action_owner()

        assert result is None   


    @patch('main.etl.extract.db_connector')
    def test_extract_openstat_description(self,mock_db_connector):
        '''
            Aim: test the logic of extract_openstat_description while mocking the db_connector class - Positive Testing
        '''
        # Create a mock instance
        mock_instance = MagicMock()

        # Setup the return value = mock_instance
        mock_db_connector.return_value = mock_instance


        # Setup the return values of the methods of the class db_connector mock instance
        mock_instance.connect.return_value = True
        mock_instance.close.return_value = True

        # Fetch data return this data sample for testing
        mock_instance.fetch_data.return_value = [('Process Code','Title','Description')]
        
        result = extract_openstat_description()

        # Check if test results are equal to expected results
        assert result == [('Process Code','Title','Description')]

    @patch('main.etl.extract.db_connector')
    def test_extract_openstat_description_fail(self,mock_db_connector):
        '''
            Aim: test the logic of extract_openstat_description while mocking the db_connector class - Negative Testing
        '''
        # Create a mock instance
        mock_instance = MagicMock()

        # Setup the return value = mock_instance        
        mock_db_connector.return_value = mock_instance

        # Setup the return values of the methods of the class db_connector mock instance
        mock_instance.connect.side_effect = Exception("DB Connection Failed!!")
        mock_instance.close.return_value = True

        # Fetch data return this data sample for testing
        mock_instance.fetch_data.return_value = [('Process Code','Title','Description')]
        
        result = extract_openstat_description()
        
        assert result is None

    @patch('main.etl.extract.db_connector')
    def test_extract_past_due(self,mock_db_connector):
        '''
            Aim: Test the logic of extract_past_due while mocking the db_connector class - Positive Testing
        '''
        # Create a mock instance
        mock_instance = MagicMock()

        # Setup the return value = mock_instance 
        mock_db_connector.return_value = mock_instance

        # Setup the return values of the methods of the class db_connector mock instance
        mock_instance.connect.return_value = True
        mock_instance.close.return_value = True

        # Fetch data return this data sample for testing
        mock_result = [('Checked Approval Status','30096309','','Name','AAR','US','United States','Americas','COM - Lease Company',
                        '$10,495.31','$10,495.31','','','','','10495.31','','','','','','10495.31','01/08/2022','8/31/22','6','MOSELEY, DEBORAH','0','0','','','-','','-','-','Power','HN8 - Cheltenham Power ',
                        'Civil','Jan-30','-','8F','8/24/22','Comment', '','-','N','-','MOSELEY, DEBORAH','S86F_8905','1691097','UK Service Repair','6334407','AAR INTERNATIONAL','Rick Farina','5002126','Civil',
                        'N','NO DISPUTE','0','-','-','Not secured for payment','Not Dispute','$0.00','$0.00','$0.00','Y')]
        mock_instance.fetch_data.return_value = mock_result

        result = extract_past_due()

        # Check if test results are equal to expected results
        assert result == mock_result

    @patch('main.etl.extract.db_connector')
    def test_extract_past_due_fail(self,mock_db_connector):
        '''
            Aim: test the logic of extract_past_due while mocking the db_connector class - Negative Testing
        '''

        # Create a mock instance
        mock_instance = MagicMock()

        # Setup the return value = mock_instance 
        mock_db_connector.return_value = mock_instance

        # Setup the return values of the methods of the class db_connector mock instance
        mock_instance.connect.side_effect = Exception("DB Connection Failed!!")
        mock_instance.close.return_value = True

        # Fetch data return this data sample for testing        
        mock_result = [('Checked Approval Status','30096309','','Name','AAR','US','United States','Americas','COM - Lease Company',
                        '$10,495.31','$10,495.31','','','','','10495.31','','','','','','10495.31','01/08/2022','8/31/22','6','MOSELEY, DEBORAH','0','0','','','-','','-','-','Power','HN8 - Cheltenham Power ',
                        'Civil','Jan-30','-','8F','8/24/22','Comment', '','-','N','-','MOSELEY, DEBORAH','S86F_8905','1691097','UK Service Repair','6334407','AAR INTERNATIONAL','Rick Farina','5002126','Civil',
                        'N','NO DISPUTE','0','-','-','Not secured for payment','Not Dispute','$0.00','$0.00','$0.00','Y')]
        mock_instance.fetch_data.return_value = mock_result
        
        result = extract_past_due()

        assert result is None
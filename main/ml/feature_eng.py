import numpy as np
import pandas as pd

# Orchestration libraries
from prefect import flow, task
from main.etl.prefect_log import logger

@task
def feature_eng(df_merge):
    '''
        Aim: Perform Feature Enigneering on the dataframe to prepare it for training and testing ML model
        Tasks:
            1. Field: invoice_date 
                1.1. Generate a column for invoice_year
                1.2. Generate a column for invoice_month
            2. Field: due_date
                2.1. Generate a column for due_year
                2.2. Generate a column for due_month
                2.3. Generate a column for days_until_due => due_date - invoice_date
            3. Field: open_amount
                3.1. Convert open_amount datatype (from obj to float)
                3.2. Create bins for the open_amount values
                3.3. Apply One Hot Encoding
            4. Field: receivable_type
                4.1. Apply One hot encoding to convert categorical values
            5. Field: country_name
                5.1. Map the country name to contients to reduce cardinality
                5.2. Apply One Hot Encoding on the contient names
            6. DataFrame Processing for the ML Model
                6.1. Select relvant columns
                6.2. Remove invalid data in days_until_due
                6.3. Detect and remove outliers in days_until_due   
    '''

    # 1. Field: invoice_date -------------------------------------------------
    # 1.1. Generate a column for invoice_year (Year the invoice was generated)
    df_merge['invoice_year'] = pd.DatetimeIndex(df_merge['invoice_date']).year
    
    # 1.2. Generate a column for invoice_month (Month the invoice was generated)
    df_merge['invoice_month'] = pd.DatetimeIndex(df_merge['invoice_date']).month


    # 2. Field: due_date ------------------------------------------------------
    # 2.1. Generate a column for due_year (Year the invoice is due)
    df_merge['due_year'] = pd.DatetimeIndex(df_merge['due_date']).year

    # 2.2. Generate a column for due_month (Month the invoice is due)
    df_merge['due_month'] = pd.DatetimeIndex(df_merge['due_date']).month
    
    # 2.3. Generate a column for days_until_due => due_date - invoice_date
    df_merge['days_until_due'] = (df_merge['due_date'] - df_merge['invoice_date']).dt.days


    # 3. Field: open_amount ---------------------------------------------------
    # 3.1. Convert open_amount datatype (from obj to float)
    def cast_obj_float(amount):
        '''
            Convert the datatype from object to float
            return: amount (float)
        '''
        if amount is np.nan:
            # Return 0.00 if the value is null
            return round(float(0),2)
        else:
            return round(float(amount),2)

    df_merge["open_amount"] = df_merge["open_amount"].apply(cast_obj_float)

    # 3.2. Create bins for the open_amount field
    # Set the bins size
    edges = [0, 5000, 10000, 25000, 50000, 100000, 10000000]
    # Set the labels of the bins
    bin_label = ["0_5000","5001_10000","10001_25000","25001_50000","50001_100000","100001_10000000"]
    # Label | Bin Edges
    # 0     | 0 - 5000
    # 1     | 5001 - 10000
    # 2     | 10001 - 25000
    # 3     | 25001 - 50000
    # 4     | 50001 - 100000
    # 5     | 100001 - 10000000
    
    df_merge["open_amount_bins"] = pd.cut(df_merge["open_amount"], bins = edges, labels = bin_label ,duplicates='drop')

    # 3.3. Apply One Hot Encoding
    df_merge = pd.get_dummies(df_merge,columns=["open_amount_bins"], dtype=int)
    
    # drop the open_amount_bins_100001_10000000 Field 
    df_merge = df_merge.drop("open_amount_bins_100001_10000000",axis=1)

    # 4. Field: receivable_type ---------------------------------------------------
    # 4.1. Apply One hot encoding to convert categorical values
    # Receivable_Type contains 4 categ values ==> [Military, Civil, NA, US Govt]
    # Using Onehot encoding I will generate a column for receivable_type_Military, receivable_type_Civil , receivable_type_US Govt
    df_merge = pd.get_dummies(df_merge,columns=["receivable_type"], dtype=int)
    
    # drop the receivable_type_NA field
    df_merge = df_merge.drop("receivable_type_NA",axis=1)

    # 5. Field: country_name ---------------------------------------------------------
    # NB: country_name has 46 distinct country names therefore one-hot encoding will generate 46 columns which is not practical.

    # 5.1. Map the country names to contients to reduce cardinality
    def map_country_to_continent(country):
        '''
            Aim: map country to continent
            return (str): continent name
        '''
        # Mapping countries to 5 continents (Ignore Oceania as we currently do not have customer)
        # Note: if a new customer coutnry is added that does not exisit in the mapping dic, they will be add to other.
        africa = {'Egypt', 'Ethiopia', 'Algeria','Burundi','Cameroon','Ghana', 'Guinea','Morocco','Senegal'}
        asia = {'China', 'India', 'United Arab Emirates', 'Hong Kong', 'South Korea','Korea, Republic of', 'Qatar', 'Saudi Arabia', 'Japan', 'Israel', 'Thailand', 'Lebanon',
            'Indonesia', 'Singapore', 'Kuwait', 'Oman', 'Taiwan', 'Philippines','Sri Lanka', 'Nepal', 'Malaysia', 'Bahrain', 'Iraq'}
        europe = {'Germany', 'France', 'Ireland', 'Turkey','Turkiye', 'Italy','Netherlands', 'Spain', 'Portugal', 'Switzerland', 'Belgium','Croatia', 'Romania', 'Sweden'}
        antarctica = {'Antarctica'}
        UK = {'United Kingdom', 'UK'}
        north_america = {'Canada', 'Costa Rica', 'Mexico', 'Panama', 'United States', 'US', 'USA'}
        south_america = {'Argentina', 'Brazil', 'Chile', 'Colombia', 'Ecuador', 'Paraguay', 'Peru', 'Uruguay', 'Venezuela'}
        
        if country in africa:
            return 'Africa'
        elif country in asia:
            return 'Asia'
        elif country in europe:
            return 'Europe'
        elif country in UK:
            return 'United_Kingdom'
        elif country in north_america:
            return 'North_America'
        elif country in south_america:
            return 'South_America'
        elif country in antarctica:
            return 'Antarctica'
        else:
            return 'Other'

    df_merge["continent"] = df_merge["country_name"].apply(map_country_to_continent)

    # 5.2. Apply One Hot Encoding on the contient names
    df_merge = pd.get_dummies(df_merge,columns=["continent"], dtype=int)
    
    # drop the receivable_type_NA Field
    df_merge = df_merge.drop("continent_Other",axis=1)

    # 6. DataFrame Processing for the ML Model ----------------------------------
    # 6.1. Select relvant columns
    df_xg = df_merge[['uuid','disputes_flag','invoice_year', 'invoice_month','due_year', 'due_month', 'days_until_due', 'open_amount_bins_0_5000','open_amount_bins_5001_10000', 
                      'open_amount_bins_10001_25000','open_amount_bins_25001_50000','open_amount_bins_50001_100000','receivable_type_Civil', 'receivable_type_Military',
                      'receivable_type_US Govt', 'continent_Africa','continent_South_America','continent_North_America','continent_United_Kingdom',
                      'continent_Antarctica', 'continent_Asia', 'continent_Europe','past_dues_flag']]
    
    # 6.2. Remove invalid data in days_until_due
    # Remove the days_until_due that are -ve becuase that is a result of a typo by the GE Employee while manually entering the invoice_date and due_date
    df_xg = df_xg[df_xg["days_until_due"] > 0]

    # 6.3. Detect and Remove Outliers in days_until_due 
    # To detect the outliers I used 2 methods (Interquartile Range and Standard Deviation).
    # Interquartile Range identifed 10.69% of records as outliers, hence I used standard deviation.

    mean = df_xg['days_until_due'].mean()
    std = df_xg['days_until_due'].std()
    
    lower_bound = mean - (3*std)
    upper_bound = mean + (3*std)
    
    outliers_std = df_xg[(df_xg['days_until_due'] < lower_bound) | (df_xg['days_until_due'] > upper_bound)]
    
    # Drop the records with outlier days_until_due based on standard deviation 
    outliers_std_lst_index = outliers_std.index.tolist()
    df_xg = df_xg.drop(outliers_std_lst_index)

    logger().info("Feature Engineering successfully completed..")
    print("Feature Engineering successfully completed..")
    print("===============================================================================")

    return df_xg
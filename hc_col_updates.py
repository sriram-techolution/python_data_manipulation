import pandas as pd
import numpy as np
import pyodbc
import traceback
from datetime import datetime, time
from typing import Optional, List, Dict, Any, Tuple, Union, Callable
import logging
import os
from functools import lru_cache
import warnings


warnings.filterwarnings('ignore')
CACHE_DIR = "cache" 
source_configurations = {
   'product_master': {
       'query': '''
           SELECT F001_ISBN, F001_ISBN10, F001_CompanyCode, F001_Format, 
                  F001_OnsaleDate, F001_SellingCompany, F001_TAP, F001_TAR, 
                  F001_TAC, F001_TAS, F001_Price
           FROM dbo.V001_ProductMaster_All WITH(NOLOCK)
       ''',
       'date_cols': ['F001_OnsaleDate']
   },
   'ingram_title_file':{
       'query':'''
        SELECT F035_ISBN,F035_StreetDate,F035_Price,F035_Format FROM V035_IngramTitleFile
        '''
   },
   'jde_master': {
       'query': '''
           SELECT C008_ISBN, C008_ISBN10, C008_CompanyCode, C008_ProgramCode, 
                  C008_Category, C008_DateOnsale, C008_SellingCompany
           FROM dbo.T008_JDEProductMaster WITH(NOLOCK) 
           WHERE C008_SellingCompany IN ('30001', '10001', '80001')
       ''',
       'date_cols': ['C008_DateOnsale']
   },
   'price_history': {
       'query': '''
           SELECT F006_ISBN, F006_Price, F006_StartDate as StartDate
           FROM dbo.V006_PriceHistory WITH(NOLOCK)
       ''',
       'date_cols': ['StartDate'],
       'sort_by': {'by': ['F006_ISBN', 'StartDate'], 'ascending': [True, False]}
   },
   'amazon_asin_lookup': {
       'query': '''
           SELECT ASIN, ISBN, DateAddedView, SellingCompany, DateAddedTable
           FROM dbo.AmazonASINLookup WITH(NOLOCK)
       ''',
       'date_cols': ['DateAddedView', 'DateAddedTable']
   },
   'product_master_isbn10': {
       'query': '''
           SELECT F004_ISBN, F004_ISBN10
           FROM dbo.V004_ProductMasterISBN10 WITH(NOLOCK)
       '''
   },
   'isbn_override':{
       'query': '''
        SELECT * FROM dbo.T001_ISBNOverride
        '''
   },
    'datafeed_period':{
        'query':'''
        SELECT C004_DataFeedID, C004_Period , C004_ONIXSender, C004_ONIXRetailer FROM dbo.T004_POSDataFeed
        '''
    }
}

class HCColUpdates:
    
    """
    A generic, configuration-driven class to update a DataFrame from database sources.
    
    All operations, including data loading, joins, transformations, and updates,
    are controlled by user-provided configuration dictionaries, eliminating the
    need for hardcoded values.
    """
    @timeit
    def __init__(self, 
                 connection_string: str,
                 db_manager,
                 logger: Optional[logging.Logger] = None):
        """
        Initializes the updater by dynamically loading data sources based on configuration.

        Args:
            connection_string (str): The ODBC database connection string.
            source_configs (Dict): Configuration for loading lookup tables.
                Example: 
                {
                    'product_master': {
                        'query': 'SELECT F001_ISBN, F001_CompanyCode FROM ...',
                        'date_cols': ['F001_OnsaleDate']
                    }
                }
            logger (Optional[logging.Logger]): An optional logger instance.
        """
        self.connection_string = connection_string
        self.db_manager = db_manager
        self.logger = logger or self._setup_default_logger()
        self.lookup_tables = {}

    @timeit
    def _setup_default_logger(self) -> logging.Logger:
        """Sets up a basic console logger if none is provided."""
        logger = logging.getLogger('HCColUpdates')
        if not logger.handlers:
            logger.setLevel(logging.INFO)
            handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        return logger

    @timeit
    def _load_lookup_tables(self) -> Dict[str, pd.DataFrame]:
        """Dynamically loads and pre-processes lookup tables from the database."""
        self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)

    def _standardize_join_columns(self, df: pd.DataFrame, join_on: list) -> pd.DataFrame:
        """
        Standardize the join column in the input DataFrame to ensure compatible data types for merging.
        
        Args:
            df: The input DataFrame to standardize
            join_on: List containing [df_join_col, source_join_col] - we'll use the first element
            
        Returns:
            pd.DataFrame: DataFrame with standardized join column
        """
        if not join_on or len(join_on) < 1:
            return df
            
        main_source_column = join_on[0]  # Take the DataFrame column (first element)
        
        if main_source_column in df.columns:
            self.logger.info(f"Standardizing join column: {main_source_column}")
            self.logger.info(f"Column type of source comparison: {df[main_source_column].dtype}")
            
            # Check if values are numeric (regardless of object dtype)
            try:
                # Try to convert to numeric first
                numeric_series = pd.to_numeric(df[main_source_column], errors='coerce')
                
                # Check if conversion was successful (no NaN from failed conversions)
                if not numeric_series.isnull().all():
                    # Check if all values are whole numbers
                    if numeric_series.dropna().apply(lambda x: x == int(x)).all():
                        df[main_source_column] = numeric_series.astype('Int64')
                        self.logger.info("Converted object column with float values to integer")
                    else:
                        df[main_source_column] = numeric_series
                        self.logger.info("Converted object column to float (contains decimals)")
                else:
                    self.logger.info("Column contains non-numeric values, keeping as object")
                df[main_source_column] = df[main_source_column].astype(str)
                self.logger.info(f"Final conversion: Column '{main_source_column}' converted to string")
                self.logger.info(f"Final column type: {df[main_source_column].dtype}")    
            except Exception as e:
                self.logger.warning(f"Error during numeric conversion: {e}")
                self.logger.info("Keeping column as original type")
        else:
            self.logger.warning(f"Join column '{main_source_column}' not found in DataFrame")
        
        return df
    @timeit
    def _update_from_lookup(self, df: pd.DataFrame, config: Dict[str, Any]) -> pd.DataFrame:
        """Performs a standard lookup, filter, and update operation."""
        source_name, join_on, update_map = config['source_name'], config['join_on'], config['update_map']
        source_filters = config.get('source_filters')
        
        self.logger.info(f"Running standard lookup from '{source_name}'.")
        # lookup_df = self.lookup_tables.get(source_name)
        lookup_df = self.db_manager.get_table(source_name)
        if lookup_df is None or lookup_df.empty:
            self.logger.warning(f"Source '{source_name}' is empty or not found. Skipping.")
            return df

        # Apply optional filters to the lookup table
        if source_filters:
            for col, val in source_filters.items():
                lookup_df = lookup_df[lookup_df[col] == val]
        df = self._standardize_join_columns(df, join_on)
        df_join_col, source_join_col = join_on
        
        # Merge on a temporary copy to avoid modifying original index
        merged = df[[df_join_col]].merge(
            lookup_df[[source_join_col] + list(update_map.values())],
            left_on=df_join_col,
            right_on=source_join_col,
            how='left'
        )
        
        # Update columns in the original DataFrame using the merged result
        for target_col, source_col in update_map.items():
            df[target_col] = merged[source_col].values

        return df

    @timeit
    def _update_from_jde_logic(self, df: pd.DataFrame, config: Dict[str, Any]) -> pd.DataFrame:
        """
        Performs an update with JDE-specific conditional logic, reading output
        columns directly from the logic blocks.
        """
        self.logger.info(f"Running JDE logic update from '{config['source_name']}'.")
        # lookup_df = self.lookup_tables.get(config['source_name'])
        lookup_df = self.db_manager.get_table(config['source_name'])
        if lookup_df is None or lookup_df.empty:
            self.logger.warning(f"JDE source '{config['source_name']}' is empty. Skipping.")
            return df
        
        # Filter lookup source by the specified filter
        for col, val in config['filter'].items():
            lookup_df = lookup_df[lookup_df[col] == val]
        
        # Ensure unique join keys in the lookup table
        join_key = config['join_on'][1]
        lookup_df = lookup_df.drop_duplicates(subset=[join_key])

        if lookup_df.empty:
            self.logger.warning(f"No data in JDE source after applying filter: {config['filter']}.")
            return df
        df = self._standardize_join_columns(df, config['join_on'])    
        df_join_col, source_join_col = config['join_on']
        # Merge only the join key from the main df to avoid column conflicts
        merged = df[[df_join_col]].merge(lookup_df, left_on=df_join_col, right_on=source_join_col, how='left')

        update_mappings = config.get('update_map', {}).copy()

        # Apply conditional format logic if it exists
        if 'format_logic' in config:
            fmt_logic = config['format_logic']
            # I've corrected your typo from "ouput_col" to "output_col"
            output_col = fmt_logic['output_col'] 
            
            format_condition = merged[fmt_logic['condition_col']].isin(fmt_logic['condition_values'])
            
            # Calculate the new format values and store them in a temporary column in `merged`
            # This column is named after the final target column for simplicity.
            merged[output_col] = np.where(
                format_condition,
                merged[fmt_logic['true_col']].str[:2],
                merged[fmt_logic['false_col']]
            )
            # Add this newly calculated column to our mapping
            update_mappings[output_col] = output_col

        # Apply date clamping logic if it exists
        if 'date_logic' in config:
            date_logic = config['date_logic']
            output_col = date_logic['output_col']
            
            min_date = pd.Timestamp(date_logic['min_date'])
            max_date = pd.Timestamp(date_logic['max_date'])
            
            # Calculate the new date values and store them in the target column in `merged`
            merged[output_col] = merged[date_logic['date_col']].clip(lower=min_date, upper=max_date)
            
            # Add this newly calculated column to our mapping
            update_mappings[output_col] = output_col

        # Update the original DataFrame where there were successful matches
        update_mask = merged[source_join_col].notna()
        
        if not update_mask.any():
            self.logger.info("No matching rows found to update from JDE logic.")
            return df

        # A single loop now handles all updates: simple maps + special logic
        for target_col, source_col in update_mappings.items():
                # Use .loc to ensure alignment and avoid SettingWithCopyWarning
                df.loc[update_mask, target_col] = merged.loc[update_mask, source_col].values
                
        return df
    @timeit
    def _update_price_history_logic(self, df: pd.DataFrame, config: Dict[str, Any]) -> pd.DataFrame:
        """Performs the as-of and fallback price update logic."""
        self.logger.info(f"Running price history update from '{config['source_name']}'.")
        # prices = self.lookup_tables.get(config['source_name'])
        prices = self.db_manager.get_table(config['source_name'])
        if prices is None or prices.empty:
            self.logger.warning(f"Price history source '{config['source_name']}' is empty. Skipping.")
            return df
        
        # Unpack config for clarity
        df_isbn_col, source_isbn_col = config['join_on']
        df_date_col, source_date_col = config['date_cols']
        price_col, target_col = config['price_col'], config['target_col']

        df[df_date_col] = pd.to_datetime(df[df_date_col], errors='coerce')
        df = self._standardize_join_columns(df, config['join_on'])
        merged = df[[df_isbn_col, df_date_col]].merge(prices, left_on=df_isbn_col, right_on=source_isbn_col, how='left')
        
        # As-of prices: filter where price start date <= transaction date
        as_of = merged[merged[source_date_col] <= merged[df_date_col]]
        as_of_map = as_of.drop_duplicates(subset=[df_isbn_col], keep='first').set_index(df_isbn_col)[price_col]

        # Fallback prices: latest price regardless of transaction date
        fallback_map = prices.drop_duplicates(subset=[source_isbn_col], keep='first').set_index(source_isbn_col)[price_col]
        
        # Apply the maps: first as-of, then fill NaNs with fallback
        df[target_col] = df[df_isbn_col].map(as_of_map)
        df[target_col].fillna(df[df_isbn_col].map(fallback_map), inplace=True)

        return df
    @timeit
    def _update_from_ingram_logic(self, df: pd.DataFrame, config: Dict[str, Any]) -> pd.DataFrame:
        """
        Updates columns from the Ingram source, with a hardcoded update for Company Code.
        
        This logic updates specified columns only if they are currently null, and sets
        the Company Code to '00' for all rows that find a match in the Ingram source.
        """
        source_name = config['source_name']
        self.logger.info(f"Running Ingram-specific logic from '{source_name}'.")
        
        # lookup_df = self.lookup_tables.get(source_name)
        lookup_df = self.db_manager.get_table(source_name)
        if lookup_df is None or lookup_df.empty:
            self.logger.warning(f"Source '{source_name}' is empty or not found. Skipping.")
            return df

        # Unpack config and standardize join columns
        df_join_col, source_join_col = config['join_on']
        update_map = config['update_map']
        df = self._standardize_join_columns(df, config['join_on'])

        # Merge to find matching rows, keeping all original columns from df
        merged = df.merge(
            lookup_df,
            left_on=df_join_col,
            right_on=source_join_col,
            how='left'
        )
        
        # --- 1. Handle Dynamic Column Updates (only fill if null) ---
        self.logger.info("Updating dynamic columns from Ingram source...")
        for target_col, source_col_base in update_map.items():
            if target_col not in df.columns:
                df[target_col] = pd.NA
            
            # Use combine_first to fill nulls in the target with values from the source
            df[target_col] = df[target_col].combine_first(merged[source_col_base])

        # --- 2. Handle Hardcoded Company Code Update ---
        self.logger.info("Applying hardcoded '00' to HCCompanyCode for matched rows.")
        if 'HCCompanyCode' not in df.columns:
            df['HCCompanyCode'] = pd.NA
        # Create a mask to identify rows that successfully found a match in Ingram
        update_mask = merged[source_join_col].notna()

        # Also check if the target column is null before updating
        target_is_null_mask = df['HCCompanyCode'].isna()
        final_mask = update_mask & target_is_null_mask

        if final_mask.any():
            df.loc[final_mask, 'HCCompanyCode'] = '00'
            
        return df
    @timeit
    def run_updates(self, df: pd.DataFrame, update_pipeline: List[Dict]) -> pd.DataFrame:
        """
        Executes a series of configured update steps on the DataFrame.

        Args:
            df (pd.DataFrame): The DataFrame to update.
            update_pipeline (List[Dict]): A list of configuration dictionaries,
                where each dictionary defines an update step.

        Returns:
            pd.DataFrame: The fully updated DataFrame.
        """
        if not isinstance(df, pd.DataFrame):
            raise TypeError("Input 'df' must be a pandas DataFrame.")
            
        df_processed = df.copy()
        # self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
        dispatch = {
            'lookup': self._update_from_lookup,
            'jde_logic': self._update_from_jde_logic,
            'price_logic': self._update_price_history_logic,
            'ingram_logic': self._update_from_ingram_logic
        }

        for i, step in enumerate(update_pipeline):
            step_type = step.get('type')
            config = step.get('config')
            
            if step_type in dispatch:
                self.logger.info(f"--- Pipeline Step {i+1}: Executing '{step_type}' ---")
                if step_type=='lookup':
                    if config.get('source_name')=='ingram_title_file':
                        step_type = 'ingram_logic'
                df_processed = dispatch[step_type](df_processed, config)
            else:
                self.logger.warning(f"Unknown step type '{step_type}' in pipeline. Skipping.")
                
        self.logger.info("Update pipeline finished.")
        return df_processed
    
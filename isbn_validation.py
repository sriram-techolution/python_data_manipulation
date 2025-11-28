import pandas as pd
import numpy as np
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

class EnhancedPOSProcessor:
    """
    Enhanced POS Processing class with generalized validation functions and vendor-specific mapping.
    
    Features:
    - Generalized validation patterns to reduce code duplication
    - Vendor-specific validation sequences
    - Optimized lookup table handling
    - Batch processing capabilities
    - Comprehensive logging and error tracking
    """
    
    def __init__(self, connection_string: str, db_manager,logger: Optional[logging.Logger] = None):
        """
        Initialize the Enhanced POS Processor.
        
        Parameters:
        -----------
        connection_string : str
            SQL Server connection string
        logger : Optional[logging.Logger]
            Logger instance for tracking operations
        """
        self.connection_string = connection_string
        self.logger = logger or self._setup_default_logger()
        self.db_manager = db_manager
        # Initialize lookup tables as class attributes
        self.lookup_tables = {}
        self.invalid_identifiers = []
        
        # Load all lookup tables and vendor mapping
        self._load_all_lookup_tables()
        # self._load_vendor_validation_mapping()
    
    def _setup_default_logger(self) -> logging.Logger:
        """Setup a default logger if none provided."""
        logger = logging.getLogger('EnhancedPOSProcessor')
        logger.setLevel(logging.INFO)
        if not logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        return logger
    
    def _load_all_lookup_tables(self):
        """Load all required lookup tables from SQL Server with optimized queries."""
        self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
    
    def get_lookup_table_metadata(self) -> dict:
        """
        Returns a dictionary of all loaded lookup tables and their column names.
        This is used to populate UI dropdowns.
        """
        if not self.lookup_tables:
            self.logger.warning("Lookup tables have not been loaded, cannot get metadata.")
            return {}

        # Create a dictionary where keys are table names and values are lists of column names
        table_metadata = {
            table_name: df.columns.tolist()
            for table_name, df in self.lookup_tables.items()
        }
        
        return table_metadata
    
    def _load_vendor_validation_mapping(self):
        """Load vendor validation mapping table (sample implementation)."""
        # Sample vendor validation mapping - replace with actual database table
        self.vendor_validation_mapping = {
            'usp_process_EITAmazonDailyAccrual': ['M','N'],
            'usp_process_EITAmazonDailyUS': ['M','N'],
            'usp_process_EITAmazonWeeklyUS': ['N'],
            'usp_process_EITAmazonWeeklyUSAccrual': ['N'],
            'usp_process_EITAmazonWeeklyUSAccrualKU': ['N', 'A'],
            'usp_process_EITUSReaderlinkFeed':['A'],
            'usp_process_EITGenericFeed':['A','B'],
            'usp_process_EITGenericFeedCA':['F'],
            'usp_process_EITGenericFeedHudsonDaily':['A','B'],
            'usp_process_EITGenericFeedPrintOnly':['A','B'],
            'usp_process_EITFiftyThirdStreet':['A'],
            'usp_process_EITHQNAFeed':['A'],
            'usp_process_EITHudsonNewsAirportWeeklyUS':['A','C'],
            'usp_process_EITTreelineFeed':['A'],
            'usp_process_EITUSBAMFeed':['E','A','E','A'], # One thing remaining,
            'usp_process_EITUSBNMainPrint':['U'],
            'usp_process_EITUSIngramFeed':['A','B'],
            'usp_process_EITGenericFeedAccrual':['A','B'],
            'usp_process_EITCPGenericFeed':['A','B','Z']
        }
        self.logger.info("Vendor validation mapping loaded")
    
    @lru_cache(maxsize=10000)
    def _convert_isbn10_to_isbn13(self, isbn10: str) -> Optional[str]:
        """Convert ISBN-10 to ISBN-13 with caching for performance."""
        if not isbn10 or pd.isna(isbn10):
            return None
            
        clean_isbn10 = str(isbn10).replace('-', '').replace(' ', '').upper()
        
        if len(clean_isbn10) != 10:
            return None
        
        if not (clean_isbn10[:9].isdigit() and (clean_isbn10[9].isdigit() or clean_isbn10[9] == 'X')):
            return None
        
        isbn13_base = '978' + clean_isbn10[:9]
        check_sum = sum(int(digit) * (1 if i % 2 == 0 else 3) for i, digit in enumerate(isbn13_base))
        check_digit = (10 - (check_sum % 10)) % 10
        
        return isbn13_base + str(check_digit)
    
    @lru_cache(maxsize=10000)
    def _convert_isbn13_to_isbn10(self, isbn13: str) -> Optional[str]:
        """Convert ISBN-13 to ISBN-10 with caching for performance."""
        if not isbn13 or pd.isna(isbn13):
            return None
        
        clean_isbn13 = str(isbn13).replace('-', '').replace(' ', '')
        
        if len(clean_isbn13) != 13 or not clean_isbn13.isdigit():
            return clean_isbn13
        
        if not clean_isbn13.startswith('978'):
            return clean_isbn13
        
        isbn9 = clean_isbn13[3:12]
        check_sum = sum(int(digit) * (10 - i) for i, digit in enumerate(isbn9))
        check_remainder = check_sum % 11
        int_chk2 = 11 - check_remainder
        
        if int_chk2 == 10:
            check_char = 'X'
        elif int_chk2 == 11:
            check_char = '0'
        else:
            check_char = str(int_chk2)
        
        return isbn9 + check_char
    
    def _standardize_input_columns(self, df: pd.DataFrame, 
                                 vendor_isbn13_col: str = 'VendorISBN13',
                                 vendor_isbn10_col: str = 'VendorISBN10',
                                 vendor_product_id_col: str = 'VendorProductID',
                                 hc_isbn_col: str = 'HCISBN') -> Tuple[pd.DataFrame, Dict[str, str]]:
        """Standardize input column names and return column mapping."""
        #df_result = df.copy()
        
        # Initialize HCISBN column if it doesn't exist
        if hc_isbn_col not in df.columns:
            df[hc_isbn_col] = None
        
        column_mapping = {
            'vendor_isbn13': vendor_isbn13_col,
            'vendor_isbn10': vendor_isbn10_col,
            'vendor_product_id': vendor_product_id_col,
            'hc_isbn': hc_isbn_col
        }
        
        return df, column_mapping
    
    # ==================== GENERALIZED VALIDATION FUNCTIONS ====================
    
    def _generic_direct_lookup(self, df: pd.DataFrame, column_mapping: Dict[str, str],
                           lookup_table_key: str, lookup_columns: List[str],
                           match_column: str, target_column: str,
                           additional_filters: Optional[Dict[str, Any]] = None,
                           validation_name: str = "Generic") -> pd.DataFrame:
        """
        Generic function for direct lookup validations. (Final Corrected Version)
        """
        # self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
        # self.db_manager.get_table('amazon_asin_lookup')
        if self.db_manager.get_table(lookup_table_key).empty:
            self.logger.warning(f"{lookup_table_key} table is empty for {validation_name}")
            return df
        self.logger.info(f"{column_mapping=}")
        if  column_mapping["match_column"] not in df.columns:
            self.logger.warning(f"Match column {match_column} not found for {validation_name}")
            return df
        
        null_mask = ((df[column_mapping['hc_isbn']].isna()) | (df[column_mapping['hc_isbn']] == ''))
        if not null_mask.any():
            return df
            
        lookup_data = self.db_manager.get_table(lookup_table_key)[lookup_columns].copy()
        
        if additional_filters:
            additional_cols = list(additional_filters.keys())
    
            # Get columns that aren't already in lookup_data
            new_cols = [col for col in additional_cols if col not in lookup_data.columns]
            
            if new_cols:
                lookup_data = lookup_data.join(self.db_manager.get_table(lookup_table_key)[new_cols])
            for filter_col, filter_val in additional_filters.items():
                if isinstance(filter_val, list):
                    lookup_data = lookup_data[lookup_data[filter_col].isin(filter_val)]
                else:
                    lookup_data = lookup_data[lookup_data[filter_col] == filter_val]
        
        lookup_data = lookup_data.drop_duplicates()
        
        if lookup_data.empty:
            self.logger.warning(f"No data after filtering for {validation_name}")
            return df
        
        left_key = column_mapping["match_column"]
        right_key = lookup_columns[0]
        
        # Force both join keys to be clean strings
        df[left_key] = df[left_key].astype(str).str.strip()
        lookup_data[right_key] = lookup_data[right_key].astype(str).str.strip()
        
        # ========================= ROBUST CLEANUP LOGIC =========================
        # 1. Remember the columns we have BEFORE the merge
        original_columns = set(df.columns)
        
        # 2. Perform the merge
        df = df.merge(
            lookup_data,
            left_on=left_key,
            right_on=right_key,
            how='left' # No suffixes needed with this method
        )
        
        # 3. Identify the column with the result we want. It's the target_column.
        #    Since we are not using suffixes, its name remains unchanged.
        result_col_name = target_column
        print(f"{result_col_name=}")
        print(f"{df.columns.tolist()=}")
        # Update records where HCISBN is null and a match was found.
        if result_col_name in df.columns:
            update_mask = ((df[column_mapping['hc_isbn']].isna()) | (df[column_mapping['hc_isbn']] == '')) & df[result_col_name].notna()
            print(f"{update_mask=}")
            df.loc[update_mask, column_mapping['hc_isbn']] = df.loc[update_mask, result_col_name]
            
            updated_count = update_mask.sum()
            self.logger.info(f"{validation_name}: Updated {updated_count} records")
        
        # 4. Identify all newly added columns by comparing the column sets
        newly_added_columns = list(set(df.columns) - original_columns)

        # 5. Drop only the columns that were newly added by the merge
        if newly_added_columns:
            df = df.drop(columns=newly_added_columns, errors='ignore')
        # ======================================================================

        return df
    
    def _generic_conversion_lookup(self, df: pd.DataFrame, column_mapping: Dict[str, str],
                               lookup_table_key: str, lookup_columns: List[str],
                               source_column: str, target_column: str,
                               conversion_func: Callable[[str], Optional[str]],
                               additional_conditions: Optional[Callable[[pd.DataFrame], pd.Series]] = None,
                               validation_name: str = "Generic Conversion") -> pd.DataFrame:
        """
        Generic function for conversion-based lookups. (Updated for consistent API)
        """
        # self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
        if self.db_manager.get_table(lookup_table_key).empty:
            return df
        
        if source_column not in df.columns:
            return df
        
        eligible_mask = df[column_mapping['hc_isbn']].isna()
        if additional_conditions:
            eligible_mask &= additional_conditions(df)
        
        if not eligible_mask.any():
            return df
        
        temp_converted_col = f'temp_converted_{validation_name.lower().replace(" ", "_")}'
        df[temp_converted_col] = pd.Series(index=df.index, dtype=object)
        df.loc[eligible_mask, temp_converted_col] = df.loc[eligible_mask, source_column].apply(conversion_func)
        # df.loc[eligible_mask, source_column] = df.loc[eligible_mask, source_column].apply(conversion_func)
        
        lookup_data = self.db_manager.get_table(lookup_table_key)[lookup_columns].drop_duplicates()
        
        # The join key is now the first item in lookup_columns.
        join_on_col = lookup_columns[0]

        df = df.merge(
            lookup_data,
            left_on=temp_converted_col,
            right_on=join_on_col,  # Use the new join key
            how='left',
            suffixes=('', '_lookup')
        )
        
        # The result value now comes from the target_column (with a suffix).
        result_col_name = f"{target_column}_lookup"

        if result_col_name in df.columns:
            update_mask = df[column_mapping['hc_isbn']].isna() & df[result_col_name].notna()
            df.loc[update_mask, column_mapping['hc_isbn']] = df.loc[update_mask, result_col_name]
            updated_count = update_mask.sum()
            self.logger.info(f"{validation_name}: Updated {updated_count} records")

        cols_to_drop = [temp_converted_col] + [f"{col}_lookup" for col in lookup_columns if f"{col}_lookup" in df.columns]
        df = df.drop(columns=cols_to_drop, errors='ignore')
        
        return df
    def _generic_jde_lookup(self, df: pd.DataFrame, column_mapping: Dict[str, str],
                          match_column: str, selling_company: str,
                          target_column:str,
                          lookup_columns:List[str],
                          company_code: Optional[str] = None,
                          selling_company_col:Optional[str]='C008_SellingCompany',
                          company_code_col:Optional[str]='C008_CompanyCode',
                          validation_name: str = "JDE Lookup") -> pd.DataFrame:
        """
        Generic function for JDE ProductMaster lookups (validations F, G, H, J, K).
        
        Parameters:
        -----------
        df : pd.DataFrame
            Input DataFrame
        column_mapping : Dict[str, str]
            Column name mapping
        match_column : str
            Column to match on ('vendor_isbn13' or 'vendor_isbn10')
        selling_company : str
            Selling company filter
        company_code : Optional[str]
            Company code filter (if required)
        validation_name : str
            Name for logging
            
        Returns:
        --------
        pd.DataFrame: Updated DataFrame
        """
        # self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
        if self.db_manager.get_table('jde_master').empty:
            return df
        
        if  column_mapping["match_column"] not in df.columns:
            return df
        
        # Build filters
        filters = {selling_company_col: selling_company}
        if company_code:
            filters[company_code_col] = company_code
        
        # Determine lookup columns and target based on match column
        # if 'isbn13' in match_column:
        #     lookup_columns = ['C008_ISBN']
        #     target_column = 'C008_ISBN'
        # else:  # isbn10
        #     lookup_columns = ['C008_ISBN10', 'C008_ISBN']
        #     target_column = 'C008_ISBN'
        
        return self._generic_direct_lookup(
            df, column_mapping, 'jde_master', lookup_columns,
            match_column, target_column, filters, validation_name
        )
    
    # ==================== SPECIFIC VALIDATION METHODS USING GENERALIZED FUNCTIONS ====================
    
    def validation_A(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation A: VendorISBN13 = F001_ISBN"""
        return self._generic_direct_lookup(
            df, column_mapping, 'product_master_all', ['F001_ISBN'],
            'vendor_isbn13', 'F001_ISBN', validation_name="A"
        )
    
    def validation_B(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation B: VendorISBN10 = F001_ISBN10"""
        return self._generic_direct_lookup(
            df, column_mapping, 'product_master_all', ['F001_ISBN10', 'F001_ISBN'],
            'vendor_isbn10', 'F001_ISBN', validation_name="B"
        )
    
    def validation_C(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation C: Update ISBN from V035_IngramTitleFile"""
        return self._generic_direct_lookup(
            df, column_mapping, 'ingram_title_file', ['ISBN13'],
            'vendor_isbn13', 'ISBN13', validation_name="C"
        )
    
    def validation_D(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation D: udf_ConvertISBN10(VendorISBN13) = F001_ISBN10"""
        return self._generic_conversion_lookup(
            df, column_mapping, 'product_master_all', ['F001_ISBN10', 'F001_ISBN'],
            'vendor_isbn13', 'F001_ISBN10', self._convert_isbn13_to_isbn10, validation_name="D"
        )
    
    def validation_E(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation E: udf_ConvertISBN13(VendorISBN13) = F001_ISBN AND len(VendorISBN13) = 10"""
        length_condition = lambda df: df[column_mapping['vendor_isbn13']].astype(str).str.len() == 10
        return self._generic_conversion_lookup(
            df, column_mapping, 'product_master_all', ['F001_ISBN'],
            'vendor_isbn13', 'F001_ISBN', self._convert_isbn10_to_isbn13,
            additional_conditions=length_condition, validation_name="E"
        )
    
    def validation_F(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation F: JDE ProductMaster SellingCompany = '30001'"""
        return self._generic_jde_lookup(df, column_mapping, 'vendor_isbn13', '30001', validation_name="F")
    
    def validation_G(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation G: JDE ProductMaster SellingCompany = '10001', CompanyCode = 'NA'"""
        return self._generic_jde_lookup(df, column_mapping, 'vendor_isbn13', '10001', 'NA', validation_name="G")
    
    def validation_H(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation H: JDE ProductMaster SellingCompany = '80001'"""
        return self._generic_jde_lookup(df, column_mapping, 'vendor_isbn13', '80001', validation_name="H")
    
    def validation_J(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation J: JDE ProductMaster VendorISBN10, SellingCompany = '10001', CompanyCode = 'NA'"""
        return self._generic_jde_lookup(df, column_mapping, 'vendor_isbn10', '10001', 'NA', validation_name="J")
    
    def validation_K(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation K: JDE ProductMaster VendorISBN10, SellingCompany = '80001'"""
        return self._generic_jde_lookup(df, column_mapping, 'vendor_isbn10', '80001', validation_name="K")
    
    def validation_L(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation L: SET HCISBN = VendorISBN13 WHERE VendorISBN13 LIKE '978%' OR '979%'"""
        # Check for valid ISBN-13 patterns and null HCISBN
        valid_isbn13_mask = (
            df[column_mapping['hc_isbn']].isna() & 
            (df[column_mapping['vendor_isbn13']].astype(str).str.match(r'^978\d{10}', na=False) | 
             df[column_mapping['vendor_isbn13']].astype(str).str.match(r'^979\d{10}', na=False))
        )
        
        # Set HCISBN to VendorISBN13 for valid patterns
        df.loc[valid_isbn13_mask, column_mapping['hc_isbn']] = df.loc[valid_isbn13_mask, column_mapping['vendor_isbn13']]
        
        updated_count = valid_isbn13_mask.sum()
        self.logger.info(f"Validation L: Updated {updated_count} records with valid ISBN-13 patterns")
        return df
    
    def validation_M(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation M: Pad VendorProductID"""
        # Pad VendorProductID for non-ASIN products
        non_asin_mask = ~df[column_mapping['vendor_product_id']].astype(str).str.startswith('B', na=False)
        df.loc[non_asin_mask, column_mapping['vendor_product_id']] = (
            df.loc[non_asin_mask, column_mapping['vendor_product_id']].astype(str).str.zfill(int(column_mapping['padding_digits']))
        )
        
        padded_count = non_asin_mask.sum()
        self.logger.info(f"Validation M: Padded {padded_count} VendorProductID values")
        return df
    
    def validation_N(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation N: EXEC usp_Process_AmazonAsinIsbnLookup"""
        try:
            # Initialize VendorISBN13 column if it doesn't exist
            # if column_mapping['vendor_isbn13'] not in df.columns:
            #     df[column_mapping['vendor_isbn13']] = None
                
            # Process Amazon ASIN ISBN lookup using the existing method
            df = self._process_amazon_asin_isbn_lookup(
                df,
                vendor_product_id_col=column_mapping['vendor_product_id'],
                hc_isbn_col=column_mapping['hc_isbn']
            )
            
            # Track invalid identifiers
            invalid_records = df[df[column_mapping['hc_isbn']].isna()]
            if len(invalid_records) > 0:
                invalid_info = {
                    'timestamp': datetime.now(),
                    'method': 'N - Amazon ASIN Lookup',
                    'count': len(invalid_records),
                    'records': invalid_records[[column_mapping['vendor_product_id']]].to_dict('records')
                }
                self.invalid_identifiers.append(invalid_info)
            
            self.logger.info(f"Validation N: Amazon ASIN lookup completed, {len(invalid_records)} invalid identifiers")
            
        except Exception as e:
            self.logger.error(f"Validation N failed: {str(e)}")
            traceback.print_exc()
        
        return df
    
    def validation_P(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation P: DWAncillaryProductData WHERE SellingCompany = '10001'"""
        return self._generic_direct_lookup(
            df, column_mapping, 'dw_ancillary_product_data', ['F013_ISBN'],
            'vendor_isbn13', 'F013_ISBN', validation_name="P"
        )
    
    def validation_Z(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation U: Convert 10-digit ISBNs to 13-digit ISBNs in-place."""
        
        # Get the name of the column to modify from the mapping
        col_to_update = column_mapping['vendor_isbn13']
        
        update_mask = df[col_to_update].astype(str).str.len() == 10
        
        # Apply the conversion function only to the selected rows
        if update_mask.any():
            df.loc[update_mask, col_to_update] = df.loc[update_mask, col_to_update].apply(self._convert_isbn10_to_isbn13)
            
            updated_count = update_mask.sum()
            self.logger.info(f"Validation Z: Converted {updated_count} records from ISBN-10 to ISBN-13 in-place.")
            
        else:
            self.logger.info("Validation Z: No 10-digit ISBNs found to convert.")
            
        return df
    def validation_AA(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation AA: Delete rows where HCISBN doesn't start with '978' or '979'."""
        
        # Get the name of the column to check from the mapping
        isbn_col = column_mapping['hc_isbn']
        
        # Create mask for rows to keep (HCISBN starts with '978' or '979')
        keep_mask = (df[isbn_col].astype(str).str.startswith('978') | 
                    df[isbn_col].astype(str).str.startswith('979'))
        
        # Count rows that will be deleted
        delete_count = (~keep_mask).sum()
        
        if delete_count > 0:
            # Filter dataframe to keep only valid ISBNs
            df = df[keep_mask].copy()
            self.logger.info(f"Validation AA: Deleted {delete_count} records with invalid HCISBN (not starting with 978 or 979).")
        else:
            self.logger.info("Validation AA: No invalid HCISBN records found to delete.")
        
        return df
    def validation_ISBN_override(self, df: pd.DataFrame, column_mapping: Dict[str, str]) -> pd.DataFrame:
        """Validation: Overrides VendorISBN13 with a corrected value from a lookup table."""
        # self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
        # override_df = self.lookup_tables.get(column_mapping['lookup_table'])
        override_df = self.db_manager.get_table(column_mapping['lookup_table'])
        if override_df is None or override_df.empty:
            self.logger.warning("ISBN Override table is not loaded or is empty. Skipping.")
            return df

        update_col = column_mapping['source_comparison_column']
        lookup_col = column_mapping['lookup_column']

        # --- FIX: Ensure join keys are the same data type (string) ---
        df[update_col] = df[update_col].astype(str)
        override_df[lookup_col] = override_df[lookup_col].astype(str)
        # -------------------------------------------------------------

        # Merge to find which rows have a corrected ISBN
        merged_df = df.merge(
            override_df,
            left_on=update_col,
            right_on=lookup_col,
            how='left'
        )

        # Update the original column only where a corrected ISBN was found
        update_mask = merged_df[column_mapping['target_column']].notna()
        if update_mask.any():
            df.loc[update_mask, update_col] = merged_df.loc[update_mask, column_mapping['target_column']]
            updated_count = update_mask.sum()
            self.logger.info(f"ISBN Override: Corrected {updated_count} records in column '{update_col}'.")
        
        return df
    
    # ==================== AMAZON ASIN LOOKUP AND SUPPORT METHODS ====================
    
    def _process_amazon_asin_isbn_lookup(self, df_input: pd.DataFrame,
                                     vendor_product_id_col: str = 'VendorProductID',
                                     vendor_isbn13_col: str = 'VendorISBN13',
                                     hc_isbn_col: str = 'HCISBN') -> pd.DataFrame:
        """
        Processes Amazon ASIN to ISBN lookups using a prioritized, multi-step fallback logic.
        """
        df_result = df_input.copy()
        if hc_isbn_col not in df_result.columns:
            df_result[hc_isbn_col] = pd.NA

        self._refresh_amazon_asin_lookup()

        # pma_10001 = self.lookup_tables['product_master'][self.lookup_tables['product_master']['F001_SellingCompany'] == '10001']
        # asin_lookup = self.lookup_tables['amazon_asin_lookup']
        asin_lookup = self.db_manager.get_table('amazon_asin_lookup')
        # isbn10_lookup = self.lookup_tables['product_master_isbn10']
        isbn10_lookup = self.db_manager.get_table('product_master_isbn10')
        print(f"{isbn10_lookup.columns.tolist()=}")
        # mapper0a = pma_10001.drop_duplicates(subset=['F001_ISBN10']).set_index('F001_ISBN10')['F001_ISBN']
        mapper1 = isbn10_lookup.drop_duplicates(subset=['F004_ISBN10']).set_index('F004_ISBN10')['F004_ISBN']

        is_977 = asin_lookup['ISBN'].astype(str).str.startswith('977')
        non_977_lookup = asin_lookup[~is_977]
        counts = non_977_lookup.groupby('ASIN')['ASIN'].transform('count')
        mapper2 = non_977_lookup[counts == 1].drop_duplicates(subset=['ASIN']).set_index('ASIN')['ISBN']
        mapper3 = non_977_lookup[counts > 1].sort_values('DateAddedView', ascending=False).drop_duplicates(subset=['ASIN']).set_index('ASIN')['ISBN']

        _977_lookup = asin_lookup[is_977]
        counts_977 = _977_lookup.groupby('ASIN')['ASIN'].transform('count')
        mapper5 = _977_lookup[counts_977 == 1].drop_duplicates(subset=['ASIN']).set_index('ASIN')['ISBN']
        mapper6 = _977_lookup[counts_977 > 1].sort_values('DateAddedView', ascending=False).drop_duplicates(subset=['ASIN']).set_index('ASIN')['ISBN']

        mapper7 = asin_lookup.sort_values('DateAddedView', ascending=False).drop_duplicates(subset=['ASIN']).set_index('ASIN')['ISBN']

        # mask_0a = (df_result[vendor_isbn13_col].astype(str).str.len() == 10)
        # df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result.loc[mask_0a, vendor_isbn13_col].map(mapper0a))
        # df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result[vendor_isbn13_col])
        
        df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result[vendor_product_id_col].map(mapper1))
        df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result[vendor_product_id_col].map(mapper2))
        df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result[vendor_product_id_col].map(mapper3))
        df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result[vendor_product_id_col].map(mapper5))
        df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result[vendor_product_id_col].map(mapper6))
        df_result[hc_isbn_col] = df_result[hc_isbn_col].fillna(df_result[vendor_product_id_col].map(mapper7))

        return df_result
    
    def _refresh_amazon_asin_lookup(self):
        """Refresh the Amazon ASIN lookup table if needed."""
        current_date = datetime.now().date()
        current_time = datetime.now().time()
        cutoff_time = time(6, 55)
        
        needs_refresh = False
        if self.db_manager.get_table('amazon_asin_lookup').empty:
            needs_refresh = True
        elif 'DateAddedTable' in self.db_manager.get_table('amazon_asin_lookup').columns:
            max_date = pd.to_datetime(self.db_manager.get_table('amazon_asin_lookup')['DateAddedTable']).dt.date.max()
            if max_date < current_date and current_time > cutoff_time:
                needs_refresh = True
        
        if needs_refresh:
            try:
                with pyodbc.connect(self.connection_string) as conn:
                    self.db_manager.in_memory_cache['amazon_asin_lookup'] = pd.read_sql_query("""
                        SELECT ASIN, ISBN, DateAddedView, SellingCompany, DateAddedTable
                        FROM dbo.AmazonASINLookup WITH(NOLOCK)
                    """, conn)
                    self.logger.info("Amazon ASIN lookup table refreshed")
            except Exception as e:
                self.logger.error(f"Failed to refresh Amazon ASIN lookup: {str(e)}")
    
    # ==================== MAIN PROCESSING METHODS ====================
    
    def get_vendor_validation_sequence(self, vendor_name: str) -> List[str]:
        """
        Get the validation sequence for a specific vendor.
        
        Parameters:
        -----------
        vendor_name : str
            Name of the vendor (e.g., 'amazon', 'ingram')
            
        Returns:
        --------
        List[str]: List of validation methods to execute in order
        """
        vendor_name_lower = vendor_name.lower()
        return self.vendor_validation_mapping.get(vendor_name_lower, self.vendor_validation_mapping['default'])
    
    def execute_validation_sequence(self, df: pd.DataFrame, 
                                  validation_sequence: List[str],
                                  vendor_isbn13_col: str = 'VendorISBN13',
                                  vendor_isbn10_col: str = 'VendorISBN10',
                                  vendor_product_id_col: str = 'VendorProductID',
                                  hc_isbn_col: str = 'HCISBN') -> pd.DataFrame:
        """
        Execute a sequence of validations on the DataFrame.
        
        Parameters:
        -----------
        df : pd.DataFrame
            Input DataFrame to process
        validation_sequence : List[str]
            List of validation methods to execute (e.g., ['A', 'B', 'C'])
        vendor_isbn13_col : str
            Column name for vendor ISBN13
        vendor_isbn10_col : str
            Column name for vendor ISBN10
        vendor_product_id_col : str
            Column name for vendor product ID
        hc_isbn_col : str
            Column name for HC ISBN output
            
        Returns:
        --------
        pd.DataFrame: Processed DataFrame with HCISBN populated
        """
        # Standardize input columns
        df_result, column_mapping = self._standardize_input_columns(
            df, vendor_isbn13_col, vendor_isbn10_col, vendor_product_id_col, hc_isbn_col
        )
        
        # Map validation methods to functions
        validation_methods = {
            'A': self.validation_A,
            'B': self.validation_B,
            'C': self.validation_C,
            'D': self.validation_D,
            'E': self.validation_E,
            'F': self.validation_F,
            'G': self.validation_G,
            'H': self.validation_H,
            'J': self.validation_J,
            'K': self.validation_K,
            'L': self.validation_L,
            'M': self.validation_M,
            'N': self.validation_N,
            'P': self.validation_P,
            'Z': self.validation_Z,
        }
        
        # Execute validations in sequence
        total_initial_nulls = df_result[column_mapping['hc_isbn']].isna().sum()
        self.logger.info(f"Starting validation sequence {validation_sequence} with {total_initial_nulls} null HCISBN records")
        
        for validation_code in validation_sequence:
            if validation_code in validation_methods:
                try:
                    nulls_before = df_result[column_mapping['hc_isbn']].isna().sum()
                    df_result = validation_methods[validation_code](df_result, column_mapping)
                    nulls_after = df_result[column_mapping['hc_isbn']].isna().sum()
                    resolved = nulls_before - nulls_after
                    
                    self.logger.info(f"Validation {validation_code}: Resolved {resolved} records, {nulls_after} remaining nulls")
                    
                    # Early exit if all records are resolved
                    if nulls_after == 0:
                        self.logger.info("All records resolved, stopping validation sequence early")
                        break
                        
                except Exception as e:
                    self.logger.error(f"Error in validation {validation_code}: {str(e)}")
                    raise Exception(e)
                    continue
            else:
                self.logger.warning(f"Unknown validation code: {validation_code}")
        
        final_nulls = df_result[column_mapping['hc_isbn']].isna().sum()
        total_resolved = total_initial_nulls - final_nulls
        success_rate = (total_resolved / total_initial_nulls * 100) if total_initial_nulls > 0 else 100
        
        self.logger.info(f"Validation sequence completed: {total_resolved}/{total_initial_nulls} records resolved ({success_rate:.2f}%)")
        
        return df_result
    
    def process_vendor_data(self, df: pd.DataFrame, 
                          vendor_name: str,
                          vendor_isbn13_col: str = 'VendorISBN13',
                          vendor_isbn10_col: str = 'VendorISBN10',
                          vendor_product_id_col: str = 'VendorProductID',
                          hc_isbn_col: str = 'HCISBN') -> pd.DataFrame:
        """
        Process vendor data using vendor-specific validation sequence.
        
        Parameters:
        -----------
        df : pd.DataFrame
            Input DataFrame to process
        vendor_name : str
            Name of the vendor (determines validation sequence)
        vendor_isbn13_col : str
            Column name for vendor ISBN13
        vendor_isbn10_col : str
            Column name for vendor ISBN10
        vendor_product_id_col : str
            Column name for vendor product ID
        hc_isbn_col : str
            Column name for HC ISBN output
            
        Returns:
        --------
        pd.DataFrame: Processed DataFrame
        """
        validation_sequence = self.get_vendor_validation_sequence(vendor_name)
        self.logger.info(f"Processing {len(df)} records for vendor '{vendor_name}' with validation sequence: {validation_sequence}")
        
        return self.execute_validation_sequence(
            df, validation_sequence, vendor_isbn13_col, vendor_isbn10_col, vendor_product_id_col, hc_isbn_col
        )
    
    
    def get_processing_summary(self) -> Dict[str, Any]:
        """
        Get a summary of the processing results.
        
        Returns:
        --------
        Dict[str, Any]: Summary statistics and invalid identifiers
        """
        return {
            'lookup_tables_loaded': {table: len(df) for table, df in self.lookup_tables.items()},
            'invalid_identifiers': self.invalid_identifiers,
            'vendor_validation_mapping': self.vendor_validation_mapping
        }
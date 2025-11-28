from datetime import datetime, timedelta
import re
from typing import Dict, List, Any, Optional
import calendar
import traceback
 
class DateOperationsProcessor:
    """
    A generic class to process date operations on DataFrames based on JSON configurations.
    Supports various date manipulation operations with flexible filtering.
    Optimized for DataFrames where all rows have the same DATAFEEDID.
    """
    
    def __init__(self, connection_string: str, db_manager,period: str = 'Weekly'):
        """
        Initialize the DateOperationsProcessor.
        
        Args:
            connection_string (str): SQL Server connection string
            period (str): Default period type ('Weekly' or 'Daily')
        """
        self.connection_string = connection_string
        self.db_manager= db_manager
        self.period = period
        
        # Setup logging
        self.logger = logging.getLogger(__name__)
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
            handler.setFormatter(formatter)
            self.logger.addHandler(handler)
            self.logger.setLevel(logging.INFO)
        
        # Initialize lookup tables
        self.lookup_tables = {}
        # self._load_all_lookup_tables()
        
        # Add StartDate and EndDate columns to DataFrame if they don't exist
        self.required_date_columns = ['StartDate', 'EndDate']
        
        # Cache for DataFrame-level properties
        self._df_cache = {}
    
    def _load_all_lookup_tables(self):
        """Load all required lookup tables from SQL Server."""
        self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
            
    
    def _get_dataframe_datafeed_id(self, df: pd.DataFrame) -> Optional[int]:
        """
        Get the DATAFEEDID for the DataFrame (assumes all rows have the same value).
        Caches the result for performance.
        
        Args:
            df (pd.DataFrame): Input DataFrame
            
        Returns:
            Optional[int]: DATAFEEDID if exists and consistent, None otherwise
        """
        df_id = id(df)
        
        if df_id in self._df_cache and 'datafeed_id' in self._df_cache[df_id]:
            return self._df_cache[df_id]['datafeed_id']
        
        if df_id not in self._df_cache:
            self._df_cache[df_id] = {}
        
        if 'DATAFEEDID' not in df.columns or df.empty:
            self._df_cache[df_id]['datafeed_id'] = None
            return None
        
        # Check if all rows have the same DATAFEEDID
        unique_datafeeds = df['DATAFEEDID'].dropna().unique()
        
        if len(unique_datafeeds) == 1:
            datafeed_id = int(unique_datafeeds[0])
            self._df_cache[df_id]['datafeed_id'] = datafeed_id
            self.logger.info(f"DataFrame has consistent DATAFEEDID: {datafeed_id}")
            return datafeed_id
        elif len(unique_datafeeds) == 0:
            self._df_cache[df_id]['datafeed_id'] = None
            self.logger.warning("No valid DATAFEEDID found in DataFrame")
            return None
        else:
            self._df_cache[df_id]['datafeed_id'] = 'mixed'
            self.logger.warning(f"DataFrame has mixed DATAFEEDID values: {unique_datafeeds}")
            return 'mixed'
    
    def _get_dataframe_period(self, df: pd.DataFrame) -> str:
        """
        Get the period type for the DataFrame (optimized for consistent DATAFEEDID).
        
        Args:
            df (pd.DataFrame): Input DataFrame
            
        Returns:
            str: Period type ('Weekly' or 'Daily')
        """
        df_id = id(df)
        
        if df_id in self._df_cache and 'period' in self._df_cache[df_id]:
            return self._df_cache[df_id]['period']
        
        if df_id not in self._df_cache:
            self._df_cache[df_id] = {}
        
        # First check if there's a consistent REPORTINGPERIODTYPE column
        if 'REPORTINGPERIODTYPE' in df.columns:
            unique_periods = df['REPORTINGPERIODTYPE'].dropna().unique()
            if len(unique_periods) == 1:
                period = unique_periods[0]
                self._df_cache[df_id]['period'] = period
                self.logger.info(f"DataFrame has consistent REPORTINGPERIODTYPE: {period}")
                return period
        
        # If no consistent REPORTINGPERIODTYPE, use DATAFEEDID lookup
        datafeed_id = self._get_dataframe_datafeed_id(df)
        
        if datafeed_id and datafeed_id != 'mixed':
            period = self.get_period_for_datafeed(datafeed_id)
            self._df_cache[df_id]['period'] = period
            return period
        
        # Fallback to default period
        self._df_cache[df_id]['period'] = self.period
        return self.period
    
    def get_period_for_datafeed(self, datafeed_id: int) -> str:
        """Get the period (Weekly/Daily) for a given DataFeedID."""
        period_row = self.lookup_tables['datafeed_period'][
            self.lookup_tables['datafeed_period']['C004_DataFeedID'] == datafeed_id
        ]
        return period_row['C004_Period'].iloc[0] if not period_row.empty else self.period
    
    def _ensure_date_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Ensure StartDate and EndDate columns exist in DataFrame."""
        df_copy = df.copy()
        
        for col in self.required_date_columns:
            if col not in df_copy.columns:
                df_copy[col] = pd.NaT
                self.logger.info(f"Added {col} column to DataFrame")
        
        # Convert to datetime if they're not already
        for col in self.required_date_columns:
            if col in df_copy.columns:
                df_copy[col] = pd.to_datetime(df_copy[col], errors='coerce')
        
        return df_copy
    
    def _apply_filter(self, df: pd.DataFrame, filter_config: List[Dict]) -> pd.Series:
        """
        Apply filtering conditions to DataFrame.
        
        Args:
            df (pd.DataFrame): Input DataFrame
            filter_config (List[Dict]): List of filter conditions
            
        Returns:
            pd.Series: Boolean mask for filtered rows
        """
        if not filter_config:
            return pd.Series([True] * len(df))
        
        combined_mask = pd.Series([True] * len(df))
        
        for filter_condition in filter_config:
            col = filter_condition['col']
            op = filter_condition['op']
            val = filter_condition.get('val')
            if df[col].dtype == 'object':
                val = str(val)
            elif pd.api.types.is_numeric_dtype(df[col]):
                val = pd.to_numeric(val)
            if col not in df.columns:
                self.logger.warning(f"Column {col} not found in DataFrame")
                continue
            
            if op == 'eq':
                mask = df[col] == val
            elif op == 'ne':
                mask = df[col] != val
            elif op == 'in':
                mask = df[col].isin(val)
            elif op == 'not in':
                mask = ~df[col].isin(val)
            elif op == 'gt':
                if isinstance(val, str):
                    val = pd.to_datetime(val)
                mask = df[col] > val
            elif op == 'lt':
                if isinstance(val, str):
                    val = pd.to_datetime(val)
                mask = df[col] < val
            elif op == 'ge':
                if isinstance(val, str):
                    val = pd.to_datetime(val)
                mask = df[col] >= val
            elif op == 'le':
                if isinstance(val, str):
                    val = pd.to_datetime(val)
                mask = df[col] <= val
            elif op == 'is_null':
                mask = df[col].isna()
            elif op == 'is_not_null':
                mask = df[col].notna()
            elif op == 'contains':
                mask = df[col].astype(str).str.contains(str(val), na=False)
            elif op == 'not contains':
                mask = ~df[col].astype(str).str.contains(str(val), na=False)
            else:
                self.logger.warning(f"Unknown operator: {op}")
                continue
            
            combined_mask = combined_mask & mask
        
        return combined_mask
    
    # Generic Operation Functions
    
    def _parse_dates(self, date_series):
        """
        Simplified date parser.
        First tries without separator (YYYYMMDD), then with separators.
        """
        date_series = date_series.astype(str).str.strip()
        
        # Check if dates look like they have no separators (8 digits)
        no_separator_mask = date_series.str.match(r'^\d{8}$', na=False)
        
        result = pd.Series([pd.NaT] * len(date_series), index=date_series.index)
        
        # Parse dates without separators
        if no_separator_mask.any():
            result.loc[no_separator_mask] = pd.to_datetime(
                date_series[no_separator_mask],
                format='%Y%m%d',
                errors='coerce'
            )
        
        # Parse dates with separators using pandas' flexible parser
        with_separator_mask = ~no_separator_mask
        if with_separator_mask.any():
            result.loc[with_separator_mask] = pd.to_datetime(
                date_series[with_separator_mask],
                errors='coerce'
            )
        
        return result

    def calculate_missing_dates(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Calculate missing dates based on source column and period mapping."""
        df_copy = df.copy()
        
        source_col = config.get('source_col')
        target_col = config.get('target_col')
        period_col = config.get('period_col', 'REPORTINGPERIODTYPE')
        period_map = config.get('period_map', {})
        offset_days = config.get('offset_days')
        filter_config = config.get('filter', [])
        
        mask = self._apply_filter(df_copy, filter_config)
        if target_col not in df_copy.columns:
            df_copy[target_col] = pd.NaT
        if source_col in df_copy.columns and target_col in df_copy.columns:
            # Optimize for consistent period across DataFrame
            df_copy[source_col] = self._parse_dates(df_copy[source_col])
            if offset_days is not None:
                # Use fixed offset for all rows
                valid_source = df_copy[mask & df_copy[source_col].notna()]
                df_copy.loc[valid_source.index, target_col] = valid_source[source_col] + timedelta(days=offset_days)
            else:
                # Check if we can use DataFrame-level period optimization
                df_period = self._get_dataframe_period(df_copy)
                
                if period_col not in df_copy.columns or df_copy[period_col].dropna().nunique() <= 1:
                    # All rows have the same period, optimize
                    offset = period_map.get(df_period, 0)
                    valid_source = df_copy[mask & df_copy[source_col].notna()]
                    df_copy.loc[valid_source.index, target_col] = valid_source[source_col] + timedelta(days=offset)
                else:
                    # Mixed periods, process individually
                    for idx in df_copy[mask].index:
                        if pd.notna(df_copy.loc[idx, source_col]):
                            if period_col in df_copy.columns:
                                period = df_copy.loc[idx, period_col]
                            else:
                                period = df_period
                            
                            offset = period_map.get(period, 0)
                            df_copy.loc[idx, target_col] = df_copy.loc[idx, source_col] + timedelta(days=offset)
        
        return df_copy
    
    def adjust_to_weekday(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Adjust date to specific weekday."""
        df_copy = df.copy()
        
        date_col = config.get('date_col')
        target_weekday = config.get('target_weekday', 'monday').lower()
        direction = config.get('direction', 'previous').lower()
        filter_config = config.get('filter', [])
        
        weekday_map = {
            'monday': 0, 'tuesday': 1, 'wednesday': 2, 'thursday': 3,
            'friday': 4, 'saturday': 5, 'sunday': 6
        }
        
        target_day = weekday_map.get(target_weekday, 0)
        mask = self._apply_filter(df_copy, filter_config)
        df_copy[date_col] = pd.to_datetime(df_copy[date_col], errors='coerce')
        # Vectorized approach for better performance
        valid_dates = df_copy[mask & df_copy[date_col].notna()]
        
        if not valid_dates.empty:
            current_weekdays = valid_dates[date_col].dt.weekday
            
            if direction == 'previous':
                days_diff = (current_weekdays - target_day) % 7
                days_diff = days_diff.where(days_diff != 0, 7)
                new_dates = valid_dates[date_col] - pd.to_timedelta(days_diff, unit='D')
            else:  # next
                days_diff = (target_day - current_weekdays) % 7
                days_diff = days_diff.where(days_diff != 0, 7)
                new_dates = valid_dates[date_col] + pd.to_timedelta(days_diff, unit='D')
            
            df_copy.loc[valid_dates.index, date_col] = new_dates
        
        return df_copy
    
    def extract_date_from_filename(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Extract date from filename using various patterns."""
        df_copy = df.copy()
        
        filename_col = config.get('filename_col', 'FILENAME')
        target_col = config.get('target_col')
        pattern_type = config.get('pattern_type', 'default')
        adjust_days = config.get('adjust_days', 0)  # Days to add/subtract after extraction
        filter_config = config.get('filter', [])
        
        mask = self._apply_filter(df_copy, filter_config)
        
        for idx in df_copy[mask].index:
            filename = df_copy.loc[idx, filename_col] if filename_col in df_copy.columns else ''
            if filename:
                extracted_date = None

                if pattern_type == 'underscore_date':
                    extracted_date = self._extract_date_underscore_pattern(filename)
                elif pattern_type == 'daily_date':
                    extracted_date = self._extract_daily_date_pattern(filename)
                elif pattern_type == 'mdyy_format':
                    extracted_date = self._extract_mdyy_pattern(filename)
                elif pattern_type == 'underscore_mmddyyyy':
                    extracted_date = self._extract_mmddyyyy_pattern(filename)
                elif pattern_type == 'complex_parsing':
                    extracted_date = self._extract_complex_date_pattern(filename)
                elif pattern_type == 'numeric_only':
                    extracted_date = self._extract_numeric_date_pattern(filename)
                elif pattern_type == 'position_based':
                    start_pos = config.get('start_position', 0)
                    end_pos = config.get('end_position', len(filename))
                    extracted_date = self._extract_position_based_date(filename, start_pos, end_pos)
                elif pattern_type == 'special_38888':
                    extracted_date = self._extract_38888_pattern(filename)
                
                if extracted_date:
                    # Apply adjustment if specified
                    if adjust_days != 0:
                        extracted_date = extracted_date + timedelta(days=adjust_days)
                    df_copy.loc[idx, target_col] = extracted_date
        
        return df_copy
    
    def set_date_range(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Set date range based on period type."""
        df_copy = df.copy()
        
        start_col = config.get('start_col')
        end_col = config.get('end_col')
        period_col = config.get('period_col', 'REPORTINGPERIODTYPE')
        period_offsets = config.get('period_offsets', {})
        filter_config = config.get('filter', [])
        
        mask = self._apply_filter(df_copy, filter_config)
        
        # Optimize for consistent period across DataFrame
        df_period = self._get_dataframe_period(df_copy)
        
        if period_col not in df_copy.columns or df_copy[period_col].dropna().nunique() <= 1:
            # All rows have the same period, optimize
            offset = period_offsets.get(df_period, 0)
            valid_end_dates = df_copy[mask & df_copy[end_col].notna()]
            df_copy.loc[valid_end_dates.index, start_col] = valid_end_dates[end_col] + timedelta(days=offset)
        else:
            # Mixed periods, process individually
            for idx in df_copy[mask].index:
                if pd.notna(df_copy.loc[idx, end_col]):
                    if period_col in df_copy.columns:
                        period = df_copy.loc[idx, period_col]
                    else:
                        period = df_period
                    
                    offset = period_offsets.get(period, 0)
                    df_copy.loc[idx, start_col] = df_copy.loc[idx, end_col] + timedelta(days=offset)
        
        return df_copy
    
    def delete_rows(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Delete rows based on conditions."""
        df_copy = df.copy()
        
        filter_config = config.get('filter', [])
        mask = self._apply_filter(df_copy, filter_config)
        
        rows_before = len(df_copy)
        df_copy = df_copy[~mask]
        rows_after = len(df_copy)
        
        self.logger.info(f"Deleted {rows_before - rows_after} rows")
        
        # Clear cache for the new DataFrame
        self._df_cache.pop(id(df_copy), None)
        
        return df_copy
    
    def weekend_adjustment(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Adjust dates based on weekend logic."""
        df_copy = df.copy()
        
        date_col = config.get('date_col')
        adjustment_map = config.get('adjustment_map', {})  # {weekday: days_offset}
        result = {}
        for key, value in adjustment_map.items():
            try:
                new_key = int(key)
                result[new_key] = value
            except (ValueError, TypeError):
                result[key] = value  # Keep original key if conversion fails
        adjustment_map = result
        filter_config = config.get('filter', [])
        
        mask = self._apply_filter(df_copy, filter_config)
        df_copy[date_col] = pd.to_datetime(df_copy[date_col], errors='coerce')
        # Vectorized approach for better performance
        valid_dates = df_copy[mask & df_copy[date_col].notna()]
        
        if not valid_dates.empty:
            weekdays = valid_dates[date_col].dt.weekday
            
            for weekday, offset in adjustment_map.items():
                weekday_mask = weekdays == weekday
                if weekday_mask.any():
                    df_copy.loc[valid_dates.index[weekday_mask], date_col] += timedelta(days=offset)
        
        return df_copy
    
    def set_null_dates(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Set dates where they are null based on other columns."""
        df_copy = df.copy()
        
        target_col = config.get('target_col')
        source_col = config.get('source_col')
        offset_days = config.get('offset_days', 0)
        period_col = config.get('period_col', 'REPORTINGPERIODTYPE')
        period_offsets = config.get('period_offsets', {})
        filter_config = config.get('filter', [])
        
        # Apply filter and null check
        filter_mask = self._apply_filter(df_copy, filter_config)
        null_mask = df_copy[target_col].isna()
        source_not_null_mask = df_copy[source_col].notna() if source_col in df_copy.columns else pd.Series([True] * len(df_copy))
        
        combined_mask = filter_mask & null_mask & source_not_null_mask
        
        # Optimize for consistent period across DataFrame
        df_period = self._get_dataframe_period(df_copy)
        
        if period_col not in df_copy.columns or df_copy[period_col].dropna().nunique() <= 1:
            # All rows have the same period, optimize
            if period_offsets and df_period in period_offsets:
                offset = period_offsets[df_period]
            else:
                offset = offset_days
            
            if source_col in df_copy.columns:
                valid_source = df_copy[combined_mask]
                df_copy.loc[valid_source.index, target_col] = valid_source[source_col] + timedelta(days=offset)
            else:
                # Use current date as default
                df_copy.loc[combined_mask, target_col] = datetime.now() + timedelta(days=offset)
        else:
            # Mixed periods, process individually
            for idx in df_copy[combined_mask].index:
                if period_col and period_col in df_copy.columns:
                    period = df_copy.loc[idx, period_col]
                    offset = period_offsets.get(period, offset_days)
                else:
                    offset = period_offsets.get(df_period, offset_days)
                
                if source_col in df_copy.columns:
                    df_copy.loc[idx, target_col] = df_copy.loc[idx, source_col] + timedelta(days=offset)
                else:
                    # Use current date as default
                    df_copy.loc[idx, target_col] = datetime.now() + timedelta(days=offset)
        
        return df_copy
    
    def conditional_date_adjustment(self, df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Apply conditional date adjustments based on multiple conditions."""
        df_copy = df.copy()
        
        date_col = config.get('date_col')
        conditions = config.get('conditions', [])  # List of condition dicts
        filter_config = config.get('filter', [])
        
        mask = self._apply_filter(df_copy, filter_config)
        
        for idx in df_copy[mask].index:
            if pd.notna(df_copy.loc[idx, date_col]):
                current_date = df_copy.loc[idx, date_col]
                
                for condition in conditions:
                    if self._check_condition(df_copy.loc[idx], condition):
                        offset = condition.get('offset_days', 0)
                        df_copy.loc[idx, date_col] = current_date + timedelta(days=offset)
                        break  # Apply first matching condition
        
        return df_copy
    
    # Helper methods for date extraction
    
    def _extract_date_underscore_pattern(self, filename: str) -> Optional[datetime]:
        """Extract date from filename_M-D-YYYY.ext pattern."""
        try:
            underscore_pos = filename.rfind('_')
            if underscore_pos == -1:
                return None
            
            date_part = filename[underscore_pos + 1:]
            if '.' in date_part:
                date_part = date_part[:date_part.rfind('.')]
            
            parts = date_part.split('-')
            if len(parts) >= 3:
                month = int(parts[0])
                day = int(parts[1])
                year = int(parts[2])
                return datetime(year, month, day)
        except (ValueError, IndexError):
            pass
        return None
    
    def _extract_mmddyyyy_pattern(self, filename: str) -> Optional[datetime]:
        """Extract date from filename_MMDDYYYY.ext pattern."""
        try:
            # Find the last underscore
            underscore_pos = filename.rfind('_')
            if underscore_pos == -1:
                return None
            
            # Get the part after the underscore (e.g., "06142025.txt")
            date_part = filename[underscore_pos + 1:]
            
            # Remove the file extension
            if '.' in date_part:
                date_part = date_part[:date_part.rfind('.')]
            
            # Ensure the remaining part is an 8-digit number
            if len(date_part) == 8 and date_part.isdigit():
                month = int(date_part[0:2])
                day = int(date_part[2:4])
                year = int(date_part[4:8])
                return datetime(year, month, day)
                
        except (ValueError, IndexError):
            # Ignore errors if parsing fails
            pass
            
        return None
    
    def _extract_daily_date_pattern(self, filename: str) -> Optional[datetime]:
        """Extract date from first digit position pattern."""
        try:
            first_digit_match = re.search(r'\d', filename)
            if not first_digit_match:
                return None
            
            first_digit_pos = first_digit_match.start()
            dot_pos = filename.find('.', first_digit_pos)
            if dot_pos == -1:
                dot_pos = len(filename)
            
            date_part = filename[first_digit_pos:dot_pos]
            parts = date_part.split('-')
            if len(parts) >= 3:
                month = int(parts[0])
                day = int(parts[1])
                year = int(parts[2])
                return datetime(year, month, day)
        except (ValueError, IndexError):
            pass
        return None
    
    def _extract_mdyy_pattern(self, filename: str) -> Optional[datetime]:
        """Extract date with MDYY format."""
        try:
            date_match = re.search(r'(\d{1,2})[-_](\d{1,2})[-_](\d{2})', filename)
            if date_match:
                month = int(date_match.group(1))
                day = int(date_match.group(2))
                year = int(date_match.group(3)) + 2000
                return datetime(year, month, day)
        except (ValueError, IndexError):
            pass
        return None
    
    def _extract_complex_date_pattern(self, filename: str) -> Optional[datetime]:
        """Extract date using complex parsing logic."""
        try:
            first_digit_pos = re.search(r'\d', filename)
            if not first_digit_pos:
                return None
            
            date_part_to_end = filename[first_digit_pos.start():]
            dot_pos = date_part_to_end.find('.')
            
            if dot_pos == -1:
                date_part = date_part_to_end
            else:
                date_part = date_part_to_end[:dot_pos]
            
            day_match = re.match(r'(\d+)', date_part)
            if not day_match:
                return None
            
            day = day_match.group(1)
            remaining_part = date_part[len(day):]
            
            month_match = re.match(r'([A-Za-z]+)(\d+)', remaining_part)
            if not month_match:
                return None
            
            month_name = month_match.group(1)
            year = month_match.group(2)
            
            month_num = list(calendar.month_name).index(month_name.capitalize())
            return datetime(int(year), month_num, int(day))
        except (ValueError, AttributeError, IndexError):
            pass
        return None
    
    def _extract_numeric_date_pattern(self, filename: str) -> Optional[datetime]:
        """Extract date from numeric parts of filename."""
        try:
            numeric_part = re.sub(r'[^0-9]', '', filename)
            if len(numeric_part) >= 8:
                # Assume YYYYMMDD format
                year = int(numeric_part[:4])
                month = int(numeric_part[4:6])
                day = int(numeric_part[6:8])
                return datetime(year, month, day)
        except (ValueError, IndexError):
            pass
        return None
    
    def _extract_position_based_date(self, filename: str, start_pos: int, end_pos: int) -> Optional[datetime]:
        """Extract date from specific positions in filename."""
        try:
            if len(filename) < end_pos:
                return None
            
            date_part = filename[start_pos:end_pos]
            # Try to parse as MMDDYY
            if len(date_part) >= 6:
                month = int(date_part[:2])
                day = int(date_part[2:4])
                year = int(date_part[4:6]) + 2000
                return datetime(year, month, day)
        except (ValueError, IndexError):
            pass
        return None
    
    def _extract_38888_pattern(self, filename: str) -> Optional[datetime]:
        """Extract date from filename containing '38888' pattern."""
        try:
            pos = filename.find('38888')
            if pos == -1:
                return None
            
            date_part = filename[pos + 5:].replace('.xlsx', '').replace('.xls', '')
            
            if len(date_part) >= 8:
                year = int(date_part[:4])
                month = int(date_part[4:6])
                day = int(date_part[6:8])
                return datetime(year, month, day) - timedelta(days=1)  # Subtract 1 day as in original
        except (ValueError, IndexError):
            pass
        return None
    
    def _check_condition(self, row: pd.Series, condition: Dict) -> bool:
        """Check if a condition is met for a row."""
        condition_type = condition.get('type')
        
        if condition_type == 'weekday':
            date_col = condition.get('date_col')
            target_weekday = condition.get('weekday')
            if pd.notna(row[date_col]):
                return row[date_col].weekday() == target_weekday
        elif condition_type == 'column_value':
            col = condition.get('col')
            op = condition.get('op')
            val = condition.get('val')
            
            if op == 'eq':
                return row[col] == val
            elif op == 'in':
                return row[col] in val
        elif condition_type == 'always':
            return True
        
        return False
    
    def process(self, df: pd.DataFrame, operations: List[Dict]) -> pd.DataFrame:
        """
        Main processing function that applies operations based on JSON configuration.
        
        Args:
            df (pd.DataFrame): Input DataFrame
            operations (List[Dict]): List of operation configurations
            
        Returns:
            pd.DataFrame: Processed DataFrame with updated dates
        """
        try:
            # Ensure date columns exist
            self.lookup_tables = self.db_manager.get_lookup_tables(source_configurations)
            result_df = self._ensure_date_columns(df)
            
            self.logger.info(f"Processing {len(operations)} operations on DataFrame with {len(result_df)} rows")
            
            # Get DataFrame-level information for optimization
            df_datafeed_id = self._get_dataframe_datafeed_id(result_df)
            df_period = self._get_dataframe_period(result_df)
            
            self.logger.info(f"DataFrame DATAFEEDID: {df_datafeed_id}, Period: {df_period}")
            
            for i, operation in enumerate(operations):
                
                config = operation.get('config', {})
                operation_type = config.get('type')
                config = config.get('config', {})
                self.logger.info(f"Applying operation {i+1}/{len(operations)}: {operation_type}")
                
                if operation_type == 'calculate_missing':
                    result_df = self.calculate_missing_dates(result_df, config)
                elif operation_type == 'adjust_to_weekday':
                    result_df = self.adjust_to_weekday(result_df, config)
                elif operation_type == 'extract_date_from_filename':
                    result_df = self.extract_date_from_filename(result_df, config)
                elif operation_type == 'set_date_range':
                    result_df = self.set_date_range(result_df, config)
                elif operation_type == 'delete_rows':
                    result_df = self.delete_rows(result_df, config)
                elif operation_type == 'weekend_adjustment':
                    result_df = self.weekend_adjustment(result_df, config)
                elif operation_type == 'set_null_dates':
                    result_df = self.set_null_dates(result_df, config)
                elif operation_type == 'conditional_date_adjustment':
                    result_df = self.conditional_date_adjustment(result_df, config)
                else:
                    self.logger.warning(f"Unknown operation type: {operation_type}")
            
            self.logger.info(f"Processing completed successfully. Final DataFrame has {len(result_df)} rows")
            return result_df
            
        except Exception as e:
            self.logger.error(f"Error in processing: {str(e)}")
            raise

import pandas as pd
from datetime import datetime
import time
from dateutil import parser as dateutil_parser
from typing import Any, Callable, List, Optional, TypeVar,Dict

class DataCleaningFunctions: 

    def replace_value(self, df, input_cols, expression, output_col):
        """Replaces all occurrences of old_item in the column_name. Replaces across all columns if column_names is empty. 

        Args:
            df (_type_): Input DataFrame
            input_cols (list): List of column names to apply the replacement. If empty, applies to the entire DataFrame.
            expression (_type_): The replacement rule formatted as 'old_item|new_item'.
            output_col (str): Not used in this function, included for interface consistency.

        Returns:
            pd.DataFrame: The updated DataFrame with the static text column.
        """
        old_item, new_item = expression.split('|')
        df = df.copy()
        for column_name in input_cols : 
            if column_name:
                df[column_name] = df[column_name].replace(old_item, new_item)
            else:
                df = df.replace(old_item, new_item)
        logger.info(f"{df.head(5)=}")
        return df
    
    
    def apply_static_text(self, df, input_cols, expression, output_col):
        """Inserts a static text into a new column across all rows.

        Args:
            df (pd.DataFrame): The input DataFrame.
            input_col (list): The name of the new column.
            expression (str): The static text to be inserted.
            output_col (str): Same as input_col.

        Returns:
            pd.DataFrame: The updated DataFrame with the static text column.
        """
        df[output_col] = expression
        return df

    def apply_substring(self, df, input_cols, expression, output_col):
        """Extracts substrings from multiple input columns based on start and end indices.

        Args:
            df (pd.DataFrame): The input DataFrame.
            input_cols (list): List of column names to extract substrings from.
            expression (str): The 'start|end' indices for substring extraction.
                            If end is empty or not provided, extracts to the end of string.
            output_col (str): Name for the output column.

        Returns:
            pd.DataFrame: The updated DataFrame with extracted substrings.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("Input columns must be a non-empty list.")

        try:
            parts = expression.split('|')
            start = int(parts[0])
            
            # Check if start is negative
            if start < 0:
                raise ValueError(f"Start index cannot be negative: {start}")
            
            # If end is provided and not empty, calculate the end position
            if len(parts) > 1 and parts[1].strip():
                length = int(parts[1])
                if length < 0:
                    raise ValueError(f"Length cannot be negative: {length}")
                end = start + length
            else:
                # If end is not provided or empty, use None to get rest of string
                end = None
                
        except ValueError:
            raise
        except Exception as e:
            raise ValueError(f"Invalid Substring expression format: '{expression}' (expected 'start|end')") from e

        for col in input_cols:
            df[output_col] = df[col].astype(str).str.slice(start, end)

        return df

    def apply_substring_ignore_out_of_range(self, df, input_cols, expression, output_col):
        """
        Safely extracts substrings from multiple input columns, ignoring index out-of-range errors.

        Args:
            df (pd.DataFrame): The input DataFrame.
            input_cols (list): List of column names from which to extract substrings.
            expression (str): The 'start|end' indices for substring extraction.
                            If end is empty or not provided, extracts to the end of string.
            output_col (str): Name for the output column.

        Returns:
            pd.DataFrame: The updated DataFrame with safely extracted substrings.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("Input columns must be a non-empty list.")

        try:
            parts = expression.split('|')
            start = int(parts[0])
            
            # Check if start is negative
            if start < 0:
                raise ValueError(f"Start index cannot be negative: {start}")
            
            # If end is provided and not empty, calculate the end position
            if len(parts) > 1 and parts[1].strip():
                length = int(parts[1])
                if length < 0:
                    raise ValueError(f"Length cannot be negative: {length}")
                end = start + length
            else:
                # If end is not provided or empty, use None to get rest of string
                end = None
                
        except ValueError:
            raise
        except Exception as e:
            raise ValueError(f"Invalid Substring expression format: '{expression}' (expected 'start|end')") from e

        def safe_slice(val):
            val = str(val)
            if start < len(val):
                return val[start:end]
            else:
                return val

        for col in input_cols:
            df[output_col] = df[col].apply(safe_slice)

        return df


    def apply_date_parse(self, df, input_cols, expression, output_col):
        """
        Parses and formats date strings from multiple columns using a shared input/output format.

        Args:
            df (pd.DataFrame): The input DataFrame.
            input_cols (list): List of column names containing date strings.
            expression (str): The 'input_format|output_format' to convert dates.
            output_col_prefix (str): Prefix for output column names.

        Returns:
            pd.DataFrame: The DataFrame with formatted date strings.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("input_cols must be a non-empty list.")

        def _safe_parse(val, in_fmt, out_fmt):
            try:
                if val is None or pd.isna(val) or str(val).strip() == "":
                    return val
                return datetime.strptime(str(val), in_fmt).strftime(out_fmt)
            except (ValueError, TypeError) as e:
                # If parsing fails, raise a new ValueError with a helpful message
                raise ValueError(f"Date value '{val}' does not match input format '{in_fmt}'.")

        known_expressions = {
            "-m/%-d/%Y|%m/%d/%Y": ("%m/%d/%Y", "%m/%d/%Y"),  # OS-dependent, simplified for portability
            "%d/%m/%y|%m/%d/%Y": ("%d/%m/%y", "%m/%d/%Y"),
            "%Y%m%d|%m/%d/%Y": ("%Y%m%d", "%m/%d/%Y"),
        }

        if expression in known_expressions:
            in_fmt, out_fmt = known_expressions[expression]
        else:
            try:
                in_fmt, out_fmt = expression.split('|')
            except Exception:
                raise ValueError(f"Invalid DateParse expression format: '{expression}' (expected 'InFormat|OutFormat')")

        for col in input_cols:
            df[output_col] = df[col].apply(lambda val: _safe_parse(val, in_fmt, out_fmt))

        return df


    def apply_datetime_parse(self, df, input_cols, expression, output_col):
        """
        Parses and formats datetime strings using specified input and output formats.

        Args:
            df (pd.DataFrame): The input DataFrame.
            input_col (list): Contains a single column name containing datetime strings.
            expression (str): The 'input_format|output_format' to convert datetime.
            output_col (str): The name of the output column.

        Returns:
            pd.DataFrame: The DataFrame with formatted datetime strings.
        """
        if isinstance(input_cols, list):
            input_col = input_cols[0]
        else : 
            raise ValueError(f"Expected input_col to be a list, but got {type(input_col)}")
        try:
            parts = expression.split('|')
            in_format = parts[0]
            out_format = parts[1]
            strip_index = int(parts[2]) if len(parts) > 2 else None
        except Exception:
            raise ValueError(f"Invalid DateTimeParse expression format: '{expression}' (expected 'InFormat|OutFormat[|StripValueStart]')")
        def convert_datetime(val):
            try:
                if val is None or pd.isna(val) or str(val).strip() == "":
                    return val
                val_str = str(val)
                # Optional strip logic
                if strip_index is not None and 0 <= strip_index < len(val_str):
                    before = val_str[:strip_index]
                    after = val_str[strip_index:]
                    after = after.split(" ", 1)  # remove from strip_index to next whitespace
                    val_str = before + (after[1] if len(after) > 1 else "")
                return datetime.strptime(val_str.strip(), in_format).strftime(out_format)
            except (ValueError, TypeError) as e:
                # 2. MODIFY THIS BLOCK TO RAISE AN ERROR
                raise ValueError(f"Datetime value '{val}' does not match input format '{in_format}'")
        df[output_col] = df[input_col].apply(convert_datetime)
        return df

    def apply_replace(self, df, input_cols, expression, output_col):
        """
        Replaces specific characters/substrings in multiple columns based on a 'from|to' expression.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): List of column names to modify.
            expression (str): Replacement rule formatted as 'from|to'.
            output_col_prefix (str): Prefix for the new output columns.

        Returns:
            pd.DataFrame: DataFrame with new replacement columns.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("input_cols must be a non-empty list.")

        try:
            from_char, to_char = expression.split('|')
        except Exception:
            raise ValueError(f"Invalid Replace expression: '{expression}' (expected 'from|to')")

        for col in input_cols:
            df[output_col] = df[col].astype(str).str.replace(from_char, to_char, regex=False)
        return df

    def apply_replace_multi(self, df, input_cols, expression, output_col):
        """Applies multiple sequential replacements on multiple columns using 'from|to^from|to...' format.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): List of column names to modify.
            expression (str): Replacement rules separated by '^'.
            output_col (str): The name of the new column for the results.

        Returns:
            pd.DataFrame: DataFrame with the transformed column.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("Input columns must be a non-empty list.")

        try:
            replacements = expression.split('^')
            replace_pairs = [pair.split('|') for pair in replacements]
            print("replace_pairs:", replace_pairs)
        except Exception:
            raise ValueError(f"Invalid ReplaceMulti expression: '{expression}' (expected 'from|to...')")

        def multi_replace(val):
            text = str(val)
            
            for from_val, to_val in replace_pairs:
                if from_val == '':
                    if text in ('', 'None', 'nan', '<NA>'):
                        text = to_val
                        break 
                else:
                    text = text.replace(from_val, to_val)
            return text

        source_col = input_cols[0]
        df[output_col] = df[source_col].apply(multi_replace)

        return df

    def apply_trim(self, df, input_cols, expression, output_col):
        """
        Removes leading/trailing whitespace from multiple string columns.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): List of column names to trim.
            expression (str): Unused (kept for interface compatibility).
            output_col_prefix (str): Prefix for output columns.

        Returns:
            pd.DataFrame: DataFrame with trimmed columns.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("input_cols must be a non-empty list.")

        for col in input_cols:
            df[output_col] = df[col].astype(str).str.strip()

        return df

    def apply_round(self, df, input_cols, expression, output_col):
        """
        Rounds numeric values in multiple columns to the specified number of decimal places.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): List of column names to round.
            expression (str): Number of decimal places (e.g., '2').
            output_col_prefix (str): Prefix for new rounded columns.

        Returns:
            pd.DataFrame: DataFrame with rounded columns.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("input_cols must be a non-empty list.")

        try:
            digits = int(expression)
        except Exception:
            raise ValueError(f"Invalid round digits: '{expression}'")

        for col in input_cols:
            df[output_col] = pd.to_numeric(df[col], errors="coerce").round(digits)

        return df
    
    def apply_sum(self,df, input_cols, expression, output_col):
        """
        Sums values in input columns. If expression is provided, adds a constant value
        to each column before summing and applies optional rounding.
        Parameters:
        - df: pandas DataFrame
        - input_cols: list of column names (str) to be used
        - expression: string in format "number_to_add|round_digits"
        - output_col: name of the output column to create
        """
        
        if len(input_cols) == 0:
            raise ValueError("No input columns provided.")
        if not expression.strip() and len(input_cols) < 2:
            raise ValueError("At least two input columns are required when expression is empty.")
        
            # Helper to coerce values to numeric, treating blanks/nulls as 0
        def to_safe_numeric(series):
            return pd.to_numeric(
                series.astype(str).str.strip().replace(
                    {"": "0", "null": "0", "none": "0", "nan": "0", None: "0"}, regex=False
                ),
                errors='coerce'
            ).fillna(0)
        
        numeric_cols = {col: to_safe_numeric(df[col]) for col in input_cols}
        # Convert columns to numeric, fill NaNs with 0
        #numeric_cols = {
        #   col: pd.to_numeric(df[col].astype(str).str.strip(), errors='coerce').fillna(0)
        #   for col in input_cols
        #}
        if not expression.strip():
            # No expression: just sum the columns directly
            result = sum(numeric_cols[col] for col in input_cols)
        else:
            parts = expression.split('|')
            try:
                number_to_add = float(parts[0]) if parts[0] else 0
            except:
                raise ValueError(f"Invalid number to add: '{parts[0]}'")
            try:
                round_digits = int(parts[1]) if len(parts) > 1 and parts[1] else None
            except:
                raise ValueError(f"Invalid rounding value: '{parts[1]}'")
            # Add number_to_add to each column before summing
            result = sum(numeric_cols[col] + number_to_add for col in input_cols)
            if round_digits is not None:
                result = result.round(round_digits)
        df[output_col] = result.astype(float)
        return df
    
    def apply_multiply(self,df, input_cols, expression, output_col):
        """
        Multiplies input column values. If expression is provided, multiplies the single column
        by a constant factor and optionally rounds.
        Rules:
        - If any value in the multiply chain is null/blank/'null'/etc., result is NULL (NaN).
        - In expression mode, if input is invalid, result is NULL (NaN).
        """
        def to_safe_numeric(val):
            if pd.isna(val) or isinstance(val, bool):
                return None
            if isinstance(val, str) and val.strip().lower() in ("", "null", "none", "nan"):
                return None
            try:
                return float(val)
            except (ValueError, TypeError):
                return None
        if not expression.strip():
            if len(input_cols) <= 1:
                raise ValueError("At least 2 columns are required when expression is empty.")
            # Apply numeric conversion
            numeric_df = df[input_cols].applymap(to_safe_numeric)
            # If any value in the row is None, result is NaN
            result = numeric_df.apply(lambda row: None if row.isnull().any() else row.prod(), axis=1)
        else:
            if len(input_cols) != 1:
                raise ValueError("Exactly one input column is required when expression is provided.")
            input_col = input_cols[0]
            parts = expression.split('|')
            try:
                factor = float(parts[0]) if parts[0] else 1
            except ValueError:
                raise ValueError(f"Invalid number to multiply with: '{parts[0]}'")
            try:
                round_digits = int(parts[1]) if len(parts) > 1 and parts[1] else None
            except ValueError:
                raise ValueError(f"Invalid round value: '{parts[1]}'")
            result = df[input_col].apply(to_safe_numeric)
            result = result.apply(lambda x: x * factor if x is not None else None)
            if round_digits is not None:
                result = result.round(round_digits)
        df[output_col] = result
        return df

    def apply_subtract(self,df, input_cols, expression, output_col):
        """
        Subtracts values in input columns. If expression is provided, uses a starting value
        and optional rounding.
        Parameters:
        - df: pandas DataFrame
        - input_cols: list of input column names
        - expression: "" or "start_val|round_to"
        - output_col: name of output column
        """
        if len(input_cols) == 0:
            raise ValueError("No input columns Provided .")
            
        if not expression.strip() and len(input_cols) < 2:
            raise ValueError("At least two input columns are required when expression is empty.")
        
        # Helper to coerce string values to numeric and treat blank/null as 0
        def to_safe_numeric(series):
            return pd.to_numeric(
                series.astype(str).str.strip().replace(
                    {"": "0", "null": "0", "none": "0", "nan": "0", None: "0"}, regex=False
                ),
                errors='coerce'
            ).fillna(0)
            
        values = pd.DataFrame({col: to_safe_numeric(df[col]) for col in input_cols})
        #Old Code
        # Coerce all input columns to numeric, fill NaN with 0
        #values = pd.DataFrame({
        #   col: pd.to_numeric(df[col].astype(str).str.strip(), errors='coerce').fillna(0)
        #   for col in input_cols
        #})  
        if not expression.strip():
            # No expression: subtract columns left-to-right
            result = values[input_cols[0]]
            for col in input_cols[1:]:
                result -= values[col]
        else:
            # Expression provided
            parts = expression.split('|')
            try:
                start_val = float(parts[0]) if parts[0] else None
            except:
                raise ValueError(f"Invalid number to subtract from: '{parts[0]}'")
            try:
                round_to = int(parts[1]) if len(parts) > 1 and parts[1] else None
            except:
                raise ValueError(f"Invalid round value: '{parts[1]}'")
            if start_val is not None:
                result = start_val
                for col in input_cols:
                    result -= values[col]
            else:
                result = values[input_cols[0]]
                for col in input_cols[1:]:
                    result -= values[col]
            if round_to is not None:
                result = result.round(round_to)
        df[output_col] = result.astype(float)
        return df

    
    def apply_report_level_datetime(self, df, input_cols, expression, output_col, timezone="Asia/Calcutta"):
        """Adds current datetime (report execution timestamp) as a formatted string column.
        
        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): Unused (interface consistency placeholder).
            expression (str): Optional datetime format string (e.g., '%Y-%m-%d').
            output_col (str): Column to store timestamp.
            timezone (str, optional): User timezone (e.g., 'US/Eastern', 'UTC'). 
                                    Defaults to system timezone if None.
        
        Returns:
            pd.DataFrame: DataFrame with new datetime column.
        """
        
        
        now = datetime.now()
        
        # Apply timezone if provided
        if timezone:
            try:
                # Convert to user timezone
                logger.info(f"{timezone=}")
                timezone_obj = pytz.timezone(timezone)
                # Handle naive datetime by first making it UTC aware
                if now.tzinfo is None:
                    now = pytz.UTC.localize(now)
                now = now.astimezone(timezone_obj)
            except pytz.exceptions.UnknownTimeZoneError:
                raise ValueError(f"Invalid timezone: '{timezone}'")
        
        # Format the datetime
        if expression:
            try:
                formatted_now = now.strftime(expression)
            except Exception:
                raise ValueError(f"Invalid datetime format: '{expression}'")
        else:
            formatted_now = now.isoformat()
        
        df[output_col] = formatted_now
        
        return df
    
    def apply_output_first_non_blank_column(self, df, input_cols, expression, output_col):  
        """Returns first non-blank value from specified columns (left-to-right priority).  

        Args:  
            df (pd.DataFrame): Input DataFrame.  
            input_cols (list): Columns to check for non-blank values.  
            expression (str): Unused (interface consistency placeholder).  
            output_col (str): Column to store first valid value.  

        Returns:  
            pd.DataFrame: DataFrame with populated first-match column.  
        """ 
        def first_non_blank(row):  
            for col in input_cols:  
                val = row.get(col)  
                if pd.notnull(val) and str(val).strip() != "":  
                    return val  
            return ""  

        df[output_col] = df.apply(first_non_blank, axis=1)  
        return df  

    def apply_string_expression(self, df, input_cols, expression, output_col):  
        """Formats a string using Python's format syntax with values from multiple columns.  

        Args:  
            df (pd.DataFrame): Input DataFrame.  
            input_cols (list): Columns to use as format arguments.  
            expression (str): Python format string (e.g., 'ID: {} - {}').  
            output_col (str): Column to store formatted strings.  

        Returns:  
            pd.DataFrame: DataFrame with formatted string column.  
        """
        def formatter(row):  
            try:  
                args = [row.get(col, "") for col in input_cols]  
                return expression.format(*args)  
            except Exception as e:  
                raise ValueError(f"Format error in '{expression}' with {input_cols}: {e}")  

        df[output_col] = df.apply(formatter, axis=1)  
        return df  

    def apply_copy_to_detail_rows(self, df, input_cols, expression, output_col):
        """Propagates last non-null value forward in multiple columns (fill-forward imputation).

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): List of columns with intermittent values.
            expression (str): Unused (interface consistency placeholder).
            output_col (str): Column prefix to store propagated values (one for each column).

        Returns:
            pd.DataFrame: DataFrame with filled output columns.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("Input columns must be a non-empty list.")

        for col in input_cols:
            df[output_col] = df[col].replace("", np.nan).ffill()

        return df

    def apply_sign_based_flag(self, df, input_cols, expression, output_col):
        """Maps numeric values to flags based on sign (negative/zero/positive/blank) for multiple columns.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): List of columns to evaluate.
            expression (str): Flag values as 'neg|zero|pos|blank' (e.g., 'NEG|ZERO|POS|NA').
            output_col_prefix (str): Prefix for output columns to store categorical flags.

        Returns:
            pd.DataFrame: DataFrame with sign-based flag columns.
        """
        if not isinstance(input_cols, list) or not input_cols:
            raise ValueError("Input columns must be a non-empty list.")

        try:
            neg_flag, zero_flag, pos_flag, blank_flag = expression.split('|')
        except Exception:
            raise ValueError(f"Invalid SignBasedFlag format: '{expression}' (need 4 '|'-separated values)")

        def evaluator(val):
            if pd.isna(val) or val == '':
                return blank_flag
            try:
                num = float(val)
                return neg_flag if num < 0 else zero_flag if num == 0 else pos_flag
            except ValueError:
                return blank_flag

        for col in input_cols:
            df[output_col] = df[col].apply(evaluator)

        return df

    def apply_value_mapping_multiplier(self, df, input_cols, expression, output_col):  
        """Converts signed strings to numeric values using predefined sign-to-multiplier mappings.  

        Args:  
            df (pd.DataFrame): Input DataFrame.  
            input_cols (list): Contains quantity and sign column names at 0th and 1st index.  
            expression (str): Mapping name ('SignMultiplier' or 'QtySign').  
            output_col (str): Column to store converted numeric values.  

        Returns:  
            pd.DataFrame: DataFrame with numeric conversion results.  
        """  
        sign_mappings = {
            "SignMultiplier": {'+': 1, '-': -1},
            "QtySign": {'+': 1, '-': -1}
        }
        if expression not in sign_mappings:
            raise ValueError(f"Unsupported TransformExpression: '{expression}' for ValueMappingMultiplier")
        if len(input_cols) != 2:
            raise ValueError("Expected exactly two input columns: [quantity_column, sign_column]")
        qty_col, sign_col = input_cols
        mapping = sign_mappings[expression]
        def evaluator(row):
            qty = row[qty_col]
            sign = row[sign_col]
            if pd.isna(qty) or pd.isna(sign):
                return 0
            sign_str = str(sign).strip()
            multiplier = mapping.get(sign_str, 1)  # Default to 1 if unknown sign
            try:
                return multiplier * float(qty)
            except ValueError:
                return 0
        df[output_col] = df.apply(evaluator, axis=1)
        return df
    
    def apply_divide_by_constant(self, df, input_cols, expression, output_col):
        """Divides numeric column(s) by a constant or sequentially divides multiple columns.
        - If `expression` is empty, divides the first column by subsequent columns sequentially; all columns must be numeric.
        - If `expression` is provided, it must be 'divisor|round_digits' format.
            - Only one input column is allowed.
            - Division by zero results in None/NaN.
            - Optional rounding is applied if specified.
        - Null, blank, or invalid numeric values are treated as None.
        - Raises TypeError for non-numeric string values.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): List of column names to divide.
            expression (str): Division constant and optional rounding ('divisor|round_digits').
            output_col (str): Column to store division results.

        Returns:
            pd.DataFrame: DataFrame with divided numeric values.
            
        Raises:
            TypeError: If column contains non-numeric string values.
        """
        def to_safe_numeric(val, col_name):
            """Convert value to numeric, raise TypeError for invalid non-numeric strings."""
            if pd.isna(val):
                return None
            if isinstance(val, bool):
                return None
            
            # Convert to string to check for empty/null strings
            val_str = str(val).strip()
            
            if val_str.lower() in ("", "null", "none", "nan"):
                return None
            
            try:
                num_val = float(val_str)
                # Return None for zero values as well
                if num_val == 0:
                    return None
                return num_val
            except (ValueError, TypeError):
                # This means it's a non-numeric string
                raise TypeError(
                    f"Cannot convert '{val}' to numeric value. "
                    f"Column must contain only numeric values or valid null representations."
                )

        if not expression.strip():
            if len(input_cols) <= 1:
                raise ValueError("At least 2 columns are required when expression is empty.")
            
            # Apply to_safe_numeric with column name for better error messages
            result = df[input_cols[0]].apply(lambda x: to_safe_numeric(x, input_cols[0]))
            for col in input_cols[1:]:
                col_values = df[col].apply(lambda x: to_safe_numeric(x, col))
                # Handle division by None/NaN - result will be None/NaN
                result = result / col_values

        else:
            if len(input_cols) != 1:
                raise ValueError("Exactly one input column is required when expression is provided.")
            
            input_col = input_cols[0]
            parts = expression.split('|')
            
            try:
                divisor = float(parts[0]) if parts[0] else 1
            except:
                raise ValueError(f"Invalid number to divide by: '{parts[0]}'")
            
            try:
                round_digits = int(parts[1]) if len(parts) > 1 and parts[1] else None
            except:
                raise ValueError(f"Invalid round value: '{parts[1]}'")
            
            # If divisor is 0, result will be None/NaN for all values
            if divisor == 0:
                result = pd.Series([None] * len(df), index=df.index)
            else:
                result = df[input_col].apply(lambda x: to_safe_numeric(x, input_col)) / divisor
                if round_digits is not None:
                    result = result.round(round_digits)

        # Keep NaN/None values as NaN in the output
        df[output_col] = result
        return df
    def apply_two_parameter_divide(self, df, input_cols, expression, output_col):
        """Divides values of one column by another (two-column division).                       
        - Requires exactly two input columns: numerator and denominator.
        - Null, blank, zero, or invalid numeric values are treated as None/NaN.
        - Optional rounding can be applied via `expression` (integer number of decimals).

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): Two columns [numerator, denominator] for division.
            expression (str): Optional rounding digits (e.g., '2').
            output_col (str): Column to store division results.

        Returns:
            pd.DataFrame: DataFrame with divided numeric values, preserving NaN for invalid/zero inputs.
        """
        def to_safe_numeric(val):
            if pd.isna(val):
                return None
            if isinstance(val, bool):
                return None
            if isinstance(val, str):
                if val.strip().lower() in ("", "null", "none", "nan"):
                    return None
                try:
                    num_val = float(val)
                    # Return None for zero values as well
                    if num_val == 0:
                        return None
                    return num_val
                except (ValueError, TypeError):
                    return None
            try:
                num_val = float(val)
                # Return None for zero values as well
                if num_val == 0:
                    return None
                return num_val
            except (ValueError, TypeError):
                return None

        if len(input_cols) != 2:
            raise ValueError("Exactly 2 columns are required for column division.")
        
        numerator_col = input_cols[0]
        denominator_col = input_cols[1]
        
        # Convert both columns to safe numeric values
        numerator = df[numerator_col].apply(to_safe_numeric)
        denominator = df[denominator_col].apply(to_safe_numeric)
        
        # Perform division - pandas handles None/NaN division automatically
        result = numerator / denominator
        
        # Handle rounding from expression
        if expression.strip():
            try:
                round_digits = int(expression.strip())
                result = result.round(round_digits)
            except (ValueError, TypeError):
                raise ValueError(f"Invalid round value: '{expression}'. Must be an integer.")
        
        # Keep NaN/None values as NaN in the output
        df[output_col] = result
        return df
    
    def apply_include_positives(self, df, input_cols, expression, output_col):
        """Keeps only positive values from a single numeric column; non-positive values are set to 0.
        - Exactly one input column is required.
        - Null, blank, or invalid numeric values are treated as 0.
        - Converts output to float.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): Single column to filter positive values.
            expression (str): Unused (interface consistency).
            output_col (str): Column to store positive-only results.

        Returns:
            pd.DataFrame: DataFrame with non-positive values replaced by 0.
        """
        def to_safe_numeric(val):
            if pd.isna(val):
                return 0
            if isinstance(val, bool):
                return 0
            if isinstance(val, str):
                if val.strip().lower() in ("", "null", "none", "nan"):
                    return 0
            try:
                return float(val)
            except (ValueError, TypeError):
                return 0

        if len(input_cols) != 1:
            raise ValueError("Exactly one input column is required for include_positives.")
        
        input_col = input_cols[0]
        
        # Convert to safe numeric values
        numeric_values = df[input_col].apply(to_safe_numeric)
        
        # Keep positive values, set non-positive to 0
        result = numeric_values.where(numeric_values > 0, 0)
        
        df[output_col] = result.astype(float)
        return df

    def apply_include_negatives(self, df, input_cols, expression, output_col):
        """Keeps only negative values from a single numeric column; non-negative values are set to 0.
        - Exactly one input column is required.
        - Null, blank, or invalid numeric values are treated as 0.
        - Converts output to float.

        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): Single column to filter negative values.
            expression (str): Unused (interface consistency).
            output_col (str): Column to store negative-only results.

        Returns:
            pd.DataFrame: DataFrame with non-negative values replaced by 0.
        """
        def to_safe_numeric(val):
            if pd.isna(val):
                return 0
            if isinstance(val, bool):
                return 0
            if isinstance(val, str):
                if val.strip().lower() in ("", "null", "none", "nan"):
                    return 0
            try:
                return float(val)
            except (ValueError, TypeError):
                return 0

        if len(input_cols) != 1:
            raise ValueError("Exactly one input column is required for include_negatives.")
        
        input_col = input_cols[0]
        
        # Convert to safe numeric values
        numeric_values = df[input_col].apply(to_safe_numeric)
        
        # Keep negative values, set non-negative to 0
        result = numeric_values.where(numeric_values < 0, 0)
        
        df[output_col] = result.astype(float)
        return df

    def apply_unique_workingcopyid(self, df, input_cols, expression, output_col):
        """Adds a formatted ID string column by parsing expression with pipe-separated values.
    
        Args:
            df (pd.DataFrame): Input DataFrame.
            input_cols (list): Unused (interface consistency placeholder).
            expression (str): Pipe-separated string in format "PrefixText|DataFeedID|WorkingCopyID".
            output_col (str): Column to store the formatted ID.
    
        Returns:
            pd.DataFrame: DataFrame with new formatted ID column.
            
        Raises:
            ValueError: If expression format is invalid or missing required components.
        """
        
        # Validate expression
        if not expression:
            raise ValueError("Expression cannot be empty")
        
        # Parse the pipe-separated expression
        parts = expression.split('|')
        
        if len(parts) != 3:
            raise ValueError(f"Expression must have exactly 3 parts separated by '|'. Got: '{expression}'")
        
        prefix_text = parts[0].strip()
        datafeed_id = parts[1].strip()
        working_copy_id = parts[2].strip()
        
        # Validate that all parts are non-empty
        if not prefix_text:
            raise ValueError("Prefix text (first part) cannot be empty")
        
        if not datafeed_id:
            raise ValueError("DataFeedID (second part) cannot be empty")
            
        if not working_copy_id:
            raise ValueError("WorkingCopyID (third part) cannot be empty")
        
        # Create the formatted output: PrefixText + DatafeedID + "_" + WorkingCopyID
        formatted_id = f"{prefix_text}{datafeed_id}_{working_copy_id}"
        
        # Add the formatted ID to the specified output column
        df[output_col] = formatted_id
        
        return df

    def DateTimeParseWithCulture(self, df, expression, input_cols, output_col):
        """Parses dates in a column using culture-specific rules and formats output.
        
        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Culture code and output format separated by '|'.
                            Format: "culture_code|output_format" (e.g., "en-GB|%d-%m-%Y")
            input_cols (list): Single column containing date strings.
            output_col (str): Column to store formatted datetime strings.

        Returns:
            pd.DataFrame: DataFrame with culture-aware parsed datetime column.
        """
        if not isinstance(input_cols, list) or len(input_cols) != 1:
            raise ValueError("Exactly one input column must be provided.")
        
        try:
            culture_info, out_format = expression.split("|")
            culture_info = culture_info.strip()
            out_format = out_format.strip()
        except ValueError:
            raise ValueError(f"Invalid expression format: '{expression}'. Expected 'culture_code|output_format'")
        
        input_col = input_cols[0]

        def _is_dayfirst_culture(culture_code):
            """Determine if a culture uses day-first date format (DD/MM/YYYY).
            
            Args:
                culture_code (str): Culture code (e.g., 'en-GB', 'en-US', 'de-DE')
            
            Returns:
                bool: True if culture uses day-first format, False for month-first
            """
            # Month-first cultures (MM/DD/YYYY) - primarily US and Canada
            month_first = ['en-us', 'en_us', 'us', 'en-ca', 'en_ca', 'ca']
            
            culture_lower = culture_code.lower()
            
            # Return False if explicitly month-first, otherwise True (most cultures are day-first)
            return not any(mf in culture_lower for mf in month_first)
        
        dayfirst = _is_dayfirst_culture(culture_info)

        def parse_date(val):
            if pd.isna(val) or val == '':
                return None
            try:
                dt = dateutil_parser.parse(str(val).strip(), dayfirst=dayfirst)
                return dt.strftime(out_format)
            except:
                return None
        
        df[output_col] = df[input_col].apply(parse_date)
        return df


    def ColumnLabelToDataValue(self,df, expression, input_cols, output_col):
        """Maps the first non-blank input column to a corresponding value from expression.
        - expression: Pipe-separated list of values, one per input column.
        - Returns value corresponding to the first non-blank column (left-to-right).

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Pipe-separated values for mapping.
            input_cols (list): Columns to check for non-blank values.
            output_col (str): Column to store the mapped output value.

        Returns:
            pd.DataFrame: DataFrame with mapped values based on first non-blank column.
        """
        values = expression.split("|")

        def select_value(row):
            for col, val in zip(input_cols, values):
                if str(row[col]).strip():
                    return val
            return None

        df[output_col] = df.apply(select_value, axis=1)
        return df

    def ConvertSaleToUnit(self,df, expression, input_cols, output_col):
        """Converts sales values to unit flags: 1 if positive, 0 otherwise.
        - Only the first input column is used.
        - Non-positive or invalid values become 0.
        - Output is numeric (0 or 1).

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Unused (interface consistency).
            input_cols (list): Single column containing sales values.
            output_col (str): Column to store unit flags.

        Returns:
            pd.DataFrame: DataFrame with binary unit flag column.
        """
        input_col = input_cols[0]
        # output_col = input_col
        df[output_col] = df[input_col].apply(lambda x: 1 if safe_to_float(x) and safe_to_float(x) > 0 else 0)
        return df

    def SyncNegatives(self,df, expression, input_cols, output_col):
        """Syncs the sign of a value column based on a corresponding sign column.
        - Requires exactly two input columns: [sign_column, value_column].
        - Sets value as positive or negative according to the sign column.
        - Nullish or invalid values return None.

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Unused (interface consistency).
            input_cols (list): Two columns: [sign, value].
            output_col (str): Column to store signed values.

        Returns:
            pd.DataFrame: DataFrame with sign-synced values.
        """
        sign_col, value_col = input_cols

        def is_nullish(val):
            return pd.isna(val) or str(val).strip().lower() in ('', 'nan', 'null', 'none')

        def sync_sign(row):
            sign_val = row[sign_col]
            value_val = row[value_col]

            if is_nullish(sign_val) or is_nullish(value_val):
                return None

            try:
                sign = float(sign_val)
                value = float(value_val)
                return abs(value) if sign >= 0 else -abs(value)
            except:
                return None

        df[output_col] = df.apply(sync_sign, axis=1)
        return df

    def SignBasedFlag(self, df, expression, input_cols, output_col):
        """Maps numeric values to categorical flags based on sign.
        - Single input column.
        - expression must be "neg|zero|pos|blank" for flag values.
        - NaN, null, or invalid values map to blank flag.
        - Raises TypeError for non-numeric string values.

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Pipe-separated flags for negative, zero, positive, blank.
            input_cols (list): Single column to evaluate.
            output_col (str): Column to store categorical flags.

        Returns:
            pd.DataFrame: DataFrame with sign-based flag column.
            
        Raises:
            TypeError: If column contains non-numeric string values.
        """
        neg_val, zero_val, pos_val, blank_val = expression.split("|")
        input_col = input_cols[0]

        def flag(val):
            # Handle explicit null/empty cases first
            if pd.isna(val):
                return blank_val
            
            # Convert to string to check for empty/null strings
            val_str = str(val).strip()
            
            if val_str.lower() in ('', 'null', 'nan', 'none'):
                return blank_val
            
            # Try to convert to float
            try:
                numeric_val = float(val_str)
                
                if numeric_val < 0:
                    return neg_val
                elif numeric_val == 0:
                    return zero_val
                else:
                    return pos_val
                    
            except ValueError:
                # This means it's a non-numeric string like "The Book"
                raise TypeError(
                    f"Cannot convert '{val}' to numeric value. "
                    f"Column must contain only numeric values or valid null representations."
                )

        df[output_col] = df[input_col].apply(flag)
        return df


    def ValueMappingMultiplier(self,df, expression, input_cols, output_col, value_mapper):
        """Multiplies a numeric column by a mapped multiplier based on a key column.
        - Requires exactly two input columns: [key_column, multiplier_column].
        - value_mapper must be a dict {key: factor}.
        - Returns None if key not in mapper or multiplier is invalid.

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Unused (interface consistency).
            input_cols (list): Two columns [key, multiplier].
            output_col (str): Column to store mapped results.
            value_mapper (dict): Key-to-multiplier mapping.

        Returns:
            pd.DataFrame: DataFrame with calculated values.
        """
        key_col, multiplier_col = input_cols

        def apply_mapping(row):
            key = str(row[key_col])
            multiplier = pd.to_numeric(row[multiplier_col], errors='coerce')
            if key in value_mapper and pd.notna(multiplier):
                return multiplier * value_mapper[key]
            return None

        df[output_col] = df.apply(apply_mapping, axis=1)
        return df
        
    def ConcatenateDateAndTime(self,df, expression, input_cols, output_col):
        """Combines separate date and time columns into a single formatted datetime string.
        - Requires exactly two input columns: [date_column, time_column].
        - expression specifies output format (strftime-compatible).
        - Returns None if date or time is invalid.

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Output datetime format (e.g., "%Y-%m-%d %H:%M:%S").
            input_cols (list): Two columns [date, time].
            output_col (str): Column to store combined datetime.

        Returns:
            pd.DataFrame: DataFrame with formatted datetime column.
        """
        date_col, time_col = input_cols
        
        date_fomat,out_format = expression.split("|")

        def merge_datetime(row):
            date_part = safe_to_datetime(val=row[date_col],date_format=date_fomat)
            time_part = safe_to_datetime(val=row[time_col])

            if not date_part or not time_part:
                return None
            try:
                combined = datetime.combine(date_part.date(), time_part.time())
                return combined.strftime(out_format)
            except Exception:
                return None

        df[output_col] = df.apply(merge_datetime, axis=1)
        return df
    def MathExpression(self, df, expression, input_cols, output_col):
        """Evaluates a math expression across multiple input columns.
        - expression must be a Python format string with operators (e.g., "({}+{})/{}").
        - Input values are injected in order of input_cols.
        - Multiplicative ops (*, /): if any value is null, result is null.
        - Additive ops (+, -): null values are treated as 0.
        - Raises TypeError for non-numeric string values.

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Python math expression with placeholders.
            input_cols (list): List of numeric columns.
            output_col (str): Column to store evaluated results.

        Returns:
            pd.DataFrame: DataFrame with evaluated math column.
            
        Raises:
            TypeError: If any column contains non-numeric string values.
        """
        def is_nullish(val):
            return pd.isna(val) or str(val).strip().lower() in ('', 'null', 'nan', 'none')

        def has_multiplicative_operator(expr):
            return bool(re.search(r'[^*]/|\*', expr))

        def evaluate_expression(row):
            raw_values = [row[col] for col in input_cols]

            # Check if null exists
            if has_multiplicative_operator(expression):
                # Multiplicative logic: null yields null
                if any(is_nullish(val) for val in raw_values):
                    return None
                
                # Convert to float, raising TypeError for non-numeric strings
                values = []
                for i, val in enumerate(raw_values):
                    try:
                        values.append(float(val))
                    except (ValueError, TypeError):
                        raise TypeError(
                            f"Invalid data type in column '{input_cols[i]}': "
                            f"Cannot convert '{val}' to numeric value. "
                            f"Column must contain only numeric values or valid null representations."
                        )
            else:
                # Additive logic: null becomes 0
                values = []
                for i, val in enumerate(raw_values):
                    if is_nullish(val):
                        values.append(0)
                    else:
                        try:
                            values.append(float(val))
                        except (ValueError, TypeError):
                            raise TypeError(
                                f"Cannot convert '{val}' to numeric value. "
                                f"Column must contain only numeric values or valid null representations."
                            )

            formatted_expr = expression.format(*values)
            return eval(formatted_expr)

        df[output_col] = df.apply(evaluate_expression, axis=1)
        return df
    def OutputFilenameDateTime(self, df, expression, input_cols, output_col):
        """
            Extracts a date/time from a filename using an LLM and formats it
            according to a specified format string.

            Args:
                df (pd.DataFrame): Input DataFrame.
                expression (str): A pipe-separated string containing the date type and
                                the desired output format.
                                e.g., "start_date|%Y-%m-%d %H:%M:%S"
                                        "end_date|%d/%b/%Y"
                input_cols (list): A list containing exactly one filename string.
                output_col (str): The name for the new column to store the formatted datetime string.

            Returns:
                pd.DataFrame: DataFrame with the new, formatted datetime column.
        """
        # 1. Parse the expression to get the date_type and output_format
        try:
            date_type, output_format = [part.strip() for part in expression.split('|')]
            date_type = date_type.lower()
        except ValueError:
            raise ValueError(
                "Expression must be in the format 'date_type|output_format', "
                "e.g., 'start_date|%Y-%m-%d %H:%M:%S'"
            )

        if date_type not in ["start_date", "end_date"]:
            raise ValueError("Date type in expression must be either 'start_date' or 'end_date'.")

        filename_text = input_cols[0] if input_cols else ""

        # 2. Call the LLM with a standardized request for a full datetime.
        # It is more reliable to format the date in Python than to ask the LLM for various formats.
        try:
            user_prompt = (
                f"Extract the {date_type} from the following filename: {filename_text}. "
                f"Return the datetime in 'YYYY-MM-DD HH:MM:SS' format. "
                "If only a date is found, use 00:00:00 for the time. "
                "If no date is found, return null. "
                "Respond in JSON format without markdown."
            )

            system_prompt = (
                """You are a highly specialized data extraction AI. Your one and only purpose is to analyze a piece of text (like a filename) and return a JSON object containing an extracted datetime.
                You will be told whether to find the "start date" or the "end date".

                ## RULES:

                1.  JSON ONLY: You MUST ONLY return a single, valid JSON object. Do not provide any explanations, apologies, or any text whatsoever outside of the JSON structure.
                2.  NO MARKDOWN: Do NOT wrap the JSON in ` json ...  ` markdown formatting. The raw text of your response must be the JSON object itself.
                3.  JSON STRUCTURE: The JSON object must have the following structure:

                    {
                    "extracted_datetime": "YYYY-MM-DD HH:MM:SS",
                    "reason": "A brief explanation of the result."
                    }

                4.  DATETIME FORMAT: The `extracted_datetime` value must be a string in the exact `YYYY-MM-DD HH:MM:SS` format.
                5.  TIME HANDLING:
                    * If the text contains a time (hours, minutes, seconds), extract it precisely.
                    * If the text contains only a date, you MUST use `00:00:00` for the time portion.
                    * If there are multiple date/time candidates, choose the one that best fits the context of {date_type}. Note: the date/time may appear anywhere in the text, not just at the end and may not be in order.
                6.  NULL ON FAILURE: If no date or datetime can be found, the `extracted_datetime` value MUST be `null`.
                7.  REASON FIELD: The `reason` field should briefly explain the outcome (e.g., "Extracted date and time from filename.", "Extracted date and defaulted time to midnight.", "No date-like text found.").
                8.  CONTEXT & INFERENCE: Use contextual clues and infer the year if it's missing. Assume the current year is 2025 unless context implies otherwise.
                -----

                ## EXAMPLE 1 (Date and Time)

                Text: "database\_backup\_2024-10-15\_22-30-05.zip"
                Instruction: "start date"
                Your Response:

                {
                "extracted_datetime": "2024-10-15 22:30:05",
                "reason": "Extracted full date and time from filename."
                }

                -----

                ## EXAMPLE 2 (Date Only)

                Text: "Weekly report for the period ending 2025/06/23"
                Instruction: "end date"
                Your Response:

                {
                "extracted_datetime": "2025-06-23 00:00:00",
                "reason": "Extracted date from filename and defaulted time to midnight."
                }

                -----

                ## EXAMPLE 3 (No Date)

                Text: "project\_notes.docx"
                Instruction: "start date"
                Your Response:
                {
                "extracted_datetime": null,
                "reason": "No date could be found in the provided text."
                }
                """
            )

            # This response should be a string containing a JSON object.
            llm_caller = TransformationExpressionAgent()
            response_dict = llm_caller._call_llm(user_prompt, system_prompt=system_prompt)
            datetime_str_from_llm = response_dict.get('extracted_datetime')

        except (json.JSONDecodeError, Exception) as e:
            # This catches errors from the LLM call or parsing the response
            raise RuntimeError(f"LLM call or response parsing failed. Error: {e}")

        # 3. Format the extracted date using the user-provided format string
        final_formatted_datetime = None
        if datetime_str_from_llm:
            try:
                # Convert the standardized string from the LLM into a datetime object
                datetime_obj = pd.to_datetime(datetime_str_from_llm)
                
                # Format the datetime object into the user's desired string format
                final_formatted_datetime = datetime_obj.strftime(output_format)
            except (ValueError, TypeError):
                raise f"Warning: Could not format the extracted date '{datetime_str_from_llm}' with format '{output_format}'."

        # 4. Add the final formatted string to the DataFrame
        # The output column will contain strings, not datetime objects.
        df[output_col] = final_formatted_datetime
        
        return df

    def OriginalDroppedFileName(self,df, expression, input_cols, output_col):
        """Builds a filename-like string by formatting values from multiple columns.
        - input_cols provides values to inject into the format string.
        - expression must be a Python format string with placeholders (e.g., "{}_{}.csv").
        - Returns None if formatting fails.

        Args:
            df (pd.DataFrame): Input DataFrame.
            expression (str): Python format string.
            input_cols (list): List of columns to inject into the format.
            output_col (str): Column to store generated filenames.

        Returns:
            pd.DataFrame: DataFrame with formatted filename column.
        """
        def format_filename(row):
            try:
                values = [row[col] for col in input_cols]
                return expression.format(*values)
            except Exception:
                return None

        df[output_col] = df.apply(format_filename, axis=1)
        return df

    def duplicate_column(self, df: pd.DataFrame, input_cols: List[str], expression: str, output_col: str) -> pd.DataFrame:
        """Duplicates a single DataFrame column to a new column.

        Args:
            df (pd.DataFrame): The input pandas DataFrame.
            input_cols (List[str]): A list with the name of the column to duplicate.
            expression (str): Unused parameter, for API consistency. should be an empty string.
            output_col (str): The name for the new duplicated column.

        Returns:
            pd.DataFrame: A new DataFrame with the added duplicated column.

        Raises:
            ValueError: If inputs are invalid (e.g., column name conflicts
                        or column not found).
        """
        # print(f"{input_cols=}")
        # if len(input_cols) != 1:
        #     raise ValueError("Exactly one input column must be specified.")
        
        input_col = input_cols[0]

        if input_col not in df.columns:
            raise ValueError(f"Input column '{input_col}' not found in DataFrame.")
        if output_col in df.columns:
            raise ValueError(f"Output column '{output_col}' already exists.")
        if input_col == output_col:
            raise ValueError("Input and output column names cannot be the same.")

        df[output_col] = df[input_col]
        return df

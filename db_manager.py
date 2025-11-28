import pyodbc
import os
import pandas as pd

class DatabaseTableManager:
    def __init__(self, connection_string, logger):
        self.connection_string = connection_string
        self.logger = logger
        self._tables = None
        self.in_memory_cache = {}
    def get_table(self, table_name: str) -> pd.DataFrame:
        """
        Gets a single table, loading it from the Feather disk cache on the first request.
        """
        if table_name in self.in_memory_cache:
            return self.in_memory_cache[table_name]

        self.logger.info(f"In-memory cache miss for '{table_name}'. Loading from disk.")
        file_path = os.path.join(CACHE_DIR, f"{table_name}.feather")

        if not os.path.exists(file_path):
            self.logger.error(f"FATAL: Cache file '{file_path}' not found. Cache may be warming or has failed.")
            raise FileNotFoundError(f"Cache file not found for table: {table_name}")

        df = pd.read_feather(file_path)
        self.in_memory_cache[table_name] = df
        return df
    
    def _save_tables_to_cache(self, tables):
        os.makedirs(CACHE_DIR, exist_ok=True)
        self.logger.info(f"Saving {len(tables)} tables to cache directory: {CACHE_DIR}")
        for name, df in tables.items():
            file_path = os.path.join(CACHE_DIR, f"{name}.feather")
            df.to_feather(file_path)
        self.logger.info("All tables cached successfully.")

    def warm_up_cache(self, source_configs):
        """
        Loads ALL tables from the database and saves them to Feather files on disk.
        This is called ONLY at application startup.
        """
        self.logger.info("Cache warming process started...")
        try:
            representative_file = os.path.join(CACHE_DIR, f"{list(source_configs.keys())[0]}.feather")
            if os.path.exists(representative_file):
                self.logger.info("Disk cache is already warm. Skipping database load.")
                return
            
            # Load all tables into a TEMPORARY local variable
            all_tables_from_db = self._load_lookup_tables(source_configs)
            # Save the tables to disk
            self._save_tables_to_cache(all_tables_from_db)
        except Exception as e:
            self.logger.error(f"Failed during cache warming: {e}")
            raise
        # The 'all_tables_from_db' variable goes out of scope here,
        # and its memory is released. The class does NOT hold onto the data.
        self.logger.info("Cache warming process finished successfully.")

    def _load_tables_from_cache(self, source_configs):
        if not os.path.exists(CACHE_DIR):
            raise FileNotFoundError("Cache directory not found.")
        
        tables = {}
        for name in source_configs.keys(): 
            file_path = os.path.join(CACHE_DIR, f"{name}.feather")
            if not os.path.exists(file_path):
                raise FileNotFoundError(f"Cache file not found for table: {name}")
            tables[name] = pd.read_feather(file_path)
        
        self.logger.info("Successfully loaded all tables from Feather cache.")
        return tables

    def get_lookup_tables(self, source_configs):
        if self._tables is None:
            try:
                self._tables = self._load_tables_from_cache(source_configs)
            except FileNotFoundError:
                self.logger.info("Cache miss or incomplete. Loading from database...")
                self._tables = self._load_lookup_tables(source_configs)
                self._save_tables_to_cache(self._tables)
        return self._tables

    def _load_lookup_tables(self, source_configs):
        tables = {}
        self.logger.info("Connecting to database to load lookup sources...")
        try:
            with pyodbc.connect(self.connection_string) as conn:
                for name, config in source_configs.items():
                    if not config.get('enabled', True):
                        self.logger.info(f"Skipping disabled source: '{name}'")
                        continue
                        
                    self.logger.info(f"Loading source: '{name}'...")
                    try:
                        df = pd.read_sql_query(config['query'], conn)
                        
                        for col in config.get('date_cols', []):
                            if col in df.columns:
                                df[col] = pd.to_datetime(df[col], errors='coerce')

                        if 'sort_by' in config:
                            df.sort_values(**config['sort_by'], inplace=True)
                            
                        tables[name] = df
                        self.logger.info(f"Loaded {name}: {len(df)} records")
                        
                    except Exception as e:
                        self.logger.warning(f"Could not load {name}: {str(e)}")
                        tables[name] = pd.DataFrame()
                        
            self.logger.info("All lookup sources loaded successfully.")
        except Exception as e:
            self.logger.error(f"Failed to load lookup tables: {e}")
            raise
        return tables

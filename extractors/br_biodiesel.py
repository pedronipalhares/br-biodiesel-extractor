# Libraries
import pandas as pd
import requests
import numpy as np
from datetime import datetime
import ssl
import sys
import warnings
from bs4 import BeautifulSoup
from io import BytesIO
import logging
from urllib3.util.ssl_ import create_urllib3_context
import re
import os
import tempfile
from import_utils import ensure_datasets_dir, save_dataset
import concurrent.futures
from functools import lru_cache
import hashlib
from pathlib import Path
import time
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import zipfile

# Offline compatibility
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Suppress only the specific warning about unverified HTTPS requests
warnings.filterwarnings('ignore', message='Unverified HTTPS request')

# Suppress HTTPS verification warnings
requests.packages.urllib3.disable_warnings()

class TLSAdapter(HTTPAdapter):
    def init_poolmanager(self, *args, **kwargs):
        ctx = requests.packages.urllib3.util.ssl_.create_urllib3_context()
        ctx.check_hostname=True
        ctx.verify_mode = ssl.CERT_REQUIRED
        kwargs['ssl_context'] = ctx
        return super(TLSAdapter, self).init_poolmanager(*args, **kwargs)

def create_session():
    """Create a session with retry logic and connection pooling."""
    session = requests.Session()
    session.mount('https://', TLSAdapter())
    
    # Configure retry strategy
    retry_strategy = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[500, 502, 503, 504],
    )
    adapter = HTTPAdapter(max_retries=retry_strategy, pool_connections=10, pool_maxsize=10)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    
    return session

def download_and_extract_zip(url, temp_dir):
    """Download and extract zip file from URL."""
    try:
        session = create_session()
        # Add cache-busting parameter to ensure we get the latest data
        import time
        cache_bust_url = f"{url}?t={int(time.time())}"
        response = session.get(cache_bust_url, verify=True, headers={
            'Cache-Control': 'no-cache',
            'Pragma': 'no-cache'
        })
        response.raise_for_status()
        
        # Save zip file
        zip_path = temp_dir / "biodiesel.zip"
        with open(zip_path, 'wb') as f:
            f.write(response.content)
        
        # Extract zip file
        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            zip_ref.extractall(temp_dir)
            logger.info("Files in zip:")
            for file in zip_ref.namelist():
                logger.info(f"- {file}")
            # Log all files for debugging
            logger.info(f"Total files in ZIP: {len(zip_ref.namelist())}")
        
        return True
    except Exception as e:
        logger.error(f"Error downloading/extracting zip file: {str(e)}")
        return False

def process_production_data(file_path):
    """Process production data from CSV file."""
    try:
        # Read CSV with multiple encoding attempts
        production = None
        encodings = ['utf-8', 'latin1', 'cp1252', 'iso-8859-1']
        for encoding in encodings:
            try:
                production = pd.read_csv(file_path, decimal=',', thousands='.', encoding=encoding)
                logger.info(f"Successfully read production CSV with {encoding} encoding")
                break
            except (UnicodeDecodeError, UnicodeError):
                continue
        
        if production is None:
            logger.error("Failed to read production CSV with any encoding")
            return None
        
        # Log original columns and shape
        logger.info(f"Original production CSV columns: {list(production.columns)}")
        logger.info(f"Original production CSV shape: {production.shape}")
        logger.info(f"First few rows:\n{production.head()}")
        
        # Check if 'Mês/Ano' column exists
        if 'Mês/Ano' not in production.columns:
            logger.error(f"'Mês/Ano' column not found. Available columns: {list(production.columns)}")
            # Try to find similar column names
            date_cols = [col for col in production.columns if 'mês' in col.lower() or 'ano' in col.lower() or 'date' in col.lower()]
            if date_cols:
                logger.info(f"Found potential date columns: {date_cols}")
                date_col = date_cols[0]
            else:
                return None
        else:
            date_col = 'Mês/Ano'
        
        # First, rename columns BEFORE creating Date column to avoid confusion
        # Handle both 'Produção' and 'Produção de Biodiesel' column names
        production_col_name = None
        for col in production.columns:
            if 'produção' in col.lower() or 'producao' in col.lower():
                production_col_name = col
                break
        
        if 'Mês/Ano' in production.columns and 'Região' in production.columns and production_col_name:
            production = production.rename(columns={
                'Mês/Ano': 'MonthName',
                'Região': 'Region',
                production_col_name: 'Production'
            })
            logger.info(f"Renamed production column '{production_col_name}' to 'Production'")
        else:
            # Try to map columns by content if names don't match exactly
            logger.warning(f"Expected columns not found. Available: {list(production.columns)}")
            # Find Region column
            region_col = None
            for col in production.columns:
                if col == 'Região' or (production[col].dtype == 'object' and 
                    any(region in str(production[col].iloc[0]).upper() for region in ['NORDESTE', 'NORTE', 'SUDESTE', 'SUL', 'CENTRO'])):
                    region_col = col
                    break
            
            # Find Production column (should be numeric)
            prod_col = None
            for col in production.columns:
                if col != region_col and ('produção' in col.lower() or 'producao' in col.lower() or production[col].dtype in ['float64', 'int64']):
                    prod_col = col
                    break
            
            if region_col and prod_col:
                production = production.rename(columns={
                    region_col: 'Region',
                    prod_col: 'Production'
                })
                logger.info(f"Mapped columns: '{region_col}' -> 'Region', '{prod_col}' -> 'Production'")
            else:
                logger.error(f"Could not identify Region and Production columns. Region: {region_col}, Production: {prod_col}")
                return None
        
        # Ensure we have the required columns
        if 'Region' not in production.columns or 'Production' not in production.columns:
            logger.error(f"Missing required columns. Current columns: {list(production.columns)}")
            return None
        
        # Now create Date column from MonthName
        production['Date'] = pd.to_datetime(production['MonthName'], errors='coerce')
        
        # Log raw date values to see what we're working with
        logger.info(f"Sample raw date values from 'MonthName': {production['MonthName'].head(10).tolist()}")
        logger.info(f"Date range after parsing: {production['Date'].min()} to {production['Date'].max()}")
        logger.info(f"Total rows before filtering: {len(production)}")
        logger.info(f"Sample Production values: {production['Production'].head(5).tolist()}")
        
        # Check for any failed date parsing
        failed_dates = production[production['Date'].isna()]
        if len(failed_dates) > 0:
            logger.warning(f"Failed to parse {len(failed_dates)} dates in production data")
            logger.warning(f"Sample failed date values: {failed_dates['MonthName'].head(10).tolist()}")
        
        # Translate regions
        region_map = {
            'NORDESTE': 'Northeast',
            'NORTE': 'North',
            'SUDESTE': 'Southeast',
            'SUL': 'South',
            'CENTRO OESTE': 'Mid-West'
        }
        production['Region'] = production['Region'].replace(region_map)
        
        # Ensure Production is numeric
        production['Production'] = pd.to_numeric(production['Production'], errors='coerce')
        
        # Keep only necessary columns (drop MonthName now that we have Date)
        production = production[['Region', 'Production', 'Date']]
        
        # Remove rows with invalid dates
        rows_before = len(production)
        production = production[production['Date'].notna()]
        rows_after = len(production)
        if rows_before != rows_after:
            logger.warning(f"Removed {rows_before - rows_after} rows with invalid dates")
        
        # Log final date range for debugging
        logger.info(f"Final production data date range: {production['Date'].min()} to {production['Date'].max()}")
        logger.info(f"Final production row count: {len(production)}")
        logger.info(f"Latest 5 dates: {production.sort_values('Date')['Date'].tail(5).tolist()}")
        
        return production
    except Exception as e:
        logger.error(f"Error processing production data: {str(e)}")
        import traceback
        logger.error(traceback.format_exc())
        return None

def process_sales_data(file_path):
    """Process sales data from CSV file."""
    try:
        sales = pd.read_csv(file_path, decimal=',', thousands='.')
        sales['Date'] = pd.to_datetime(sales['Mês/Ano'], errors='coerce')
        sales = sales.drop(['Mês/Ano'], axis=1)
        sales.columns = ['Region_Supply', 'Region_Demand', 'Sales', 'Date']
        
        # Log date range for debugging
        logger.info(f"Sales data date range: {sales['Date'].min()} to {sales['Date'].max()}")
        logger.info(f"Total sales rows: {len(sales)}")
        
        # Check for any failed date parsing
        failed_dates = sales[sales['Date'].isna()]
        if len(failed_dates) > 0:
            logger.warning(f"Failed to parse {len(failed_dates)} dates in sales data")
        
        # Translate regions
        region_map = {
            'NORDESTE': 'Northeast',
            'NORTE': 'North',
            'SUDESTE': 'Southeast',
            'SUL': 'South',
            'CENTRO OESTE': 'Mid-West',
            'NORTE / CENTRO OESTE': 'North_Mid_West',
            'NÃO INFORMADA': 'Other',
            'NÃO INFORMADO': 'Other'
        }
        sales.Region_Supply = sales.Region_Supply.replace(region_map)
        sales.Region_Demand = sales.Region_Demand.replace(region_map)
        
        # Remove rows with invalid dates
        sales = sales[sales['Date'].notna()]
        
        return sales
    except Exception as e:
        logger.error(f"Error processing sales data: {str(e)}")
        import traceback
        logger.error(traceback.format_exc())
        return None

def process_capacity_data(file_path):
    """Process capacity data from CSV file."""
    try:
        capacity = pd.read_csv(file_path, decimal=',', thousands='.')
        capacity['Date'] = pd.to_datetime(capacity['Mês/Ano'], errors='coerce')
        capacity = capacity.drop(['Mês/Ano'], axis=1)
        capacity.columns = ['Company', 'CNPJ', 'Region', 'State', 'City', 'Capacity_m3_day', 'Date']
        
        # Log date range for debugging
        logger.info(f"Capacity data date range: {capacity['Date'].min()} to {capacity['Date'].max()}")
        logger.info(f"Total capacity rows: {len(capacity)}")
        
        # Check for any failed date parsing
        failed_dates = capacity[capacity['Date'].isna()]
        if len(failed_dates) > 0:
            logger.warning(f"Failed to parse {len(failed_dates)} dates in capacity data")
        
        # Translate regions
        region_map = {
            'NORDESTE': 'Northeast',
            'NORTE': 'North',
            'SUDESTE': 'Southeast',
            'SUL': 'South',
            'CENTRO OESTE': 'Mid-West'
        }
        capacity.Region = capacity.Region.replace(region_map)
        
        # Remove rows with invalid dates
        capacity = capacity[capacity['Date'].notna()]
        
        return capacity
    except Exception as e:
        logger.error(f"Error processing capacity data: {str(e)}")
        import traceback
        logger.error(traceback.format_exc())
        return None

def process_feedstock_data(file_path):
    """Process feedstock data from CSV file."""
    try:
        feedstock = pd.read_csv(file_path, decimal=',', thousands='.')
        feedstock['Date'] = pd.to_datetime(feedstock['Mês/Ano'], errors='coerce')
        feedstock = feedstock.drop(['Mês/Ano'], axis=1)
        feedstock.columns = ['Region', 'State', 'Feedstock', 'Volumes_m3', 'Date']
        
        # Log date range for debugging
        logger.info(f"Feedstock data date range: {feedstock['Date'].min()} to {feedstock['Date'].max()}")
        logger.info(f"Total feedstock rows: {len(feedstock)}")
        
        # Check for any failed date parsing
        failed_dates = feedstock[feedstock['Date'].isna()]
        if len(failed_dates) > 0:
            logger.warning(f"Failed to parse {len(failed_dates)} dates in feedstock data")
        
        # Translate regions
        region_map = {
            'NORDESTE': 'Northeast',
            'NORTE': 'North',
            'SUDESTE': 'Southeast',
            'SUL': 'South',
            'CENTRO OESTE': 'Mid-West'
        }
        feedstock.Region = feedstock.Region.replace(region_map)
        
        # Translate feedstocks
        feedstock_map = {
            'ÁCIDO GRAXO DE ÓLEO DE SOJA': 'Fatty_Acid_Soy',
            'GORDURA BOVINA': 'Tallow_Cattle',
            'GORDURA DE PORCO': 'Tallow_Pork',
            'GORDURA DE FRANGO': 'Tallow_Chicken',
            'ÓLEO DE ALGODÃO (GOSSYPIUM HIRSUT)': 'Oil_Cotton',
            'ÓLEO DE COLZA/CANOLA (BRESSICA CAMPESTRIS)': 'Oil_Canola',
            'ÓLEO DE FRITURA USADO': 'UCO',
            'ÓLEO DE MILHO': 'Oil_Corn',
            'ÓLEO DE PALMA/DENDÊ (ELAEIS GUINEENSIS OU ELAEIS O': 'Oil_Palm',
            'ÓLEO DE SOJA (GLYCINE MAX)': 'Oil_Soy',
            'OUTROS MATERIAIS GRAXOS': 'Fatty_Acid_Other',
            'ÓLEO DE PALMISTE': 'Oil_Palmiste',
            'ÁCIDO GRAXO DE ÓLEO DE PALMA / DENDÊ': 'Fatty_Acid_Palm',
            'ÓLEO DE GIRASSOL (HELLANTHUS ANNUS)': 'Oil_Sunflower'
        }
        feedstock.Feedstock = feedstock.Feedstock.replace(feedstock_map)
        
        # Remove rows with invalid dates
        feedstock = feedstock[feedstock['Date'].notna()]
        
        return feedstock
    except Exception as e:
        logger.error(f"Error processing feedstock data: {str(e)}")
        import traceback
        logger.error(traceback.format_exc())
        return None

def save_dataframe(df, filename, merge_with_existing=False):
    """Save dataframe to CSV file in datasets directory.
    
    Args:
        df: DataFrame to save
        filename: Base filename (without .csv extension)
        merge_with_existing: If True, merge with existing file instead of replacing
    """
    try:
        datasets_dir = ensure_datasets_dir()
        file_path = datasets_dir / f"{filename}.csv"
        
        if merge_with_existing and file_path.exists():
            # Load existing data
            try:
                existing_df = pd.read_csv(file_path)
                if 'Date' in existing_df.columns:
                    existing_df['Date'] = pd.to_datetime(existing_df['Date'])
                    df['Date'] = pd.to_datetime(df['Date'])
                    
                    # Combine dataframes
                    combined = pd.concat([existing_df, df], ignore_index=True)
                    
                    # Remove duplicates - keep the most recent version for each (Date, Region) combination
                    if 'Region' in combined.columns:
                        combined = combined.sort_values('Date', ascending=False)
                        combined = combined.drop_duplicates(subset=['Date', 'Region'], keep='first')
                        combined = combined.sort_values('Date', ascending=True)
                        logger.info(f"Merged with existing data: {len(existing_df)} existing rows + {len(df)} new rows = {len(combined)} total (after deduplication)")
                    else:
                        # Fallback: deduplicate by Date only
                        combined = combined.sort_values('Date', ascending=False)
                        combined = combined.drop_duplicates(subset=['Date'], keep='first')
                        combined = combined.sort_values('Date', ascending=True)
                        logger.info(f"Merged with existing data: {len(existing_df)} existing rows + {len(df)} new rows = {len(combined)} total (after deduplication)")
                    
                    df = combined
                else:
                    logger.warning(f"Existing file doesn't have 'Date' column, replacing instead of merging")
            except Exception as e:
                logger.warning(f"Failed to merge with existing file: {e}. Replacing instead.")
        
        save_dataset(df, file_path, index=False)
        logger.info(f"Saved {filename}.csv ({len(df)} rows)")
        return True
    except Exception as e:
        logger.error(f"Error saving {filename}.csv: {str(e)}")
        return False

def _prepare_compatibility_biodiesel(series_id: str, df: pd.DataFrame, run_id):
    """Convert a biodiesel dataframe to long (date, value, dims) and record.

    Series-specific shapes:
      - PRODUCTION: (Region, Production, Date) -> value=Production, dims={region}
      - SALES:      (Region_Supply, Region_Demand, Sales, Date) -> value=Sales,
                    dims={region_supply, region_demand}
      - CAPACITY:   (Company, CNPJ, Region, State, City, Capacity_m3_day, Date)
                    -> value=Capacity_m3_day, dims={company, cnpj, region, state, city}
      - FEEDSTOCK:  (Region, State, Feedstock, Volumes_m3, Date)
                    -> value=Volumes_m3, dims={region, state, feedstock}
    """
    if df is None or df.empty:
        class _R: rows_written = rows_added = rows_revised = 0
        return _R()
    d = df.copy()
    d["date"] = pd.to_datetime(d["Date"]).dt.date
    if series_id == "BR_BIODIESEL_PRODUCTION":
        d["value"] = pd.to_numeric(d["Production"], errors="coerce")
        d["dims"] = d.apply(lambda r: {"region": r["Region"]}, axis=1)
    elif series_id == "BR_BIODIESEL_SALES":
        d["value"] = pd.to_numeric(d["Sales"], errors="coerce")
        d["dims"] = d.apply(lambda r: {"region_supply": r["Region_Supply"], "region_demand": r["Region_Demand"]}, axis=1)
    elif series_id == "BR_BIODIESEL_CAPACITY":
        d["value"] = pd.to_numeric(d["Capacity_m3_day"], errors="coerce")
        d["dims"] = d.apply(
            lambda r: {
                "company": r["Company"], "cnpj": str(r["CNPJ"]),
                "region": r["Region"], "state": r["State"], "city": r["City"],
            },
            axis=1,
        )
    elif series_id == "BR_BIODIESEL_FEEDSTOCK":
        d["value"] = pd.to_numeric(d["Volumes_m3"], errors="coerce")
        d["dims"] = d.apply(
            lambda r: {"region": r["Region"], "state": r["State"], "feedstock": r["Feedstock"]},
            axis=1,
        )
    else:
        raise ValueError(f"Unknown biodiesel series_id: {series_id}")
    d = d.dropna(subset=["value"])[["date", "value", "dims"]]
    return record_series(d, series_id=series_id, run_id=run_id)


def run():
    """Entry point with Offline compatibility wrapper."""
    with track_run("br_biodiesel") as stats:
        _extract(stats)


def main():
    """Backwards-compatible alias for run()."""
    return run()


def _extract(stats):
    """Main extraction body; writes CSVs and prepares compatibility records to Offline."""
    # Create temporary directory
    temp_dir = Path(tempfile.mkdtemp())
    logger.info(f"Created temporary directory: {temp_dir}")

    # Download and extract data
    url = 'https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/arquivos/pb-da-biodiesel.zip'
    if not download_and_extract_zip(url, temp_dir):
        logger.error("Failed to download and extract data")
        return

    # Process each dataset
    # Note: Using pattern matching for production file due to encoding issues with 'ç' character
    datasets = {
        'BR_BIODIESEL_PRODUCTION': 'Biodiesel_DadosAbertos_CSV_Produção.csv',  # Fixed encoding
        'BR_BIODIESEL_SALES': 'Biodiesel_DadosAbertos_CSV_Vendas.csv',
        'BR_BIODIESEL_CAPACITY': 'Biodiesel_DadosAbertos_CSV_Capacidade.csv',
        'BR_BIODIESEL_FEEDSTOCK': 'Biodiesel_DadosAbertos_CSV_MatériaPrima.csv'
    }
    
    # Alternative patterns for finding files (for encoding issues)
    file_patterns = {
        'BR_BIODIESEL_PRODUCTION': ['Produção', 'Producao', 'Produç'],
        'BR_BIODIESEL_SALES': ['Vendas'],
        'BR_BIODIESEL_CAPACITY': ['Capacidade'],
        'BR_BIODIESEL_FEEDSTOCK': ['MatériaPrima', 'MateriaPrima']
    }
    
    processors = {
        'BR_BIODIESEL_PRODUCTION': process_production_data,
        'BR_BIODIESEL_SALES': process_sales_data,
        'BR_BIODIESEL_CAPACITY': process_capacity_data,
        'BR_BIODIESEL_FEEDSTOCK': process_feedstock_data
    }
    
    # First, list all files in temp_dir to help debug filename issues
    logger.info("Files extracted from ZIP:")
    for extracted_file in temp_dir.iterdir():
        logger.info(f"  - {extracted_file.name}")
    
    for filename, csv_file in datasets.items():
        file_path = temp_dir / csv_file
        # Try to find the file even if there are encoding issues
        if not file_path.exists():
            # Try to find file by matching pattern from file_patterns
            patterns = file_patterns.get(filename, [])
            matching_files = []
            for pattern in patterns:
                matching_files = list(temp_dir.glob(f"*{pattern}*"))
                if matching_files:
                    file_path = matching_files[0]
                    logger.info(f"Found file using pattern matching: {file_path.name} (expected: {csv_file}, pattern: {pattern})")
                    break
            
            if not matching_files:
                # Last resort: try to find any CSV file that might match
                all_csvs = list(temp_dir.glob("*.csv"))
                logger.warning(f"File not found: {csv_file}. Available CSV files: {[f.name for f in all_csvs]}")
                # Try fuzzy matching on filename parts
                for csv_file_path in all_csvs:
                    csv_name_lower = csv_file_path.name.lower()
                    if any(pattern.lower() in csv_name_lower for pattern in patterns):
                        file_path = csv_file_path
                        logger.info(f"Found file using fuzzy matching: {file_path.name}")
                        break
                else:
                    logger.error(f"Could not find file matching: {csv_file}")
                    continue
        
        if file_path.exists():
            logger.info(f"Processing {filename} from {file_path.name}")
            df = processors[filename](file_path)
            if df is not None:
                # Log final date range before saving
                if 'Date' in df.columns:
                    logger.info(f"Final {filename} date range: {df['Date'].min()} to {df['Date'].max()}")
                    logger.info(f"Final {filename} row count: {len(df)}")

                # For production file, merge with existing data since source only has 2025 data
                merge = (filename == 'BR_BIODIESEL_PRODUCTION')
                save_dataframe(df, filename, merge_with_existing=merge)

                # Prepare offline compatibility data. For production we reload the merged CSV so
                # what lands in DB matches what landed in parquet.
                try:
                    if merge:
                        merged_path = ensure_datasets_dir() / f"{filename}.csv"
                        df_for_db = pd.read_csv(merged_path)
                        df_for_db['Date'] = pd.to_datetime(df_for_db['Date'])
                    else:
                        df_for_db = df
                    r = _prepare_compatibility_biodiesel(filename, df_for_db, stats["run_id"])
                    stats["rows_written"] += r.rows_written
                    stats["rows_added"]   += r.rows_added
                    stats["rows_revised"] += r.rows_revised
                    logger.info(
                        f"{filename} compatibility hook: processed {r.rows_written}, "
                        f"added {r.rows_added}, revised {r.rows_revised}"
                    )
                except Exception as e:  # noqa: BLE001
                    logger.error(f"Offline compatibility failed for {filename}: {e}")
            else:
                logger.error(f"Failed to process {csv_file}")
        else:
            logger.error(f"File not found: {csv_file}")
    
    # Clean up
    try:
        import shutil
        shutil.rmtree(temp_dir)
        logger.info("Cleaned up temporary directory")
    except Exception as e:
        logger.error(f"Error cleaning up temporary directory: {str(e)}")

if __name__ == "__main__":
    main() 
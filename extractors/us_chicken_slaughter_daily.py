"""
US Daily Chicken Slaughter Data Extractor

This module fetches daily chicken slaughter data from USDA AMS MyMarketNews.
The data comes from the Daily Livestock and Poultry Slaughter report (Report 3208).
Filters for Current period data only to get the most up-to-date figures.

Report 3208 covers every FIS-inspected commodity (Chicken (Young), Cattle,
Hogs, Sheep, Calves), so the CSV holds one row per (slaughter_date, commodity).
The API archive starts 2024-01-01 and rolls forward, so each run stitches the
fetched window onto the history already on disk — a plain overwrite of a rolling
window shrinks the file and trips the orchestrator's row-reduction guard.
"""

import os
import sys
from pathlib import Path
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import pandas as pd
from datetime import datetime, timedelta
import logging
from dotenv import load_dotenv
from import_utils import ensure_datasets_dir, save_dataset

# Offline compatibility.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

load_dotenv(__import__('pathlib').Path(__file__).resolve().parents[1] / '.env')

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# API Configuration - Use authenticated MARS API (same as other AMS extractors)
API_KEY = os.getenv('AMS_API_KEY')
if not API_KEY:
    raise ValueError("AMS_API_KEY environment variable must be set in .env file")
BASE_URL = 'https://marsapi.ams.usda.gov/services/v1.2/reports'
REPORT_NUMBER = '3208'
OUTPUT_FILENAME = 'US_CHICKEN_SLAUGHTER_DAILY.csv'

# Earliest date MMN still serves for report 3208 — anything before this returns
# zero results (probed 2026-08-11). Requesting from here keeps the whole
# available archive in the file instead of a rolling 12-month slice.
ARCHIVE_START = '01/01/2024'

# API field -> CSV column. Order defines the CSV column order; a dashboard and
# the parquet build read these by name, so neither may change.
COLUMN_MAP = {
    'report_date': 'report_date',
    'published_date': 'published_date',
    'slaughter_date': 'slaughter_date',
    'commodity': 'commodity',
    'period': 'period',
    'revision': 'revision',
    'slaughter': 'slaughter_head',
    'week_ago': 'week_ago_head',
    'year_ago': 'year_ago_head',
    'week_to_date': 'week_to_date_head',
    'prev_week_to_date': 'prev_week_to_date_head',
    'last_year_week_to_date': 'last_year_week_to_date_head',
    'current_year_to_date': 'current_year_to_date_head',
    'previous_year_to_date': 'previous_year_to_date_head',
    '%_change': 'pct_change',
}
OUTPUT_COLUMNS = list(COLUMN_MAP.values())

# One row per (slaughter_date, commodity): the report is published for all five
# commodities every business day.
KEY_COLUMNS = ['slaughter_date', 'commodity']
EXPECTED_COMMODITIES = ['Calves', 'Cattle', 'Chicken (Young)', 'Hogs', 'Sheep']
POULTRY_COMMODITY = 'Chicken (Young)'

# Sanity floors for the fetched window, so a partial response fails loudly
# instead of being stitched onto history as if it were complete.
MIN_SLAUGHTER_DATES = 300      # ~1 year of Mon-Sat publications
MIN_POULTRY_DATES = 200
MAX_STALENESS_DAYS = 14

def fetch_chicken_slaughter_data(start_date: str, end_date: str) -> pd.DataFrame:
    """
    Fetch chicken slaughter data from USDA AMS MyMarketNews API.
    
    Args:
        start_date: Start date in format MM/DD/YYYY
        end_date: End date in format MM/DD/YYYY
        
    Returns:
        DataFrame with chicken slaughter data
    """
    try:
        # Construct the API URL with date range (authenticated MARS API)
        date_param = f"report_begin_date={start_date}:{end_date}"
        url = f"{BASE_URL}/{REPORT_NUMBER}?q={date_param}&allSections=true"

        logger.info(f"Fetching chicken slaughter data from {start_date} to {end_date}")

        session = requests.Session()
        # Retry budget kept small on purpose: the workflow kills the extractor
        # at 420s, so 4 attempts x 75s + backoff must stay inside that wall.
        retries = Retry(total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504])
        session.mount('https://', HTTPAdapter(max_retries=retries))

        response = session.get(url, auth=(API_KEY, ''), timeout=75)
        response.raise_for_status()

        data = response.json()

        # The MARS API returns a list of sections, each with 'results'
        all_results = []
        if isinstance(data, list):
            for section in data:
                if 'results' in section:
                    all_results.extend(section['results'])
        elif isinstance(data, dict) and 'results' in data:
            all_results = data['results']

        if not all_results:
            logger.warning("No results found in API response")
            return pd.DataFrame()

        # Convert to DataFrame
        df = pd.DataFrame(all_results)

        logger.info(
            f"Fetched {len(df)} total records from sections: "
            + ", ".join(
                f"{s.get('reportSection')}={len(s.get('results', []))}"
                for s in (data if isinstance(data, list) else [])
            )
        )

        return df

    except requests.exceptions.RequestException as e:
        logger.error(f"Error fetching data from API: {e}")
        raise
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        raise

def process_chicken_slaughter_data(df: pd.DataFrame) -> pd.DataFrame:
    """
    Process and clean the chicken slaughter data.
    
    Args:
        df: Raw DataFrame from API
        
    Returns:
        Processed DataFrame
    """
    if df.empty:
        logger.warning("Empty DataFrame provided for processing")
        return df

    if 'period' not in df.columns:
        raise RuntimeError(
            "AMS 3208 response has no 'period' field — report schema changed"
        )

    # Filter for Current period only (excludes Previous period revisions)
    logger.info(f"Records before filtering for period='Current': {len(df)}")
    df = df[df['period'] == 'Current'].copy()
    logger.info(f"Records after filtering for period='Current': {len(df)}")

    if df.empty:
        logger.warning("No records found with period='Current'")
        return df

    # The payload mixes commodity totals (class == 'All', from the Livestock /
    # Poultry Commodity sections) with a Cattle class breakdown
    # (Steers/Heifers, Cows/Bulls) that carries only a bare `slaughter` figure.
    # Those breakdown rows share commodity='Cattle' with the total, so keeping
    # them collides on the (slaughter_date, commodity) key and can win the
    # de-dup on holiday publications — that is how NaN-heavy rows landed in the
    # CSV before. Keep commodity totals only.
    if 'class' in df.columns:
        before = len(df)
        df = df[df['class'].astype(str) == 'All'].copy()
        logger.info(
            f"Dropped {before - len(df)} class-breakdown records; "
            f"{len(df)} commodity totals remain"
        )

    missing_fields = [c for c in COLUMN_MAP if c not in df.columns]
    if missing_fields:
        raise RuntimeError(
            f"AMS 3208 response is missing expected fields {missing_fields} — "
            "report schema changed"
        )

    # Select and rename relevant columns
    df = df[list(COLUMN_MAP.keys())].copy()
    df = df.rename(columns=COLUMN_MAP)

    # Convert date columns to datetime
    date_columns = ['report_date', 'slaughter_date']
    for col in date_columns:
        df[col] = pd.to_datetime(df[col], errors='coerce')
    
    # Convert published_date (has time component)
    df['published_date'] = pd.to_datetime(df['published_date'], errors='coerce')
    
    # Convert numeric columns from string to numeric
    numeric_columns = [
        'slaughter_head', 'week_ago_head', 'year_ago_head',
        'week_to_date_head', 'prev_week_to_date_head',
        'last_year_week_to_date_head', 'current_year_to_date_head',
        'previous_year_to_date_head', 'pct_change'
    ]
    
    for col in numeric_columns:
        if col in df.columns:
            # Remove any commas and convert to numeric
            df[col] = pd.to_numeric(df[col].astype(str).str.replace(',', ''), errors='coerce')
    
    df = df.dropna(subset=KEY_COLUMNS)

    # Keep the most recently published record per (slaughter_date, commodity).
    # De-duplicating on slaughter_date alone used to throw away four of the five
    # commodities, leaving an arbitrary one per day.
    df = df.sort_values(KEY_COLUMNS + ['published_date'])
    df = df.drop_duplicates(subset=KEY_COLUMNS, keep='last')

    # Final sort ascending for output
    df = df.sort_values(KEY_COLUMNS).reset_index(drop=True)

    return df


def assert_window_is_complete(df: pd.DataFrame) -> None:
    """
    Fail loudly when the fetched window looks partial or stale.

    The output file is a stitched history, so a truncated fetch would still
    write a same-or-larger file and pass the orchestrator's row guard while
    quietly adding nothing. Better to exit non-zero and be noticed.
    """
    found = set(df['commodity'].dropna().unique())
    missing = [c for c in EXPECTED_COMMODITIES if c not in found]
    if missing:
        raise RuntimeError(
            f"AMS 3208 returned no Current rows for {missing} "
            f"(got {sorted(found)}) — refusing to write a partial fetch"
        )

    dates = df['slaughter_date'].nunique()
    if dates < MIN_SLAUGHTER_DATES:
        raise RuntimeError(
            f"Only {dates} distinct slaughter dates fetched "
            f"(expected >= {MIN_SLAUGHTER_DATES}) — refusing to write a partial fetch"
        )

    poultry_dates = df.loc[df['commodity'] == POULTRY_COMMODITY, 'slaughter_date'].nunique()
    if poultry_dates < MIN_POULTRY_DATES:
        raise RuntimeError(
            f"Only {poultry_dates} distinct {POULTRY_COMMODITY} dates fetched "
            f"(expected >= {MIN_POULTRY_DATES}) — refusing to write a partial fetch"
        )

    newest = df['slaughter_date'].max()
    age_days = (pd.Timestamp.now().normalize() - newest).days
    if age_days > MAX_STALENESS_DAYS:
        raise RuntimeError(
            f"Newest slaughter_date is {newest.date()} ({age_days} days old, "
            f"limit {MAX_STALENESS_DAYS}) — upstream report has stopped updating"
        )

    logger.info(
        f"Window check OK: {len(df)} rows, {dates} slaughter dates "
        f"({df['slaughter_date'].min().date()} to {newest.date()}), "
        f"{poultry_dates} {POULTRY_COMMODITY} dates"
    )


def merge_with_history(df: pd.DataFrame, output_path: Path) -> pd.DataFrame:
    """
    Stitch the fetched window onto the history already in the CSV.

    MMN only serves report 3208 from ARCHIVE_START and that floor rolls forward,
    so overwriting with just the fetched window drops the oldest rows and the
    orchestrator restores the file from backup. Fresh rows always win on
    (slaughter_date, commodity); older-than-API rows are carried over untouched.
    """
    if not output_path.exists():
        logger.info("No existing CSV to merge — writing fetched window only")
        return df

    existing = pd.read_csv(output_path)
    missing = [c for c in OUTPUT_COLUMNS if c not in existing.columns]
    if missing:
        raise RuntimeError(
            f"Existing {output_path.name} is missing columns {missing} — "
            "refusing to overwrite history with a fetch-only file"
        )
    existing = existing[OUTPUT_COLUMNS].copy()

    for col in ['report_date', 'slaughter_date', 'published_date']:
        existing[col] = pd.to_datetime(existing[col], errors='coerce')
    for col in OUTPUT_COLUMNS:
        if col in ('slaughter_head', 'week_ago_head', 'year_ago_head',
                   'week_to_date_head', 'prev_week_to_date_head',
                   'last_year_week_to_date_head', 'current_year_to_date_head',
                   'previous_year_to_date_head', 'pct_change'):
            existing[col] = pd.to_numeric(existing[col], errors='coerce')
    existing = existing.dropna(subset=KEY_COLUMNS)

    # _fresh ranks the API fetch above whatever is on disk for the same key, so
    # revisions and previously mis-deduped rows get corrected.
    existing['_fresh'] = 0
    fetched = df[OUTPUT_COLUMNS].copy()
    fetched['_fresh'] = 1

    combined = pd.concat([existing, fetched], ignore_index=True)
    combined = combined.sort_values(KEY_COLUMNS + ['_fresh', 'published_date'])
    combined = combined.drop_duplicates(subset=KEY_COLUMNS, keep='last')
    combined = (
        combined.drop(columns='_fresh')
        .sort_values(KEY_COLUMNS)
        .reset_index(drop=True)
    )

    carried = len(combined) - len(fetched)
    logger.info(
        f"Merged with history: {len(existing)} existing + {len(fetched)} fetched "
        f"-> {len(combined)} rows ({carried} rows older than the API window carried over)"
    )
    if len(combined) < len(existing):
        raise RuntimeError(
            f"Merge would shrink {output_path.name} "
            f"({len(existing)} -> {len(combined)} rows) — aborting before write"
        )

    return combined[OUTPUT_COLUMNS]

def get_date_range():
    """
    Get the date range for fetching data.

    MMN serves report 3208 from ARCHIVE_START onwards (earlier requests come
    back empty), so we ask for the whole archive on every run rather than a
    rolling window whose oldest rows silently disappear.

    Returns:
        Tuple of (start_date, end_date) in MM/DD/YYYY format
    """
    # Tomorrow as the end bound so a report published today is always included
    # regardless of the API's timezone.
    end_date = datetime.now() + timedelta(days=1)

    return ARCHIVE_START, end_date.strftime('%m/%d/%Y')

def main():
    """
    Main function to extract US daily chicken slaughter data.
    """
    with track_run("us_chicken_slaughter_daily") as stats:
        try:
            start_date, end_date = get_date_range()
            logger.info(f"Extracting chicken slaughter data from {start_date} to {end_date}")

            raw = fetch_chicken_slaughter_data(start_date, end_date)
            if raw.empty:
                # Exit non-zero: an empty fetch must not look like a clean run.
                raise RuntimeError("No data fetched from AMS 3208")

            fetched = process_chicken_slaughter_data(raw)
            if fetched.empty:
                raise RuntimeError("No AMS 3208 records survived processing")

            assert_window_is_complete(fetched)

            output_dir = ensure_datasets_dir()
            output_path = output_dir / OUTPUT_FILENAME
            df = merge_with_history(fetched, output_path)
            save_dataset(df, output_path, index=False)

            # Compatibility conversion: one value per (slaughter_date, commodity, metric).
            # commodity distinguishes Chickens vs Calves etc. in the AMS 3208
            # report — keep it in dims so callers can filter.
            metric_cols = [
                'slaughter_head', 'week_ago_head', 'year_ago_head',
                'week_to_date_head', 'prev_week_to_date_head',
                'last_year_week_to_date_head', 'current_year_to_date_head',
                'previous_year_to_date_head', 'pct_change',
            ]
            available = [c for c in metric_cols if c in df.columns]
            long = (
                df.melt(
                    id_vars=['slaughter_date', 'commodity'],
                    value_vars=available,
                    var_name='metric',
                    value_name='value',
                )
                .dropna(subset=['value'])
                .assign(
                    date=lambda d: pd.to_datetime(d['slaughter_date']).dt.date,
                    dims=lambda d: d.apply(
                        lambda r: {"commodity": r['commodity'], "metric": r['metric']},
                        axis=1,
                    ),
                )
                [['date', 'value', 'dims']]
            )
            result = record_series(long, series_id="US_CHICKEN_SLAUGHTER_DAILY",
                                   run_id=stats["run_id"])
            stats["rows_written"] += result.rows_written
            stats["rows_added"]   += result.rows_added
            stats["rows_revised"] += result.rows_revised

            logger.info("\n" + "="*60)
            logger.info("DATASET SUMMARY")
            logger.info("="*60)
            logger.info(f"Total records: {len(df):,}")
            logger.info(f"Date range: {df['slaughter_date'].min().strftime('%Y-%m-%d')} to {df['slaughter_date'].max().strftime('%Y-%m-%d')}")
            logger.info(f"Rows per commodity: {df['commodity'].value_counts().to_dict()}")
            logger.info(f"Periods: {df['period'].unique().tolist()}")

            poultry = df[df['commodity'] == POULTRY_COMMODITY]
            if not poultry.empty:
                logger.info(f"\nLatest {POULTRY_COMMODITY} slaughter data:")
                latest = poultry.iloc[-1]
                logger.info(f"  Date: {latest['slaughter_date'].strftime('%Y-%m-%d')}")
                if pd.notna(latest['slaughter_head']):
                    logger.info(f"  Slaughter: {latest['slaughter_head']:,.0f} head")
                if pd.notna(latest['year_ago_head']):
                    logger.info(f"  Year ago: {latest['year_ago_head']:,.0f} head")
                if pd.notna(latest['pct_change']):
                    logger.info(f"  % change: {latest['pct_change']:.2f}%")

            logger.info(f"\nData saved to: {output_path}")
            logger.info(
                f"Compatibility hook: processed {result.rows_written}, added {result.rows_added}, "
                f"revised {result.rows_revised}"
            )
            logger.info("="*60)

            return df

        except Exception as e:
            logger.error(f"Error in main execution: {e}")
            raise

if __name__ == "__main__":
    main()


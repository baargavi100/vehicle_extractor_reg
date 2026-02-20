import pandas as pd
import aiohttp
import asyncio
import json
import os
import logging
from datetime import datetime
from typing import Optional, Tuple, List, Dict

# DMVIC API credentials
LOGIN_URL ="https://api.dmvic.com/api/v1/Account/Login"
SEARCH_URL ="https://api.dmvic.com/api/v6/Integration/VehicleSearch"

# Credentials
USERNAME ="firstassuranceapi@dmvic.com"
PASSWORD ="zcP8YJ2HReS7VQTaxYCkP8Tdz3wKrW"
CLIENT_ID ="A6B04E78-AD72-4B6D-9D55-72B62698FF8C"

# Output files - use absolute paths
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_FILE = os.path.join(SCRIPT_DIR, "vehicle_details.xlsx")
UNIQUE_MODELS_FILE = os.path.join(SCRIPT_DIR, "unique_vehicle_models.xlsx")
PROCESSED_FILE = os.path.join(SCRIPT_DIR, "processed_registrations.txt")
FAILED_FILE = os.path.join(SCRIPT_DIR, "failed_registrations.txt")
AUDIT_LOG_FILE = os.path.join(SCRIPT_DIR, "vehicle_extraction_audit.log")
INPUT_FILE = os.path.join(SCRIPT_DIR, "RegNo_Premia.xlsx")

# Configuration - HIGHLY OPTIMIZED
BATCH_SIZE = 500  # Save every 500 records
CONCURRENT_REQUESTS = 50  # Increased for faster processing
REQUEST_TIMEOUT = 15  # Timeout
TOKEN_REFRESH_INTERVAL = 300  # Refresh token every 5 minutes

# Create log file if it doesn't exist
with open(AUDIT_LOG_FILE, 'a'):
    pass

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(AUDIT_LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Global state
current_token: Optional[str] = None
token_timestamp: Optional[datetime] = None
token_lock = asyncio.Lock()


def clean_registration_number(reg_no) -> Optional[str]:
    """Clean and validate a registration number."""
    if reg_no is None:
        return None
    cleaned = str(reg_no).upper().strip().replace(" ", "").replace("\t", "").replace("\n", "")
    cleaned = ''.join(c for c in cleaned if c.isalnum())
    if len(cleaned) < 6 or len(cleaned) > 8:
        return None
    if cleaned in ('NAN', 'NONE', 'NULL', 'NA'):
        return None
    return cleaned


async def get_bearer_token(session: aiohttp.ClientSession) -> Optional[str]:
    """Authenticates with the DMVIC API and returns a bearer token."""
    global current_token, token_timestamp

    payload = {"Username": USERNAME, "Password": PASSWORD}
    headers = {"Content-Type": "application/json", "ClientID": CLIENT_ID}

    try:
        async with session.post(LOGIN_URL, headers=headers, json=payload, timeout=30) as response:
            if response.status == 200:
                data = await response.json()
                current_token = data.get("token")
                token_timestamp = datetime.now()
                logger.info("Successfully obtained new bearer token")
                return current_token
            else:
                logger.error(f"Authentication failed with status: {response.status}")
                return None
    except Exception as e:
        logger.error(f"Authentication error: {str(e)}")
        return None


async def refresh_token_if_needed(session: aiohttp.ClientSession) -> Optional[str]:
    """Check if token needs refresh and refresh it."""
    global current_token, token_timestamp

    # Quick check without lock - if token is valid, return it immediately
    if current_token and token_timestamp:
        elapsed = (datetime.now() - token_timestamp).total_seconds()
        if elapsed < TOKEN_REFRESH_INTERVAL:
            return current_token

    # Need to refresh - acquire lock
    async with token_lock:
        # Double-check after acquiring lock (another task may have refreshed)
        if current_token and token_timestamp:
            elapsed = (datetime.now() - token_timestamp).total_seconds()
            if elapsed < TOKEN_REFRESH_INTERVAL:
                return current_token

        # Actually need to refresh
        return await get_bearer_token(session)


async def force_token_refresh(session: aiohttp.ClientSession) -> Optional[str]:
    """Force a token refresh."""
    global current_token, token_timestamp

    async with token_lock:
        # Check if another task just refreshed
        if current_token and token_timestamp:
            elapsed = (datetime.now() - token_timestamp).total_seconds()
            if elapsed < 5:  # If refreshed in last 5 seconds, use it
                return current_token

        current_token = None
        token_timestamp = None
        return await get_bearer_token(session)


async def search_vehicle(
    session: aiohttp.ClientSession,
    registration_number: str,
    semaphore: asyncio.Semaphore
) -> Tuple[str, Optional[Dict], str]:
    """Search for a vehicle by registration number."""
    clean_reg = clean_registration_number(registration_number)
    if not clean_reg:
        return registration_number, None, "INVALID_FORMAT"

    async with semaphore:
        token = await refresh_token_if_needed(session)
        if not token:
            return clean_reg, None, "NO_TOKEN"

        payload = {"VehicleRegistrationNumber": clean_reg}
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "ClientID": CLIENT_ID
        }

        for attempt in range(3):
            try:
                async with session.post(
                    SEARCH_URL,
                    headers=headers,
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)
                ) as response:
                    if response.status == 401:
                        # Token expired, force refresh and retry
                        token = await force_token_refresh(session)
                        if token:
                            headers["Authorization"] = f"Bearer {token}"
                            continue
                        return clean_reg, None, "TOKEN_EXPIRED"

                    if response.status == 200:
                        data = await response.json()
                        if data.get("success"):
                            vehicle = data.get("callbackObj", {}).get("Vehicle", {})
                            if vehicle:
                                vehicle_info = {
                                    "VehicleMake": vehicle.get("VehicleMake", ""),
                                    "VehicleModel": vehicle.get("VehicleModel", ""),
                                    "BodyType": vehicle.get("BodyType", ""),
                                    "PassengerCapacity": vehicle.get("passengerCapacity", ""),
                                    "CubicCapacity": vehicle.get("cubicCapacity", "")
                                }
                                return clean_reg, vehicle_info, "SUCCESS"
                            return clean_reg, None, "NO_VEHICLE_DATA"
                        else:
                            errors = data.get("Error", [])
                            error_text = ", ".join([e.get("errorText", "") for e in errors]) if errors else "Unknown"
                            if "token" in error_text.lower() or "expired" in error_text.lower():
                                token = await force_token_refresh(session)
                                if token:
                                    headers["Authorization"] = f"Bearer {token}"
                                    continue
                            return clean_reg, None, error_text
                    else:
                        return clean_reg, None, f"HTTP_{response.status}"

            except asyncio.TimeoutError:
                if attempt < 2:
                    await asyncio.sleep(0.5)
                    continue
                return clean_reg, None, "TIMEOUT"
            except aiohttp.ClientError as e:
                if attempt < 2:
                    await asyncio.sleep(1)
                    continue
                return clean_reg, None, f"CONNECTION_ERROR: {str(e)}"
            except Exception as e:
                return clean_reg, None, str(e)

        return clean_reg, None, "MAX_RETRIES"


def save_to_excel(data: List[Dict], filename: str):
    """Save unique vehicle models to Excel file with retry logic."""
    if data:
        output_df = pd.DataFrame(data)
        output_df = output_df.drop_duplicates()

        # Try to save with retry logic for locked files
        for attempt in range(3):
            try:
                # Use temp file with proper .xlsx extension
                temp_filename = filename.replace('.xlsx', '_temp.xlsx')
                output_df.to_excel(temp_filename, index=False, engine='openpyxl')

                # Try to replace the original file
                try:
                    if os.path.exists(filename):
                        os.remove(filename)
                    os.rename(temp_filename, filename)
                    logger.info(f"Saved {len(output_df)} unique vehicle models to {filename}")
                except PermissionError:
                    # If original is locked, keep the temp file
                    logger.warning(f"Could not replace {filename}, saved to {temp_filename}")
                return
            except PermissionError as e:
                if attempt < 2:
                    logger.warning(f"File locked, retrying in 2 seconds... (attempt {attempt + 1})")
                    import time
                    time.sleep(2)
                else:
                    # Save to alternative filename
                    alt_filename = filename.replace('.xlsx', '_backup.xlsx')
                    output_df.to_excel(alt_filename, index=False, engine='openpyxl')
                    logger.warning(f"Could not save to {filename}, saved to {alt_filename}")
            except Exception as e:
                logger.error(f"Error saving to Excel: {e}")


def load_existing_data() -> Tuple[List[Dict], set]:
    """Load existing data from output file if it exists."""
    all_data = []
    processed_regs = set()

    if os.path.exists(OUTPUT_FILE):
        try:
            df = pd.read_excel(OUTPUT_FILE)
            all_data = df.to_dict('records')
            logger.info(f"Loaded {len(all_data)} existing vehicle records")
        except Exception as e:
            logger.error(f"Error loading existing file: {e}")

    if os.path.exists(PROCESSED_FILE):
        try:
            with open(PROCESSED_FILE, 'r') as f:
                for line in f:
                    cleaned = clean_registration_number(line.strip())
                    if cleaned:
                        processed_regs.add(cleaned)
            logger.info(f"Loaded {len(processed_regs)} processed registration numbers")
        except Exception as e:
            logger.error(f"Error loading processed registrations: {e}")

    return all_data, processed_regs


def batch_save_processed(reg_numbers: List[str]):
    """Batch save processed registration numbers."""
    with open(PROCESSED_FILE, 'a') as f:
        for reg in reg_numbers:
            f.write(f"{reg}\n")


def batch_save_failed(failed_list: List[Tuple[str, str]]):
    """Batch save failed registrations."""
    with open(FAILED_FILE, 'a') as f:
        timestamp = datetime.now().isoformat()
        for reg, reason in failed_list:
            f.write(f"{reg}\t{reason}\t{timestamp}\n")


def generate_audit_summary(total_input, processed_count, success_count, failed_count, unique_models_count, total_time):
    """Generate audit summary report."""
    summary = f"""
================================================================================
                        VEHICLE EXTRACTION AUDIT SUMMARY
================================================================================
Extraction Date/Time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
Total Processing Time: {total_time/60:.1f} minutes

INPUT STATISTICS:
  - Total Registration Numbers in Input File: {total_input}

PROCESSING STATISTICS:
  - Total Processed: {processed_count}
  - Successful Extractions: {success_count}
  - Failed Extractions: {failed_count}
  - Success Rate: {(success_count/processed_count*100) if processed_count > 0 else 0:.2f}%
  - Processing Rate: {processed_count/total_time:.1f} records/second

OUTPUT STATISTICS:
  - Unique Vehicle Models Saved: {unique_models_count}

FILES GENERATED:
  - Vehicle Details: {OUTPUT_FILE}
  - Unique Models: {UNIQUE_MODELS_FILE}
  - Processed Registrations: {PROCESSED_FILE}
  - Failed Registrations: {FAILED_FILE}
  - Audit Log: {AUDIT_LOG_FILE}
================================================================================
"""
    logger.info(summary)
    with open("extraction_summary.txt", 'w') as f:
        f.write(summary)


async def process_batch(
    session: aiohttp.ClientSession,
    batch: List[str],
    semaphore: asyncio.Semaphore
) -> List[Tuple[str, Optional[Dict], str]]:
    """Process a batch of registration numbers concurrently."""
    tasks = [search_vehicle(session, reg, semaphore) for reg in batch]
    return await asyncio.gather(*tasks)


async def main():
    """Main function to extract vehicle details with async processing."""
    start_time = datetime.now()
    logger.info("=" * 60)
    logger.info("STARTING VEHICLE DETAILS EXTRACTION (ASYNC OPTIMIZED)")
    logger.info(f"Using {CONCURRENT_REQUESTS} concurrent requests")
    logger.info("=" * 60)

    # Load input file
    try:
        df = pd.read_excel(INPUT_FILE)
        first_col = df.columns[0]
        raw_registration_numbers = [first_col] + df[first_col].tolist()

        seen = set()
        unique_reg_numbers = []
        invalid_count = 0

        for reg in raw_registration_numbers:
            cleaned = clean_registration_number(reg)
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                unique_reg_numbers.append(cleaned)
            elif not cleaned:
                invalid_count += 1

        registration_numbers = unique_reg_numbers
        total_input = len(registration_numbers)
        logger.info(f"Found {total_input} valid unique registration numbers in input file")
        if invalid_count > 0:
            logger.info(f"Skipped {invalid_count} invalid/empty registration numbers")
    except FileNotFoundError:
        logger.error("Error: RegNo_Premia.xlsx not found.")
        return
    except Exception as e:
        logger.error(f"Error reading Excel file: {e}")
        return

    # Load existing data
    all_vehicle_details, processed_reg_numbers = load_existing_data()

    if processed_reg_numbers:
        logger.info(f"Resuming from previous run. Already processed: {len(processed_reg_numbers)} records.")

    # Filter out already processed
    pending_reg_numbers = [reg for reg in registration_numbers if reg not in processed_reg_numbers]
    total_pending = len(pending_reg_numbers)
    logger.info(f"Pending registration numbers to process: {total_pending}")

    if total_pending == 0:
        logger.info("All registration numbers have been processed.")
        if all_vehicle_details:
            save_to_excel(all_vehicle_details, OUTPUT_FILE)
            save_to_excel(all_vehicle_details, UNIQUE_MODELS_FILE)
        return

    # Create semaphore for rate limiting
    semaphore = asyncio.Semaphore(CONCURRENT_REQUESTS)

    # Create connector with high limits
    connector = aiohttp.TCPConnector(
        limit=CONCURRENT_REQUESTS * 2,
        limit_per_host=CONCURRENT_REQUESTS * 2,
        ttl_dns_cache=300
    )

    processed_count = 0
    success_count = 0
    failed_count = 0

    batch_processed = []
    batch_failed = []
    batch_vehicles = []

    async with aiohttp.ClientSession(connector=connector) as session:
        # Get initial token
        global current_token, token_timestamp
        current_token = await get_bearer_token(session)
        if not current_token:
            logger.error("Failed to authenticate. Exiting.")
            return

        logger.info("Authentication successful. Starting async vehicle search...")

        # Process in batches
        batch_size = CONCURRENT_REQUESTS * 2

        for i in range(0, total_pending, batch_size):
            batch = pending_reg_numbers[i:i + batch_size]
            results = await process_batch(session, batch, semaphore)

            for reg_no, vehicle_data, status in results:
                batch_processed.append(reg_no)
                processed_count += 1

                if vehicle_data:
                    batch_vehicles.append(vehicle_data)
                    success_count += 1
                else:
                    batch_failed.append((reg_no, status))
                    failed_count += 1

            # Save progress every BATCH_SIZE
            if processed_count % BATCH_SIZE == 0 or processed_count >= total_pending:
                # Save processed registrations
                batch_save_processed(batch_processed)
                batch_processed = []

                # Save failed registrations
                if batch_failed:
                    batch_save_failed(batch_failed)
                    batch_failed = []

                # Save vehicle details
                if batch_vehicles:
                    all_vehicle_details.extend(batch_vehicles)
                    batch_vehicles = []
                    save_to_excel(all_vehicle_details, OUTPUT_FILE)

                # Progress update
                elapsed = (datetime.now() - start_time).total_seconds()
                rate = processed_count / elapsed if elapsed > 0 else 0
                eta_seconds = (total_pending - processed_count) / rate if rate > 0 else 0
                eta_minutes = eta_seconds / 60

                progress = (processed_count / total_pending) * 100
                logger.info(
                    f"Progress: {processed_count}/{total_pending} ({progress:.1f}%) | "
                    f"Success: {success_count} | Failed: {failed_count} | "
                    f"Rate: {rate:.1f}/sec | ETA: {eta_minutes:.1f} min"
                )

    # Final batch save
    if batch_processed:
        batch_save_processed(batch_processed)
    if batch_failed:
        batch_save_failed(batch_failed)
    if batch_vehicles:
        all_vehicle_details.extend(batch_vehicles)

    # Final save
    if all_vehicle_details:
        save_to_excel(all_vehicle_details, OUTPUT_FILE)
        save_to_excel(all_vehicle_details, UNIQUE_MODELS_FILE)

    unique_models_count = len(pd.DataFrame(all_vehicle_details).drop_duplicates()) if all_vehicle_details else 0

    # Calculate total time
    total_time = (datetime.now() - start_time).total_seconds()

    generate_audit_summary(total_input, processed_count, success_count, failed_count, unique_models_count, total_time)

    logger.info("=" * 60)
    logger.info("VEHICLE DETAILS EXTRACTION COMPLETE")
    logger.info(f"Total time: {total_time/60:.1f} minutes")
    logger.info("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())


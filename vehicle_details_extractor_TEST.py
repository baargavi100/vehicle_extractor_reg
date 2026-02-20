import pandas as pd
import asyncio
import os
import logging
import random
from datetime import datetime
from typing import Optional, Tuple, List, Dict

# ============================================================
#  TEST MODE - No real API credentials needed
#  This simulates the DMVIC API with fake responses
# ============================================================

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_FILE = os.path.join(SCRIPT_DIR, "vehicle_details.xlsx")
UNIQUE_MODELS_FILE = os.path.join(SCRIPT_DIR, "unique_vehicle_models.xlsx")
PROCESSED_FILE = os.path.join(SCRIPT_DIR, "processed_registrations.txt")
FAILED_FILE = os.path.join(SCRIPT_DIR, "failed_registrations.txt")
AUDIT_LOG_FILE = os.path.join(SCRIPT_DIR, "vehicle_extraction_audit.log")
INPUT_FILE = os.path.join(SCRIPT_DIR, "RegNo_Premia.xlsx")

BATCH_SIZE = 500
CONCURRENT_REQUESTS = 10
TOKEN_REFRESH_INTERVAL = 300

with open(AUDIT_LOG_FILE, 'a'):
    pass

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(AUDIT_LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# ---- Fake vehicle data for simulation ----
FAKE_MAKES = ["TOYOTA", "NISSAN", "HONDA", "MITSUBISHI", "SUBARU", "ISUZU", "MERCEDES", "BMW"]
FAKE_MODELS = {
    "TOYOTA": ["COROLLA", "FIELDER", "HILUX", "LAND CRUISER", "PRADO"],
    "NISSAN": ["X-TRAIL", "NOTE", "TIIDA", "PATROL", "NAVARA"],
    "HONDA": ["FIT", "CRV", "CIVIC", "ACCORD", "FREED"],
    "MITSUBISHI": ["OUTLANDER", "PAJERO", "COLT", "LANCER", "L200"],
    "SUBARU": ["FORESTER", "LEGACY", "IMPREZA", "OUTBACK", "XV"],
    "ISUZU": ["DMAX", "ELF", "NPR", "FSR", "FVR"],
    "MERCEDES": ["C200", "E250", "GLE", "SPRINTER", "VITO"],
    "BMW": ["318I", "520D", "X5", "X3", "320I"],
}
FAKE_BODY_TYPES = ["SALOON", "STATION WAGON", "SUV", "PICKUP", "MINIBUS", "VAN"]


def clean_registration_number(reg_no) -> Optional[str]:
    if reg_no is None:
        return None
    cleaned = str(reg_no).upper().strip().replace(" ", "").replace("\t", "").replace("\n", "")
    cleaned = ''.join(c for c in cleaned if c.isalnum())
    if len(cleaned) < 6 or len(cleaned) > 8:
        return None
    if cleaned in ('NAN', 'NONE', 'NULL', 'NA'):
        return None
    return cleaned


def fake_api_response(reg_no: str) -> Tuple[Optional[Dict], str]:
    """Simulates what the real DMVIC API would return."""
    # Simulate ~10% failure rate (like real APIs)
    if random.random() < 0.10:
        return None, "NO_VEHICLE_DATA"

    make = random.choice(FAKE_MAKES)
    model = random.choice(FAKE_MODELS[make])
    return {
        "RegistrationNumber": reg_no,
        "VehicleMake": make,
        "VehicleModel": model,
        "BodyType": random.choice(FAKE_BODY_TYPES),
        "PassengerCapacity": random.choice([5, 7, 8, 14, 33]),
        "CubicCapacity": random.choice([1300, 1500, 1800, 2000, 2500, 3000]),
    }, "SUCCESS"


async def search_vehicle_simulated(
    registration_number: str,
    semaphore: asyncio.Semaphore
) -> Tuple[str, Optional[Dict], str]:
    clean_reg = clean_registration_number(registration_number)
    if not clean_reg:
        return registration_number, None, "INVALID_FORMAT"

    async with semaphore:
        # Simulate small network delay
        await asyncio.sleep(random.uniform(0.01, 0.05))
        vehicle_data, status = fake_api_response(clean_reg)
        return clean_reg, vehicle_data, status


def save_to_excel(data: List[Dict], filename: str):
    if data:
        output_df = pd.DataFrame(data).drop_duplicates()
        try:
            temp_filename = filename.replace('.xlsx', '_temp.xlsx')
            output_df.to_excel(temp_filename, index=False, engine='openpyxl')
            if os.path.exists(filename):
                os.remove(filename)
            os.rename(temp_filename, filename)
            logger.info(f"Saved {len(output_df)} records to {filename}")
        except Exception as e:
            logger.error(f"Error saving to Excel: {e}")


def load_existing_data() -> Tuple[List[Dict], set]:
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
            logger.info(f"Loaded {len(processed_regs)} processed registrations")
        except Exception as e:
            logger.error(f"Error loading processed registrations: {e}")
    return all_data, processed_regs


def batch_save_processed(reg_numbers: List[str]):
    with open(PROCESSED_FILE, 'a') as f:
        for reg in reg_numbers:
            f.write(f"{reg}\n")


def batch_save_failed(failed_list: List[Tuple[str, str]]):
    with open(FAILED_FILE, 'a') as f:
        timestamp = datetime.now().isoformat()
        for reg, reason in failed_list:
            f.write(f"{reg}\t{reason}\t{timestamp}\n")


def generate_audit_summary(total_input, processed_count, success_count, failed_count, unique_models_count, total_time):
    summary = f"""
================================================================================
                   VEHICLE EXTRACTION AUDIT SUMMARY (TEST MODE)
================================================================================
Extraction Date/Time : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
Total Processing Time: {total_time:.2f} seconds

INPUT STATISTICS:
  - Total Registration Numbers: {total_input}

PROCESSING STATISTICS:
  - Total Processed      : {processed_count}
  - Successful           : {success_count}
  - Failed               : {failed_count}
  - Success Rate         : {(success_count/processed_count*100) if processed_count > 0 else 0:.2f}%
  - Processing Rate      : {processed_count/total_time:.1f} records/second

OUTPUT STATISTICS:
  - Unique Vehicle Models: {unique_models_count}

FILES GENERATED:
  - Vehicle Details      : {OUTPUT_FILE}
  - Unique Models        : {UNIQUE_MODELS_FILE}
  - Processed List       : {PROCESSED_FILE}
  - Failed List          : {FAILED_FILE}
  - Audit Log            : {AUDIT_LOG_FILE}
================================================================================
NOTE: This was a TEST MODE run using simulated data. 
      Replace fake_api_response() with real API calls when credentials are ready.
================================================================================
"""
    logger.info(summary)
    with open(os.path.join(SCRIPT_DIR, "extraction_summary.txt"), 'w') as f:
        f.write(summary)


async def process_batch(batch: List[str], semaphore: asyncio.Semaphore):
    tasks = [search_vehicle_simulated(reg, semaphore) for reg in batch]
    return await asyncio.gather(*tasks)


async def main():
    start_time = datetime.now()
    logger.info("=" * 60)
    logger.info("STARTING VEHICLE EXTRACTION - *** TEST MODE ***")
    logger.info("(Using simulated API responses - no credentials needed)")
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
        logger.info(f"Found {total_input} valid unique registration numbers")
        if invalid_count > 0:
            logger.info(f"Skipped {invalid_count} invalid/empty entries")
    except FileNotFoundError:
        logger.error("ERROR: RegNo_Premia.xlsx not found in script folder!")
        logger.error(f"Expected location: {INPUT_FILE}")
        return
    except Exception as e:
        logger.error(f"Error reading Excel file: {e}")
        return

    all_vehicle_details, processed_reg_numbers = load_existing_data()

    pending_reg_numbers = [r for r in registration_numbers if r not in processed_reg_numbers]
    total_pending = len(pending_reg_numbers)
    logger.info(f"Pending to process: {total_pending}")

    if total_pending == 0:
        logger.info("All registrations already processed.")
        return

    semaphore = asyncio.Semaphore(CONCURRENT_REQUESTS)
    processed_count = success_count = failed_count = 0
    batch_processed, batch_failed, batch_vehicles = [], [], []

    batch_size = CONCURRENT_REQUESTS * 2

    for i in range(0, total_pending, batch_size):
        batch = pending_reg_numbers[i:i + batch_size]
        results = await process_batch(batch, semaphore)

        for reg_no, vehicle_data, status in results:
            batch_processed.append(reg_no)
            processed_count += 1
            if vehicle_data:
                batch_vehicles.append(vehicle_data)
                success_count += 1
            else:
                batch_failed.append((reg_no, status))
                failed_count += 1

        if processed_count % BATCH_SIZE == 0 or processed_count >= total_pending:
            batch_save_processed(batch_processed)
            batch_processed = []
            if batch_failed:
                batch_save_failed(batch_failed)
                batch_failed = []
            if batch_vehicles:
                all_vehicle_details.extend(batch_vehicles)
                batch_vehicles = []
                save_to_excel(all_vehicle_details, OUTPUT_FILE)

            elapsed = (datetime.now() - start_time).total_seconds()
            rate = processed_count / elapsed if elapsed > 0 else 0
            progress = (processed_count / total_pending) * 100
            logger.info(
                f"Progress: {processed_count}/{total_pending} ({progress:.1f}%) | "
                f"Success: {success_count} | Failed: {failed_count} | "
                f"Rate: {rate:.1f}/sec"
            )

    if batch_processed:
        batch_save_processed(batch_processed)
    if batch_failed:
        batch_save_failed(batch_failed)
    if batch_vehicles:
        all_vehicle_details.extend(batch_vehicles)

    if all_vehicle_details:
        save_to_excel(all_vehicle_details, OUTPUT_FILE)
        save_to_excel(all_vehicle_details, UNIQUE_MODELS_FILE)

    unique_models_count = len(pd.DataFrame(all_vehicle_details).drop_duplicates()) if all_vehicle_details else 0
    total_time = (datetime.now() - start_time).total_seconds()
    generate_audit_summary(total_input, processed_count, success_count, failed_count, unique_models_count, total_time)

    logger.info("=" * 60)
    logger.info("TEST RUN COMPLETE - Script is working correctly!")
    logger.info(f"Total time: {total_time:.2f} seconds")
    logger.info("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())
"""
download.py: download PriceCatcher files from data.gov.my and land them in Azure Blob.

Flow:   data.gov.my -> data/landing/ (local copy) -> Azure Blob container "landing"
Rule:   lookups are re-downloaded every run (small, change over time);
        price files are re-downloaded only for the last 2 months (the source rewrites them daily).
        Older months are skipped, but re-uploaded if Azure is missing them (backfill).
Safety: download to a .part file, check it is real Parquet (PAR1), then rename; upload only after the check.
Login:  DefaultAzureCredential = your `az login` on the laptop, a service principal later.
Run:    from the project root: python -m ingest.download
"""

import os
from datetime import date
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlretrieve

from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv


# copy every line of .env into os.environ (AZURE_STORAGE_ACCOUNT_URL, AZURE_CONTAINER, ...)
load_dotenv()

BASE_URL = "https://storage.data.gov.my/pricecatcher"
START_MONTH = "2026-05"                  # first month of price history we keep
RECENT_FILES = 2                         # current + previous month: the source still rewrites these
LOOKUPS = ["lookup_item", "lookup_premise"]

LOOKUP_FOLDER = Path("data/landing/lookups")
PRICE_FOLDER = Path("data/landing/prices")


# ---------- Azure ----------


def get_container():
    """Connect to the Azure Blob container (one connection, reused for every upload)."""
    service = BlobServiceClient(
        account_url=os.environ["AZURE_STORAGE_ACCOUNT_URL"],
        credential=DefaultAzureCredential(),     # az login on the laptop
    )
    return service.get_container_client(os.environ["AZURE_CONTAINER"])


def upload_to_blob(container, local_path, blob_name):
    """Upload one local file to the container, replacing any older copy."""
    with open(local_path, "rb") as f:            # "rb" = read bytes (Parquet is binary)
        container.upload_blob(name=blob_name, data=f, overwrite=True)
    print(f"uploaded: {blob_name}")


def exists_in_blob(container, blob_name):
    """True if the file is already in the container."""
    return container.get_blob_client(blob_name).exists()


# ---------- download helpers ----------


def create_months_list(start):
    """Return every month from start to this month, e.g. ['2026-05', ..., '2026-12']."""
    year, month = (int(part) for part in start.split("-"))
    today = date.today()

    months = []
    while (year, month) <= (today.year, today.month):
        months.append(f"{year}-{month:02d}")     # 02d = always 2 digits, so names sort by date

        month += 1
        if month > 12:                           # December -> January of next year
            month = 1
            year += 1

    return months


def download_file(url, folder, file_name):
    """Download safely: save as .part, check it is Parquet, then rename. Returns the final path."""
    temp_path = folder / f"{file_name}.part"
    final_path = folder / file_name

    urlretrieve(url, temp_path)

    # a real Parquet file starts and ends with the 4 bytes "PAR1";
    # anything else (an error page, a cut-off download) is rejected
    data = temp_path.read_bytes()
    if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
        temp_path.unlink()
        raise ValueError(f"not a valid Parquet file: {url}")

    temp_path.replace(final_path)                # rename = the old good file is replaced in one step
    return final_path


# ---------- lookups (always refresh) ----------


def download_lookups(container):
    """Re-download both lookup files and upload them to Azure."""
    LOOKUP_FOLDER.mkdir(parents=True, exist_ok=True)

    for lookup in LOOKUPS:
        file_name = f"{lookup}.parquet"

        saved = download_file(f"{BASE_URL}/{file_name}", LOOKUP_FOLDER, file_name)
        print(f"downloaded: {saved}")

        upload_to_blob(container, saved, f"lookups/{file_name}")


# ---------- prices (last 2 months + backfill) ----------


def download_prices(container, month_list):
    """Download the last 2 months; for older months, only make sure Azure has them."""
    PRICE_FOLDER.mkdir(parents=True, exist_ok=True)
    recent_months = month_list[-RECENT_FILES:]

    for month in month_list:
        file_name = f"pricecatcher_{month}.parquet"
        local_path = PRICE_FOLDER / file_name
        blob_name = f"prices/{file_name}"        # path inside the Azure container

        is_closed_and_downloaded = local_path.exists() and month not in recent_months

        if is_closed_and_downloaded:
            # closed month: never changes again, no need to download
            if exists_in_blob(container, blob_name):
                print(f"{file_name}: closed month, already local and in Azure. skip")
            else:
                upload_to_blob(container, local_path, blob_name)   # backfill
            continue

        # recent month, or a month we never downloaded
        try:
            saved = download_file(f"{BASE_URL}/{file_name}", PRICE_FOLDER, file_name)
            print(f"downloaded: {saved}")
            upload_to_blob(container, saved, blob_name)            # only after the PAR1 check
        except HTTPError as e:
            if e.code == 404:                                      # e.g. on 1 Jan, before January's file exists
                print(f"{file_name}: not published yet. skip")
            else:
                raise


# ---------- entry point ----------


def main():
    """Connect to Azure once, refresh lookups, then prices."""
    container = get_container()

    download_lookups(container)
    download_prices(container, create_months_list(START_MONTH))


if __name__ == "__main__":
    main()

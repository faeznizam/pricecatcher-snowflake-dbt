# to download from data source


# import dependencies
from urllib.request import urlretrieve
from pathlib import Path 
from datetime import date
from urllib.error import HTTPError 

import os
from dotenv import load_dotenv
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

load_dotenv()

def get_container():
    # connect to Azure container "landing"
    # DefaultAzureCredential uses az login on laptop

    service = BlobServiceClient(
        account_url=os.environ["AZURE_STORAGE_ACCOUNT_URL"],
        credential=DefaultAzureCredential(),
    )

    return service.get_container_client(os.environ["AZURE_CONTAINER"])

def upload_to_blob(container, local_path, blob_name):
    # upload one local file to the container, replacing any older copy

    with open(local_path, "rb") as f:
        container.upload_blob(
            name=blob_name, 
            data=f,
            overwrite=True
            )

    print(f"Uploaded: {blob_name}")


def create_months_list(start):
    # generate list of year-month from start to latest

    year, month = start.split("-")

    year = int(year)
    month = int(month)

    today = date.today()

    months = []

    while (year, month) <= (today.year, today.month):
        months.append(f"{year}-{month:02d}")

        month = month + 1
        # handle transition from dec to jan
        if month > 12:
            month = 1
            year = year + 1
    
    return months




def download_lookups(base_url, container):
    # lookups are small and change over time: always re-download and re-upload

    # create folder
    folder = Path("data/landing/lookups")
    folder.mkdir(parents=True, exist_ok=True)

    files = ["lookup_item", "lookup_premise"]

    for file in files:
        lookup_url = f"{base_url}/{file}.parquet"

        file_name = f"{file}.parquet"

        saved = download_to_temporary_before_rename(lookup_url, folder, file_name)
        print(f"File saved: {saved}")

        # upload only after the PAR1 check passed
        upload_to_blob(container, saved, f"lookups/{file_name}")


def download_prices(base_url, month_list, container):

    # create folder
    folder = Path("data/landing/prices")
    folder.mkdir(parents=True, exist_ok=True)

    for month in month_list:
        url = f"{base_url}/pricecatcher_{month}.parquet"

        file_name = f"pricecatcher_{month}.parquet"
        destination = folder / file_name
        blob_name = f"prices/{file_name}"      # path inside the Azure container

        if destination.exists() and month not in month_list[-2:]:
            # closed month: already downloaded; make sure Azure has it too (backfill)
            if container.get_blob_client(blob_name).exists():
                print(f"{file_name} existed locally and in Azure. skip")
            else:
                upload_to_blob(container, destination, blob_name)
        else:
            try: # handle if the file did not exist yet
                saved = download_to_temporary_before_rename(url, folder, file_name)
                print(f"File saved: {saved}")

                # upload only after the PAR1 check passed
                upload_to_blob(container, saved, blob_name)

            except HTTPError as e:
                if e.code == 404:
                    print(f"{file_name} not published yet. skip")
                else:
                    raise
            


def download_to_temporary_before_rename(url, folder,  file_name):
    # download to temporary to avoid download incomplete file

    temp_file_name = f"{file_name}.part"

    temp_destination = folder / temp_file_name
    final_destination = folder / file_name

    urlretrieve(url, temp_destination)  

    # check if the file is truly parquet file.
    data = temp_destination.read_bytes()
    if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
        temp_destination.unlink()
        raise ValueError(f"Not a valid Parquet file: {url}")

    temp_destination.replace(final_destination)

    return final_destination
    


def main():

    # build url
    base_url = "https://storage.data.gov.my/pricecatcher"

    # one Azure connection, reused for every upload
    container = get_container()

    download_lookups(base_url, container)
    month_list = create_months_list("2026-05")
    download_prices(base_url, month_list, container)


if __name__ == "__main__":
    main()
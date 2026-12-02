# to download from data source


# import dependencies
from urllib.request import urlretrieve
from pathlib import Path 
from datetime import date
from urllib.error import HTTPError 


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




def download_lookups(base_url):

    # create folder
    folder = Path("data/landing/lookups")
    folder.mkdir(parents=True, exist_ok=True)

    files = ["lookup_item", "lookup_premise"]

    for file in files:
        lookup_url = f"{base_url}/{file}.parquet"

        file_name = f"{file}.parquet"

        saved = download_to_temporary_before_rename(lookup_url, folder, file_name)
        
        print(f"File saved: {saved}")


def download_prices(base_url, month_list):

    # create folder
    folder = Path("data/landing/prices")
    folder.mkdir(parents=True, exist_ok=True)

    for month in month_list:
        url = f"{base_url}/pricecatcher_{month}.parquet"

        file_name = f"pricecatcher_{month}.parquet"
        destination = folder / file_name

        if destination.exists() and month not in month_list[-2:]:
            print(f"{file_name} existed. skip")
        else:
            try: # handle if the file did not exist yet
                saved = download_to_temporary_before_rename(url, folder, file_name)
                print(f"File saved: {saved}")
            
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

    download_lookups(base_url)
    month_list = create_months_list("2026-05")
    download_prices(base_url, month_list)


if __name__ == "__main__":
    main()
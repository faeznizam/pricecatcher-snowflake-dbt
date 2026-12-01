# to download data source


# import dependencies
from urllib.request import urlretrieve
from pathlib import Path 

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


def download_prices(base_url):

    # create folder
    folder = Path("data/landing/prices")
    folder.mkdir(parents=True, exist_ok=True)

    months = ["2026-05", "2026-06", "2026-07", "2026-08", "2026-09", "2026-10", "2026-11"]

    for month in months:
        url = f"{base_url}/pricecatcher_{month}.parquet"

        file_name = f"pricecatcher_{month}.parquet"
        destination = folder / file_name

        if destination.exists() and month != months[-1]:
            print(f"{file_name} existed. skip")
        else:
            saved = download_to_temporary_before_rename(url, folder, file_name)
            print(f"File saved: {saved}")


def download_to_temporary_before_rename(url, folder,  file_name):
    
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
    download_prices(base_url)


if __name__ == "__main__":
    main()
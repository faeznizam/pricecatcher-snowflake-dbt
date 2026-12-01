# to download data 

# import dependencies
from urllib.request import urlretrieve
from pathlib import Path 


# build url
months = ["2026-05", "2026-06", "2026-07", "2026-08", "2026-09", "2026-10", "2026-11"]

folder = Path("data/landing/prices")
folder.mkdir(parents=True, exist_ok=True)

for month in months:
    url = f"https://storage.data.gov.my/pricecatcher/pricecatcher_{month}.parquet"

    # create file destination
    

    file_name = f"pricecatcher_{month}.parquet"
    destination = folder / file_name

   

    urlretrieve(url, destination)

    print(f"File saved: {destination}")
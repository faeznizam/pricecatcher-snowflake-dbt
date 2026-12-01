# to download data 

# import dependencies
from urllib.request import urlretrieve
from pathlib import Path 


# build url
month = "2026-11"
url = f"https://storage.data.gov.my/pricecatcher/pricecatcher_{month}.parquet"

# create file destination
folder = Path("data/landing/prices")
folder.mkdir(parents=True, exist_ok=True)

file_name = f"pricecatcher_{month}.parquet"
destination = folder / file_name

urlretrieve(url, destination)

print(f"File saved: {destination}")
import requests
import pandas as pd

url = "https://archive-api.open-meteo.com/v1/archive"

params = {
    "latitude": 48.85,
    "longitude": 2.35,
    "start_date": "2010-01-01",
    "end_date": "2010-12-31",
    "hourly": "temperature_2m,relative_humidity_2m,precipitation,windspeed_10m"
}

response = requests.get(url, params=params)
data = response.json()

df = pd.DataFrame(data["hourly"])
df.to_csv("../weather_2010.csv", index=False)

print(df.head())
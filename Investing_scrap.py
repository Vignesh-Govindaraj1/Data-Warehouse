import requests
import json
from google.cloud import storage
import schedule
import time

# Define the S&P 500 sentiment data URL
url = "https://www.investing.com/indices/sp-500-sentiment"

# Define the Google Cloud Storage bucket name
bucket_name = "your-bucket-name"

# Define the timestamp format
timestamp_format = "%Y-%m-%dT%H:%M:%S"

# Function to fetch sentiment data, parse it, and store it in Google Cloud Storage
def scrape_and_store_data():
    # Send GET request to the S&P 500 sentiment data URL
    response = requests.get(url)

    # Check if the response is successful
    if response.status_code == 200:
        # Extract sentiment data
        data = response.text

        # Parse JSON data
        data = json.loads(data)

        # Extract relevant data points
        sentiment_score = data['sentiment_score']
        sentiment_label = data['sentiment_label']
        timestamp = datetime.datetime.now().strftime(timestamp_format)

        # Store data in Google Cloud Storage
        blob_name = f"sp500_sentiment_data_{timestamp}.json"

        # Initialize Google Cloud Storage client
        storage_client = storage.Client()

        # Create blob in the specified bucket
        blob = storage_client.bucket(bucket_name).blob(blob_name)

        # Encode data as JSON
        data_json = json.dumps({
            "timestamp": timestamp,
            "sentiment_score": sentiment_score,
            "sentiment_label": sentiment_label
        })

        # Set blob content
        blob.upload_from_string(data_json)

        print(f"S&P 500 sentiment data successfully stored in Google Cloud Storage as {blob_name}")

    else:
        print(f"Failed to fetch sentiment data: Status Code: {response.status_code}")

# Schedule the scraping task to run every minute
schedule.every(1).minutes.do(scrape_and_store_data)

# Run the scheduler in a loop
while True:
    schedule.run_pending()
    time.sleep(1)

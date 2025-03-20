import os
import boto3
import json
import time
from supabase import create_client
from dotenv import load_dotenv

load_dotenv()

# Supabase Configuration
SUPABASE_URL = os.getenv('SUPABASE_URL')  
SUPABASE_KEY = os.getenv('SUPABASE_KEY')
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# AWS SQS Configuration
SQS_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/509399609859/InstagramVideoDownloaderQueue"

# Initialize SQS client
sqs_client = boto3.client("sqs")

# Pagination Configuration
BATCH_SIZE = 10  # Number of shortcodes to process per batch
DELAY_BETWEEN_BATCHES = 0.5  # Delay to avoid API rate limits

def fetch_shortcodes_batch(offset: int, max_retries=20):
    """
    Fetches a batch of shortcodes from Supabase where is_fetched = FALSE.
    Uses pagination (offset-based) to prevent memory issues.
    Implements retry logic and timeout settings.
    """
    for attempt in range(max_retries):
        try:
            response = (supabase.table("watched_content")
                       .select("code")
                       .eq("is_fetched", False)
                       .range(offset, offset + BATCH_SIZE - 1)
                       .execute())
            return [item["code"] for item in response.data] if response.data else []
        except Exception as e:
            print(f"Error fetching batch from Supabase (attempt {attempt + 1}/{max_retries}): {str(e)}")
            if attempt < max_retries - 1:
                sleep_time = 2 ** attempt  # Exponential backoff
                print(f"Retrying in {sleep_time} seconds...")
                time.sleep(sleep_time)
            else:
                print("Max retries reached. Moving to next batch.")
                return []

def send_batch_to_sqs(shortcodes, iteration: int):
    """
    Sends a batch of shortcodes to AWS SQS.
    Uses `send_message_batch` for efficiency.
    """
    if not shortcodes:
        return

    # Create a single message with multiple shortcodes
    message_body = {
        "shortcodes": shortcodes,
        "resolution": 720
    }

    try:
        response = sqs_client.send_message(
            QueueUrl=SQS_QUEUE_URL,
            MessageBody=json.dumps(message_body)
        )
        print(f"✅ Sent batch of {len(shortcodes)} shortcodes to SQS. Iteration: {iteration}")
        print(f"MessageId: {response['MessageId']}")
    except Exception as e:
        print(f"❌ Failed to send batch to SQS: {str(e)}")

def process_all_batches():
    """
    Fetches shortcodes in batches and sends them to SQS until all are processed.
    """
    i = 0
    offset = 0
    while True:
        i += 1
        shortcodes = fetch_shortcodes_batch(offset)
        
        if not shortcodes:
            print("No more shortcodes to process.")
            break  # Stop if there are no more records
        
        send_batch_to_sqs(shortcodes, i)

        offset += BATCH_SIZE
        time.sleep(DELAY_BETWEEN_BATCHES)  # Avoid hitting Supabase rate limits

if __name__ == "__main__":
    process_all_batches()

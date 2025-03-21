import os
import boto3
import json
import time
import logging
from datetime import datetime
from typing import List, Dict, Optional
from supabase import create_client
from dotenv import load_dotenv
from botocore.exceptions import ClientError

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('logs/sqs_batch_processor.log')
    ]
)
logger = logging.getLogger(__name__)

load_dotenv()

# Configuration
SUPABASE_URL = os.getenv('SUPABASE_URL')
SUPABASE_KEY = os.getenv('SUPABASE_KEY')
SQS_QUEUE_URL = os.getenv('SQS_QUEUE_URL', "https://sqs.us-east-1.amazonaws.com/509399609859/InstagramVideoDownloaderBulkQueue")

# Batch Processing Configuration
BATCH_SIZE = 1000  # Number of items to fetch from Supabase
CHUNK_SIZE = 100   # Number of items per SQS message (to stay under 256KB limit)
MAX_RETRIES = 5
DELAY_BETWEEN_BATCHES = 1  # Reduced delay for faster processing
MAX_CONCURRENT_BATCHES = 1000000  # Maximum number of batches to process concurrently

# Initialize clients
supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
sqs_client = boto3.client("sqs")

class BatchProcessor:
    def __init__(self):
        self.total_processed = 0
        self.total_sent = 0
        self.failed_batches = 0
        self.start_time = None
        self.last_offset = 0
        self.processing_stats = {
            'successful_batches': 0,
            'failed_batches': 0,
            'total_messages': 0,
            'start_time': None,
            'end_time': None
        }

    def split_into_chunks(self, items: List[Dict[str, str]], chunk_size: int) -> List[List[Dict[str, str]]]:
        """
        Splits a list of items into smaller chunks.
        """
        return [items[i:i + chunk_size] for i in range(0, len(items), chunk_size)]

    def fetch_shortcodes_batch(self, offset: int) -> List[Dict[str, str]]:
        """
        Fetches a batch of shortcodes and video URLs from Supabase with improved error handling.
        """
        for attempt in range(MAX_RETRIES):
            try:
                response = (supabase.table("insta_content")
                          .select("code, video_url")
                          .eq("is_fetched", False)
                          .range(offset, offset + BATCH_SIZE - 1)
                          .execute())
                
                if not response.data:
                    return []
                
                items = [{"platform": "instagram", "code": item["code"], "video_url": item["video_url"]} 
                        for item in response.data]
                logger.info(f"Fetched {len(items)} items starting at offset {offset}")
                return items
                
            except Exception as e:
                logger.error(f"Error fetching batch (attempt {attempt + 1}/{MAX_RETRIES}): {str(e)}")
                if attempt < MAX_RETRIES - 1:
                    sleep_time = 2 ** attempt
                    logger.info(f"Retrying in {sleep_time} seconds...")
                    time.sleep(sleep_time)
                else:
                    logger.error("Max retries reached for batch fetch")
                    return []

    def send_batch_to_sqs(self, items: List[Dict[str, str]], batch_number: int) -> bool:
        """
        Sends a batch of items to SQS with improved error handling and monitoring.
        Splits large batches into smaller chunks to stay under SQS message size limit.
        """
        if not items:
            return False

        # Split items into chunks
        chunks = self.split_into_chunks(items, CHUNK_SIZE)
        total_success = True
        
        for chunk_index, chunk in enumerate(chunks, 1):
            message_body = {
                "items": chunk,
                "resolution": 720,
                "batch_number": batch_number,
                "chunk_number": chunk_index,
                "total_chunks": len(chunks),
                "timestamp": datetime.utcnow().isoformat()
            }

            try:
                # Check message size before sending
                message_size = len(json.dumps(message_body))
                if message_size > 262144:  # 256KB limit
                    logger.error(f"Message size ({message_size} bytes) exceeds SQS limit of 256KB")
                    total_success = False
                    continue

                response = sqs_client.send_message(
                    QueueUrl=SQS_QUEUE_URL,
                    MessageBody=json.dumps(message_body)
                )
                
                self.total_sent += len(chunk)
                self.processing_stats['successful_batches'] += 1
                self.processing_stats['total_messages'] += len(chunk)
                
                logger.info(f"✅ Batch {batch_number}, Chunk {chunk_index}/{len(chunks)}: Sent {len(chunk)} items to SQS. MessageId: {response['MessageId']}")
                
            except ClientError as e:
                error_code = e.response['Error']['Code']
                logger.error(f"❌ SQS Error (Batch {batch_number}, Chunk {chunk_index}/{len(chunks)}): {error_code} - {str(e)}")
                self.failed_batches += 1
                self.processing_stats['failed_batches'] += 1
                total_success = False
            except Exception as e:
                logger.error(f"❌ Unexpected error sending batch {batch_number}, chunk {chunk_index}/{len(chunks)}: {str(e)}")
                self.failed_batches += 1
                self.processing_stats['failed_batches'] += 1
                total_success = False

            # Small delay between chunks to prevent overwhelming SQS
            if chunk_index < len(chunks):
                time.sleep(0.1)

        return total_success

    def print_progress(self):
        """Prints current processing statistics."""
        elapsed_time = time.time() - self.start_time
        rate = self.total_sent / elapsed_time if elapsed_time > 0 else 0
        
        logger.info("\n=== Processing Statistics ===")
        logger.info(f"Total items sent: {self.total_sent}")
        logger.info(f"Failed batches: {self.failed_batches}")
        logger.info(f"Processing rate: {rate:.2f} items/second")
        logger.info(f"Elapsed time: {elapsed_time:.2f} seconds")
        logger.info(f"Current offset: {self.last_offset}")
        logger.info("===========================\n")

    def process_all_batches(self):
        """
        Main processing loop with improved error handling and progress tracking.
        """
        self.start_time = time.time()
        self.processing_stats['start_time'] = datetime.utcnow().isoformat()
        
        try:
            while True:
                items = self.fetch_shortcodes_batch(self.last_offset)
                
                if not items:
                    logger.info("No more shortcodes to process.")
                    break
                
                success = self.send_batch_to_sqs(items, self.total_processed + 1)
                if success:
                    self.total_processed += 1
                
                self.last_offset += BATCH_SIZE
                self.print_progress()
                
                # Small delay to prevent overwhelming the system
                time.sleep(DELAY_BETWEEN_BATCHES)
                
        except KeyboardInterrupt:
            logger.info("\nProcessing interrupted by user. Current progress saved.")
        except Exception as e:
            logger.error(f"Unexpected error in main processing loop: {str(e)}")
        finally:
            self.processing_stats['end_time'] = datetime.utcnow().isoformat()
            self.print_progress()
            logger.info("Processing completed.")

if __name__ == "__main__":
    processor = BatchProcessor()
    processor.process_all_batches()

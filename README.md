# Instagram Video Downloader Bulk AWS Lambda

A high-performance AWS Lambda function that downloads Instagram videos in parallel batches. This project uses AWS Lambda, SQS, S3, and Supabase to efficiently process and store Instagram videos.

## Features

- Parallel video downloading using ThreadPoolExecutor
- Batch processing of multiple shortcodes
- Automatic retry mechanism for failed downloads
- Progress tracking and CloudWatch metrics
- Efficient S3 upload with multipart transfers
- Supabase integration for video metadata storage

## Prerequisites

- Python 3.10+
- AWS Account with appropriate permissions
- Supabase account and database
- Docker (for local testing)

## Environment Variables

Create a `.env` file with the following variables:

```env
SUPABASE_URL=your_supabase_url
SUPABASE_KEY=your_supabase_key
S3_BUCKET=your_s3_bucket_name
MAX_RETRIES=3
DOWNLOAD_TIMEOUT=300
CHUNK_SIZE=1048576
```

## Local Development Setup

1. Clone the repository:
```bash
git clone https://github.com/yourusername/InstagramVideoDownloaderBulk-lambda.git
cd InstagramVideoDownloaderBulk-lambda
```

2. Set up the virtual environment:
```bash
./setup_venv.sh
```

3. Activate the virtual environment:
```bash
source venv/bin/activate
```

4. Install dependencies:
```bash
pip install -r requirements.txt
```

## Docker Setup

1. Build the Docker image:
```bash
docker build -t instagram-video-downloader .
```

2. Run the container locally:
```bash
docker run -p 9000:8080 instagram-video-downloader
```

3. Test the function:
```bash
curl -XPOST "http://localhost:9000/2015-03-31/functions/function/invocations" -d '{
  "Records": [
    {
      "body": "{\"shortcodes\": [\"abc123\", \"def456\"], \"resolution\": 720}"
    }
  ]
}'
```

## AWS Lambda Deployment

1. Create a ZIP file containing the Lambda function and dependencies:
```bash
zip -r function.zip lambda_function.py requirements.txt
```

2. Upload the ZIP file to AWS Lambda through the AWS Console or AWS CLI.

3. Configure the Lambda function:
   - Runtime: Python 3.11
   - Handler: lambda_function.lambda_handler
   - Memory: 1024 MB (recommended)
   - Timeout: 5 minutes
   - Environment variables: Set all required environment variables

4. Set up SQS trigger:
   - Create an SQS queue if not exists
   - Configure the Lambda function to be triggered by the SQS queue
   - Set appropriate batch size (recommended: 10)

## Usage

1. Run the batch processor to send shortcodes to SQS:
```bash
python run_sqs_batches.py
```

2. Monitor the process:
   - Check CloudWatch logs for detailed progress
   - Monitor CloudWatch metrics for performance
   - Check S3 bucket for downloaded videos

## CloudWatch Metrics

The function reports the following metrics:
- `BatchSuccessCount`: Number of successfully processed videos
- `BatchFailureCount`: Number of failed video downloads
- `DownloadTime`: Time taken to download videos
- `UploadTime`: Time taken to upload to S3
- `TotalProcessingTime`: Total processing time per video
- `DownloadSize`: Size of downloaded videos
- `UploadSize`: Size of uploaded videos

## Error Handling

The system includes comprehensive error handling:
- Automatic retries for failed downloads
- Exponential backoff for API requests
- Detailed error logging
- Failed downloads are tracked and reported

## Performance Optimization

- Parallel processing of multiple videos
- Efficient S3 uploads using multipart transfers
- Batch processing to reduce SQS costs
- Configurable batch sizes and delays

## Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add some amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## Acknowledgments

- AWS Lambda team for the Python runtime
- Supabase team for the Python client
- All contributors and maintainers

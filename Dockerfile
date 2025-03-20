# Official AWS Lambda Python 3.10 base image
FROM public.ecr.aws/lambda/python:3.10

# Set working directory to /var/task (default for Lambda)
WORKDIR /var/task

# Copy only the required files into the image
COPY lambda_function.py ./
COPY .env ./
COPY requirements.txt ./

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Specify the Lambda handler (module.function)
CMD ["lambda_function.lambda_handler"]

FROM python:3.11-slim

# Install system dependencies needed for compiling confluent-kafka if necessary
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy requirements and install
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source code
COPY . .

# Expose port for FastAPI API
EXPOSE 8080

CMD ["python", "consumer/consumer_service.py"]

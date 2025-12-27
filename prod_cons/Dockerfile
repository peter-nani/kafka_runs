#Base image for Python environment
FROM python:3.9

# Set working directory
WORKDIR /app

# Copy your Python files
COPY producer.py consumer.py ./

# Install dependencies (replace with your actual requirements)
RUN pip install confluent-kafka

# Entrypoint command: Run both scripts in the background
CMD ["python", "producer.py"] &  # Run producer in background
CMD ["python", "consumer.py"]     # Run consumer in foreground


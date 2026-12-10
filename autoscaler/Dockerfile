FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --timeout 300 --retries 10 -r requirements.txt
COPY autoscaler.py shard_manager.py ./
CMD ["python", "autoscaler.py"]

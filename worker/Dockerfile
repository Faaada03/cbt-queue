FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tasks.py .

CMD ["celery", "-A", "tasks", "worker", "-Q", "celery", "--loglevel=info", "--concurrency=1"]

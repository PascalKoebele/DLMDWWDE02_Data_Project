FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY Kafka_conn.txt .

COPY DB_manager.py .

CMD ["python","-u", "DB_manager.py" ]
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY Kafka_conn.txt .
COPY TCP_conn.txt .

COPY connector_TCP.py .

CMD ["python", "-u", "connector_TCP.py","s","0.0.0.0:12000"]
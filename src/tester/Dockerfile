FROM python:3.12-slim

WORKDIR /app


COPY TCP_conn.txt .

COPY Sensor.py .

ENV SERVER_IP=127.0.0.1
ENV SERVER_PORT=12000

CMD ["sh", "-c", "echo \"${SERVER_IP} \n ${SERVER_PORT}\" > TCP_conn.txt && cat TCP_conn.txt && python -u Sensor.py"]

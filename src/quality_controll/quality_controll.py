import sys
from confluent_kafka import Producer
from confluent_kafka import Consumer
import json
import time
from prometheus_client import start_http_server



def delivery_report(err, msg):
    if err is not None:
        print(f"Fehler: {err}")
    else:
        print(
            f"Nachricht gesendet: "
            f"{msg.topic()} [{msg.partition()}]"
        )



def main():
    
    filename = "Kafka_conn.txt"
    with open(filename, "r") as f:
        try:
            kafka_ip = f.readline().strip()
            kafka_port = int(f.readline())
        except:
            print("data could not be read")

    print(sys.stderr, 'starting Consumer')
    # Verbindung zu Kafka
    config = {
    "bootstrap.servers": f"{kafka_ip}:{kafka_port}",
    "group.id": "Temperature",
    # Verhalten beim erstmaligen Lesen
    "auto.offset.reset": "earliest"
    }

    consumer = Consumer(config)

    # Topic abonnieren
    consumer.subscribe(["ingestion"])

    print(sys.stderr, 'starting Producer')
    config = {
        "bootstrap.servers": f"{kafka_ip}:{kafka_port}",
        "client.id": "quality-controll"
    }
    producer = Producer(config)

    while True:
        try:
           # Auf neue Nachrichten warten
            msg = consumer.poll(1.0)
    
            if msg is None:
                continue
    
            if msg.error():
                print("Kafka-Fehler:", msg.error())
                continue
    
            # Nachricht verarbeiten
            data = json.loads(msg.value().decode("utf-8"))
            if data["ip"] == "":
                data["ip"] = "None"
            elif data["timestamp"] == "":
                data["timestamp"] = time.time()

            if data["value"] == "None" :
                data["value"] = 0
            else:
                data["value"] = int(data["value"])

            print(sys.stderr, 'checked "%s"' % data)
            producer.produce(
                topic="quality-controll",
                key="quality-controll",
                value=json.dumps(data),
                callback=delivery_report
            )
        except:
            break

        

if __name__ == "__main__":
    start_http_server(8500)
    main()
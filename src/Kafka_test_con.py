
from confluent_kafka import Consumer
import json

config = {
    "bootstrap.servers": "localhost:9092",

    # Identifiziert die Consumer-Gruppe
    "group.id": "visualization-service",

    # Verhalten beim erstmaligen Lesen
    "auto.offset.reset": "earliest"
}

consumer = Consumer(config)

# Topic abonnieren
consumer.subscribe(["ingestion"])

print("Consumer gestartet. Warte auf Nachrichten...")

try:
    while True:

        # Auf neue Nachrichten warten
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print("Kafka-Fehler:", msg.error())
            continue

        # Nachricht verarbeiten
        data = json.loads(msg.value().decode("utf-8"))

        print("Nachricht erhalten:")
        print("IP:", data["ip"])
        print("Temperatur:", data["value"])
        print("Timestamp:", data["timestamp"])

except KeyboardInterrupt:
    print("Consumer wird beendet")

finally:
    consumer.close()

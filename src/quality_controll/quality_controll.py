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

def readfile(filename):
    
    with open(filename, "r") as f:
        try:
            ip = f.readline().strip()
            port = int(f.readline())
        except:
            print("data could not be read")
    return ip, port


def main():

    kafka_ip, kafka_port = readfile("Kafka_conn.txt")

    print(sys.stderr, 'starting Consumer')
    # building the configuration for the Kafka consumer
    config = {
    "bootstrap.servers": f"{kafka_ip}:{kafka_port}",
    "group.id": "Temperature",
    # first message to read from the topic, "earliest" means from the beginning, "latest" means only new messages
    "auto.offset.reset": "earliest"
    }
    consumer = Consumer(config)

    # subscribe to the topic "ingestion"
    consumer.subscribe(["ingestion"])


    print(sys.stderr, 'starting Producer')
    # building the configuration for the Kafka producer
    config = {
        "bootstrap.servers": f"{kafka_ip}:{kafka_port}",
        "client.id": "quality-controll"
    }
    producer = Producer(config)

    while True:
        try:
            msg = consumer.poll(1.0)
    
            if msg is None:
                continue
    
            if msg.error():
                print("Kafka-Fehler:", msg.error())
                continue
    
            # checking the message for missing values and replacing them with default values
            data = json.loads(msg.value().decode("utf-8"))
            if data["ip"] == "":
                data["ip"] = "None"
            elif data["timestamp"] == "":
                data["timestamp"] = time.time()

            if data["temperature"] == "None" :
                data["temperature"] = 0
            else:
                data["temperature"] = int(data["temperature"])

            # sending the checked message to the topic "quality-controll"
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
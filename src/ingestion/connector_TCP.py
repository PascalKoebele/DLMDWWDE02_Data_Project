import socket
import sys
from confluent_kafka import Producer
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
    filename = "TCP_conn.txt"
    with open(filename, "r") as f:
        try:
            tcp_ip = f.readline().strip()
            tcp_port = int(f.readline())
        except:
            print("data could not be read")

    filename = "Kafka_conn.txt"
    with open(filename, "r") as f:
        try:
            kafka_ip = f.readline().strip()
            kafka_port = int(f.readline())
        except:
            print("data could not be read")

    # Create a TCP/IP socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_address = (tcp_ip, tcp_port)
    print(sys.stderr, 'starting up on %s port %s' % server_address)
    sock.bind(server_address)
    sock.listen(1)

    # Verbindung zu Kafka
    config = {
        "bootstrap.servers": f"{kafka_ip}:{kafka_port}",
        "client.id": "connector-TCP"
    }
    producer = Producer(config)
    
    while True:
        # Wait for a connection
        print(sys.stderr, 'waiting for a connection')
        connection, client_address = sock.accept()
        try:
            print(sys.stderr, 'connection from', client_address)
            # Receive the data in small chunks and retransmit it
            while True:
                data = connection.recv(16)
                print(sys.stderr, 'received "%s"' % data, 'from', client_address)
                if data:
                    # Nachricht erstellen
                    message = {
                        "ip": client_address,
                        "value": data.decode("utf-8"),
                        "timestamp": time.time()
                    }
        
                    # Nachricht veröffentlichen
                    producer.produce(
                        topic="ingestion",
                        key="connector",
                        value=json.dumps(message),
                        callback=delivery_report
                    )
        
                    # Warten, bis die Nachricht übertragen wurde
                    producer.flush()
                else:
                    print(sys.stderr, 'no more data from', client_address)
                    break
            

        finally:
            # Clean up the connection
            connection.close()
        

if __name__ == "__main__":
    start_http_server(port=8500)
    main()
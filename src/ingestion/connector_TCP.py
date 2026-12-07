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

def readfile(filename):
    
    with open(filename, "r") as f:
        try:
            ip = f.readline().strip()
            port = int(f.readline())
        except:
            print("data could not be read")
    return ip, port

def main():

    tcp_ip, tcp_port = readfile("TCP_conn.txt")
    kafka_ip, kafka_port = readfile("Kafka_conn.txt")

    # Create a TCP/IP socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_address = (tcp_ip, tcp_port)
    print(sys.stderr, 'starting up on %s port %s' % server_address)
    sock.bind(server_address)
    sock.listen(1)

    print(sys.stderr, 'starting Producer')
    # building the configuration for the Kafka producer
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
                    # Create a message with the received data and the current timestamp
                    message = {
                        "ip": client_address,
                        "temperature": data.decode("utf-8"),
                        "timestamp": time.time()
                    }
        
                    # produce the message to the Kafka topic "ingestion"
                    producer.produce(
                        topic="ingestion",
                        key="connector",
                        value=json.dumps(message),
                        callback=delivery_report
                    )
        
                    # Wait for any outstanding messages to be delivered and delivery reports to be received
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
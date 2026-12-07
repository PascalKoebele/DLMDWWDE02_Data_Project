import sys
from confluent_kafka import Consumer
import psycopg2
import time
import json
from sqlalchemy import create_engine, Column, Integer, Float, String, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker
from prometheus_client import start_http_server


print(f"Setting up Database connection...")
while True:
    try:
        # Database connection string
        psycopg2.connect("host=database dbname=tsdb user=tsadmin password=strongpassword123")
        break
    except Exception as e:
        print(f"Database connection failed: {e}. Retrying in 5 seconds...")
        time.sleep(5)

DATABASE_URL = "postgresql+psycopg2://tsadmin:strongpassword123@database:5432/tsdb"
engine = create_engine(DATABASE_URL,pool_pre_ping=True, echo=True)

# ORM-Base-Class
Base = declarative_base()


# Table definition
class Temperature(Base):
    __tablename__ = "temperature"

    id = Column(Integer, primary_key=True, autoincrement=True)
    ip = Column(String(45), nullable=False)
    temperature = Column(Integer, nullable=False)
    timestamp = Column(Integer, nullable=False)


# Create the table in the database if it doesn't exist
Base.metadata.create_all(engine)

# create a session factory
Session = sessionmaker(bind=engine)


# Saving temperature data to the database
def insert_temperature(ip: str, temperature: int, timestamp:int):
    session = Session()

    try:
        entry = Temperature(
            ip=ip,
            temperature=temperature,
            timestamp=timestamp
        )

        session.add(entry)
        session.commit()

    except Exception:
        session.rollback()
        raise

    finally:
        session.close()


# Get all temperature data from the database
def get_temperatures():
    session = Session()

    try:
        return session.query(Temperature).all()
    finally:
        session.close()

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
    
    # subscribe to the topic "aggregation"
    consumer.subscribe(["aggregation"])

    
    print(sys.stderr, 'ready to process messages')

    while True:
        try:
            msg = consumer.poll(1.0)
    
            if msg is None:
                continue
    
            if msg.error():
                print("Kafka-Fehler:", msg.error())
                continue
    
            # Nachricht verarbeiten
            data = json.loads(msg.value().decode("utf-8"))
            insert_temperature(ip=data["ip"], temperature=data["temperature"], timestamp=data["timestamp"])
        except Exception as e:
            print(f"Error: {e}")
            break

        

if __name__ == "__main__":
    start_http_server(port=8500)
    main()
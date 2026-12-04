import sys
from confluent_kafka import Consumer
import json
from sqlalchemy import create_engine, Column, Integer, Float, String, DateTime
from sqlalchemy.orm import declarative_base, sessionmaker
from prometheus_client import start_http_server

# Datenbankverbindung
DATABASE_URL = "postgresql+psycopg2://tsadmin:strongpassword123@database:5432/tsdb"

engine = create_engine(DATABASE_URL, echo=True)

# ORM-Basisklasse
Base = declarative_base()


# Tabellenmodell
class Temperature(Base):
    __tablename__ = "temperature"

    id = Column(Integer, primary_key=True, autoincrement=True)
    ip = Column(String(45), nullable=False)
    temperatur = Column(Integer, nullable=False)
    timestamp = Column(Integer, nullable=False)


# Tabelle erstellen, falls sie nicht existiert
Base.metadata.create_all(engine)

# Session erstellen
Session = sessionmaker(bind=engine)


# Datensatz speichern
def insert_temperature(ip: str, temperatur: int, timestamp:int):
    session = Session()

    try:
        entry = Temperature(
            ip=ip,
            temperatur=temperatur,
            timestamp=timestamp
        )

        session.add(entry)
        session.commit()

    except Exception:
        session.rollback()
        raise

    finally:
        session.close()


# Alle Datensätze abrufen
def get_temperatures():
    session = Session()

    try:
        return session.query(Temperature).all()
    finally:
        session.close()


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
    consumer.subscribe(["aggregation"])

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
            insert_temperature(ip=data["ip"], temperatur=data["value"], timestamp=data["timestamp"])
        except:
            break

        

if __name__ == "__main__":
    start_http_server(port=8500)
    main()
import os
import ssl
import json
import time
import uuid
import random
import logging
import signal
import threading
from kafka import KafkaProducer

logging.basicConfig(level=logging.DEBUG)

eventHubsConnStringEnvVar = "EVENTHUBS_CONNECTION_STRING"
eventHubsBrokerEnvVar = "EVENTHUBS_BROKER"
eventHubsTopicEnvVar = "EVENTHUBS_TOPIC"

producer = None
done = False

def get_auth_config():
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context

def init_producer():
    global producer
    broker_list = [os.getenv(eventHubsBrokerEnvVar)]
    print("connecting to Kafka", broker_list)

    producer = KafkaProducer(
        bootstrap_servers=broker_list,
        security_protocol="SASL_SSL",
        sasl_mechanism="PLAIN",
        sasl_plain_username="$ConnectionString",
        sasl_plain_password=os.getenv(eventHubsConnStringEnvVar),
        ssl_context=get_auth_config(),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: v,
        api_version=(2, 0, 0)
    )

    print("kafka producer created")

def handle_exit(signum, frame):
    global done
    print("exit signalled")
    done = True

class Order:
    def __init__(self, orderID, customerID, amount):
        self.orderID = orderID
        self.customerID = customerID
        self.amount = amount

    def to_json(self):
        return json.dumps({
            "orderID": self.orderID,
            "customerID": self.customerID,
            "amount": self.amount
        }).encode("utf-8")

def producer_loop(topic):
    global done
    while not done:
        rCustID = random.randint(1, 10000)
        rOrderID = str(uuid.uuid4())
        rAmt = random.randint(20, 499)

        rOrder = Order(rOrderID, rCustID, rAmt).to_json()

        future = producer.send(topic, key=rOrderID, value=rOrder)
        record_metadata = future.get(timeout=10)

        print(f"sent message to partition {record_metadata.partition} offset {record_metadata.offset}")
        print(rOrder.decode("utf-8"))

        time.sleep(3)

def main():
    init_producer()

    eventHubsTopic = os.getenv(eventHubsTopicEnvVar)
    print("Event Hubs topic", eventHubsTopic)

    signal.signal(signal.SIGINT, handle_exit)
    signal.signal(signal.SIGTERM, handle_exit)

    thread = threading.Thread(target=producer_loop, args=(eventHubsTopic,))
    thread.start()

    thread.join()
    producer.close()
    print("program closed")

if __name__ == "__main__":
    main()

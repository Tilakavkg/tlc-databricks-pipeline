import os
from dotenv import load_dotenv
from confluent_kafka import Producer

load_dotenv()

conf = {
    "bootstrap.servers": os.environ["CONFLUENT_BOOTSTRAP_SERVERS"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.environ["CONFLUENT_API_KEY"],
    "sasl.password": os.environ["CONFLUENT_API_SECRET"],
}

def report(err, msg):
    if err:
        print("FAILED:", err)
    else:
        print(f"Delivered to {msg.topic()} partition {msg.partition()} offset {msg.offset()}")

p = Producer(conf)
p.produce(os.environ["TOPIC_RAW"], key="test", value='{"hello": "tlc"}', callback=report)
p.flush(15)
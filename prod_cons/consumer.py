
from confluent_kafka import Consumer, KafkaException
import json
#import logging
# Define the Kafka broker addresses (as a list)
brokers = ["192.168.1.148:9093", "192.168.1.148:9092", "192.168.1.148:9094"]
# Consumer configuration (adjust as needed)
consumer_conf = {
    'bootstrap.servers': ','.join(brokers),
    'group.id': 'my-consumer-group',
    'auto.offset.reset': 'earliest',
    # 'key.deserializer': lambda x: x.decode('utf-8'),  # Deserialize keys as strings
    # 'value.deserializer': json.loads,  # Deserialize values as JSON objects
}

# Define the topic to consume from
topic_name = "test_cox_topic"

# Create a Kafka Consumer
consumer = Consumer(consumer_conf)

def consume_messages():
    """Consumes messages from the Kafka topic"""
    try:
        while True:
            msg = consumer.poll(1.0)  # Timeout of 1 second
            if msg is None:
                continue
            elif msg.error():
                print(f"Consumer error: {msg.error()}")
            else:
                key = msg.key() if msg.key() is not None else None
                value = msg.value()
                print(f"Received message: key={key}, value={value}")
    except KeyboardInterrupt:
        consumer.close()

if __name__ == "__main__":
    consumer.subscribe([topic_name])  # Subscribe to the topic
    consume_messages()


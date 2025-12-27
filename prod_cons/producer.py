
from confluent_kafka import Producer
from random import randint
import time
#import logging

# Define the Kafka broker addresses (as a list)
brokers = ["192.168.1.148:9093", "192.168.1.148:9092", "192.168.1.148:9094"]

# Define the topic name
topic_name = "test_cox_topic"

# Producer configuration (adjust as needed)
producer = Producer({
    'bootstrap.servers': ','.join(brokers),
    'client.id': 'random-message-sender',
})

def generate_random_message():
    """Generates a random string to be used as the message payload"""
    return f"This is a random message: {randint(0, 1000)}"

def send_message(message):
    """Sends the given message to the Kafka topic"""
    try:
        producer.poll(0)  # Process outstanding deliveries
        producer.produce(topic=topic_name, value=message.encode('utf-8'))
        producer.poll(1)  # Wait for delivery or flush outstanding messages
    except KeyboardInterrupt:
        producer.flush()  # Flush outstanding messages before exiting

if __name__ == "__main__":
    while True:
        # Generate a random message
        message = generate_random_message()
        # Send the message
        send_message(message)
        print(f"Sent message: {message}")
        time.sleep(5)


__Author__ = 'prasanna kumar'
import time
import json
import logging as logger
import threading
import setting
from confluent_kafka import Producer
from random import randint
from collections import Counter

error_count = Counter()
def init_producer():
    prod_obj = None
    try:
        producer_config = setting.get_kafka_config(producer=1)
        print(producer_config)
        prod_obj = Producer(**producer_config)
        #logger.info('Producer-Configurations({}): {}'.format(setting.ENV, producer_config))
    except Exception as er:
        print('EXCEPTION_prod',er)
        #logger.error('Exception while initializing kafka-producer - skipping with errors: %s' % (str(er)),
                     #exc_info=TRACE)

    def kafka_flush():
        try:
            if len(prod_obj) > 0:
                prod_obj.flush()
        except Exception as err:
            print('EXCEPTION_flush',err)
            #logger.error('Error flushing Kafka Producer - skipping with errors: %s' % (str(err)), exc_info=TRACE)
        threading.Timer(setting.KAFKA_FLUSH_INTERVAL, kafka_flush).start()

    threading.Timer(setting.KAFKA_FLUSH_INTERVAL, kafka_flush).start()

    def poll_loop():
        while True:
            prod_obj.poll(timeout=0.01)

    def get_count():
        while True:
            time.sleep(10)
            total_errors = error_count["errors"]
            print(f"Total number of errors encountered: {total_errors}")
    #threading.Timer(1, get_count).start()

    poll_thread = threading.Thread(target=poll_loop)
    count_thread = threading.Thread(target=get_count)
    poll_thread.start()
    count_thread.start()
    return prod_obj


import traceback
k_producer = init_producer()
def get_count():
    total_errors = error_count["errors"]
    print(f"Total number of errors encountered: {total_errors}")
    return

def publish_to_kafka(producer=None, response=None,ofdma_header=None,category=None,status=False):
    def delivery_callback(err, msg):
        if err:
            error_count["errors"] += 1  # Increment error count
            print(msg.error())
            logger.error('Message Delivery Failed to Internal-Kafka on Topic: {}, Errors: {}'.format(
                msg.topic(), err))
        else:
            print('sucess')
            logger.debug('Message delivered to Internal-Kafka on Topic:{}, Partition: {}'.format(
                msg.topic(), msg.partition()))

    try:
        topic = 'tpas-docsis-541-sched-response'
        #print('+++',response['host'])
        host = response['host']
        producer.produce(topic=topic,
                         key=host,
                         value=json.dumps(response),
                         headers=[('category', category)],
                         callback=delivery_callback)
        if len(producer) >= setting.KAFKA_FLUSH_MESSAGE_COUNT:
            print(len(producer), setting.KAFKA_FLUSH_MESSAGE_COUNT)
            producer.flush(float(setting.FLUSH_TIMEOUT))
    except BufferError:
        logger.error('Producer Queue full! [%d] Messages awaiting delivery' % len(producer))

    except Exception as ex:
        print('EXCEPTION AT PUBLISH',traceback.print_exc())
        #logger.error('Kafka producer Failure - skipping with errors: {}'.format(ex), exc_info=TRACE)

def generate_random_message():
    #time.sleep(1)
    """Generates a random string to be used as the message payload"""
    data = {"cycle_id": 1714647040.5099013, "site_id": "001", "host": "100.132.88.5", "host_name": "WRBHKJHPC02", "device_type": "CCAP", "ofdma_enabled": randint(0, 1000), "firmware": randint(0, 1000), "records": "part12-12", "sub_category": randint(0, 1000), "category": "DOCSIS", "vendor": randint(0, 1000), "model": randint(0, 1000), "pollingSchedule": "15"}
    print(data)
    return data
count=0
for _ in range(1000):
    publish_to_kafka(producer=k_producer, response=generate_random_message())

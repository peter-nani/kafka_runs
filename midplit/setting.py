import os
import json
import config
ENV='DEV'
CONSUMER_GROUP = 'tpashrp-midsplit'
# KAFKA PRODUCER
FLUSH_TIMEOUT = float(os.getenv('FLUSH_TIMEOUT', 5))
KAFKA_FLUSH_MESSAGE_COUNT = int(os.getenv('KAFKA_FLUSH_MESSAGE_COUNT', 9))
KAFKA_FLUSH_INTERVAL = int(os.getenv(key='KAFKA_FLUSH_INTERVAL', default=6))




def get_kafka_config(consumer=0, producer=0):
    if consumer:
        def stats_cb(stats_json_str):
            json.loads(stats_json_str)

        conf = config.get_kafka_map(consumer=1, env=ENV, cons_grp=CONSUMER_GROUP)
        conf['stats_cb'] = stats_cb
        return conf
    elif producer:
        conf = config.get_kafka_map(producer=1, env=ENV)
        return conf

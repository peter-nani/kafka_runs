def get_kafka_map(consumer=0, producer=0, env='DEV', cons_grp=None):
    kafka_brokers = {
        'DEV': '192.168.1.148:9092,'
                '192.168.1.148:9093,'
                '192.168.1.148:9094',
        'QA': '10.62.58.23:9092,'
              '10.62.58.57:9092,'
              '10.62.58.60:9092',
        'PROD': 'catl0plas00198.corp.cox.com:9092,'
                'catl0plas00199.corp.cox.com:9092,'
                'catl0plas00201.corp.cox.com:9092,'
                'catl0plas00202.corp.cox.com:9092,'
                'catl0plas00203.corp.cox.com:9092'
    }

    if consumer:
        return {
            'bootstrap.servers': kafka_brokers[env],
            'statistics.interval.ms': '500000',
            'session.timeout.ms': 6000,
            'auto.offset.reset': 'latest',
            'group.id': cons_grp
        }

    if producer:
        return {
            'bootstrap.servers': kafka_brokers[env],
            'socket.timeout.ms': 300000,
            'queue.buffering.max.ms': 150,
            'queue.buffering.max.messages': 200000,
            'batch.num.messages': 20000,
            'request.timeout.ms': 10000,
            #'retries': 
        }

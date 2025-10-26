import json
import uuid
from confluent_kafka import Producer


producer_config = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(producer_config)
# bootstrap.servers = provides the initial hosts that act as starting point for a kafka
# client to discover full set of alvie servers in the cluster
# producer sent events to this point

def delivery_report(err, msg):
    """ Called once for each message produced to indicate delivery result."""
    if err:
        print('Message delivery failed. Reason: {}'.format(err))
    else:
        print('Message delivered {}'.format(msg.value().decode('utf-8')))
        print(f"Delivered to {msg.topic()} : partition: {msg.partition()} at offset: {msg.offset()}")
# offset is the last number of event sent
order = {
    "order_id": str(uuid.uuid4()),
    "user": "madhav",
    "items": [
        {
            "item_id": str(uuid.uuid4()),
            "name": 'wrap'
        }, {
            "item_id": str(uuid.uuid4()),
            "name": 'pizza'
        }
    ],
    "quantity": 2
}
# we sent this data to consumers
# this is json we need to convert this into bytes
# this will turn into json and encode into bytes
value = json.dumps(order).encode("utf-8")


producer.produce(topic="orders", value=value, callback=delivery_report)
# sends  value to kafka , suppose orders topic doesn't exist then it will create topic.
producer.flush()
# this for running smoothly, forcer flushes all the events before kafka closes

#  docker exec -it 7b95e34fca82 kafka-topics --list --bootstrap-server localhost:9092
# for listing topics

# kafka-console-consumer: use this to consume records from a topic , it reads data from kafka
# topics and outputs it to standard output


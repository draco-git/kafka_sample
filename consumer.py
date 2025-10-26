import json

from confluent_kafka import Consumer

consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    "group.id": "order-tracker",
    # group_id is a unique string that identifies consumer grp this consumer
    # belongs to
    "auto.offset.reset": "earliest",
#     if you dont what is the offset if its reset, then read the earliest
}
consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])
# one consumer can subs to any topics

print("Subscribed and Listening ....... ")

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        # asks broker for nay messages from subs topics
        if msg is None:
            continue
        if msg.error():
            print("Error: {}".format(msg.error()))
            continue

        value = msg.value().decode("utf-8")
        order = json.loads(value)
        print(f"Received order items: {order['items']}")
except KeyboardInterrupt:
    print("Shutting down the consumer")
finally:
    consumer.close()
import json
import uuid
from confluent_kafka import Producer  

producer_config={'bootstrap.servers': 'localhost:9092'}

producer= Producer(producer_config)

def delivery_report(err,msg):
    if err:
        print(f"###:{err}")
    else:
        print(f"success: {msg.value().decode("utf-8")}")
        print(dir(msg))#fields li mwjoudin f msg lkll
        print(f"the topic is {msg.topic()}: partition {msg.partition()}")

order ={
    "order_id": str(uuid.uuid4()),
    "user": "Eya",
    "item": "pizza",
    "quantity": 2
}

value=json.dumps(order).encode("utf-8")#tbdlha string baad tencodiha tbdlha byte


producer.produce(topic="orders", value=value, callback=delivery_report)

producer.flush()#hata ken crusha w fama order tbaath flush makes sure youssel l order heka
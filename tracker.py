import json
from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-tracker", #lgrp taa consumers yaani replicas l nfss tracker mthln tkynnhom instancaes wala copies ml application
    "auto.offset.reset": "earliest" #ken maandkch l offset li chtbda menou ebda mlwl 
}
consumer= Consumer(consumer_config)

consumer.subscribe(["orders"])

print("consumer is subscribed to topic orders")
try: #lloptimisation
    while True:
        msg= consumer.poll(1.0)#asks the broker for new events
        if msg is None:
            continue
        if msg.error():
            print(f"error:{msg.error()}")
            continue
        value = msg.value().decode("utf-8")
        order = json.loads(value)#may kenet encoded bytes w 9blha string json tw nraj3ouha wala python dictionary
        print(f"the order is {order['item']}")#acceder kima dictionnaire
        #yaani mouch kafka tbaath lmsg l consumeers houma li ychoufou fmch msg jdid
except KeyboardInterrupt:
    print("Stopping consumer")
finally:
    consumer.close()#releasing resources related ll consumer
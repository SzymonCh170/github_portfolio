import argparse
import socket
from confluent_kafka import Producer
import random
import json
import numpy as np
from datetime import date, timedelta
import sys
import time

increment_probability = 0.03
transaction_id = 0
transaction_date = date(2024, 2, 20)

def generate_transaction_data():
    global transaction_id, transaction_date
    customers = 170
    N = 170
    integers = np.arange(1, N+1)
    probabilities = np.random.rand(N)
    probabilities /= probabilities.sum()
    if random.random() < increment_probability:
        transaction_date += timedelta(days=1)

    transaction_id += 1 
    customer_id = int(np.random.choice(integers, p=probabilities))
    terminal_id = random.randint(1, 50)
    if random.random() < 0.8:
        amount = float(np.random.uniform(1, 300))
    else:
        amount = float(np.random.uniform(300, 15000))
    transaction_time = int(random.randint(1, 850))

    return {
        "Transaction date": str(transaction_date), 
        "Transaction ID": transaction_id,
        "Customer ID": customer_id,
        "Terminal ID": terminal_id,
        "Transaction amount": amount,
        "Transaction Time": transaction_time
    }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    
    parser.add_argument('topic', type=str, help='Name of Kafka topic to stream')
    parser.add_argument('--speed', type=float, default=1, required=False, help='Speed up time series by a given multiplicative factor')
    
    args = parser.parse_args()
    
    topic = args.topic
    p_key = "Key"

    conf = {'bootstrap.servers': 'localhost:9092', 'client.id': socket.gethostname()}
    producer = Producer(conf)
    
    while True:
        try:
            transactions = generate_transaction_data()
            jresult = json.dumps(transactions)  # Convert dict to JSON string
            producer.produce(topic, key=p_key, value=jresult, callback=acked)
            
            producer.flush()
            
            time.sleep(2 / args.speed)
            
        except Exception as e:
            print(f"An error occurred: {e}")
            sys.exit()

def acked(err, msg):
    if err is not None:
        print(f"Message delivery failed: {msg.value()}: {err}")
    else:
        print(f"Message produced: {msg.value()}")

if __name__ == "__main__":
    main()

from flask import Flask, request, jsonify
import tensorflow as tf
from tensorflow.keras.models import load_model
import numpy as np
import threading
import json
from confluent_kafka import Consumer, KafkaError
import subprocess

app = Flask(__name__)

# Ścieżki do plików
MODEL_PATH = 'C:\\Users\\Dell\\Documents\\Nauka\\SGH\\BIG DATA\\SEM 2\\RTA\\Projekt\\fraud_detection_model.keras'
STREAM_SCRIPT_PATH = 'C:\\Users\\Dell\\Documents\\Nauka\\SGH\\BIG DATA\\SEM 2\\RTA\\Projekt\\Stream124.py'
TEST_DATA_PATH = 'C:\\Users\\Dell\\Documents\\Nauka\\SGH\\BIG DATA\\SEM 2\\RTA\\Projekt\\test_data.json'

# Ładowanie modelu Keras
model = load_model(MODEL_PATH)

# Konfiguracja Kafka
conf = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'fraud_detection_group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['test_topic'])

# Funkcja do przechwytywania danych wyjściowych i zapisywania do pliku
def capture_stream():
    process = subprocess.Popen(['python', STREAM_SCRIPT_PATH, 'test_topic'], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    print("Started capture stream process...")

    with open(TEST_DATA_PATH, 'w') as f:
        while True:
            output = process.stdout.readline()
            if output == '' and process.poll() is not None:
                break
            if output:
                print(f"Raw output: {output.strip()}")  # Debugging line
                try:
                    transaction = json.loads(output.strip())
                    f.write(json.dumps(transaction) + "\n")
                    f.flush()
                    print(f"Captured transaction: {transaction}")  # Debugging line
                except json.JSONDecodeError as e:
                    print(f"JSON decode error: {e} - Output: {output.strip()}")  # Debugging line
                    continue

# Funkcja do odbierania danych z Kafka i przesyłania ich do Flask
def consume_kafka():
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(msg.error())
                break
        transaction = json.loads(msg.value().decode('utf-8'))
        input_data = np.array([
            transaction['Customer ID'],
            transaction['Terminal ID'],
            transaction['Transaction amount'],
            transaction['Transaction Time']
        ]).reshape((1, -1))
        prediction = model.predict(input_data)
        print({
            'transaction': transaction,
            'prediction': prediction.tolist()
        })

# Uruchamianie przechwytywania danych z Kafka w tle
threading.Thread(target=consume_kafka, daemon=True).start()

# Uruchamianie przechwytywania danych wyjściowych w tle
threading.Thread(target=capture_stream, daemon=True).start()

# Endpoint do wykonywania przewidywań
@app.route('/predict', methods=['POST'])
def predict():
    data = request.get_json(force=True)
    input_data = np.array(data).reshape((1, -1))  # Zakładam, że dane będą w odpowiednim formacie
    prediction = model.predict(input_data)
    return jsonify({'prediction': prediction.tolist()})

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True)

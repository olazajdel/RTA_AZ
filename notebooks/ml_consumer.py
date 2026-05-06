from kafka import KafkaConsumer, KafkaProducer
from datetime import datetime
import json, requests

consumer = KafkaConsumer(
    'transactions', 
    bootstrap_servers='broker:9092',
    auto_offset_reset='earliest', 
    group_id='ml-scoring',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

alert_producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

API_URL = "http://localhost:8001/score"

### Zadanie 
for message in consumer:
    tx_data = message.value

    try:
        amount = float(tx_data.get("amount", 0))
        is_electronics = int(tx_data.get("is_electronics", 0))
        timestamp = tx_data.get("timestamp")
        if timestamp:
            try:
                dt = datetime.fromisoformat(timestamp)
                hour = dt.hour
            except Exception:
                hour = 0
        else:
            hour = 0
        tx_per_minute = 5

        features = {
            "amount": amount,
            "hour": hour,
            "is_electronics": is_electronics,
            "tx_per_minute": tx_per_minute
        }

        response = requests.post(API_URL, json=features)
        result = response.json()

        is_fraud = result.get("is_fraud", False)
        probability = result.get("fraud_probability", 0)

        if is_fraud:
            alert_msg = {
                "timestamp": str(datetime.now()),
                "original_tx": tx_data,
                "fraud_probability": probability,
                "status": "ALERT_FRAUD_DETECTED"
            }

            alert_producer.send('alerts', value=alert_msg)

            print("ALERT")
            print(f"Prawdopodobieństwo: {probability}")
            print(f"Transakcja: {tx_data}")

        else:
            print(f"Transakcja bezpieczna: {probability}")

    except Exception as e:
        print(f"Błąd systemu: {e}")

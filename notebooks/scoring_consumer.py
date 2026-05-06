from kafka import KafkaConsumer, KafkaProducer
import json
from datetime import datetime

def score_transaction(tx):
    score = 0

    if tx.get('amount', 0) > 3000:
        score += 3

    if tx.get('category') == 'elektronika' and tx.get('amount', 0) > 1500:
        score += 2

    if datetime.fromisoformat(tx['timestamp']).hour < 6:
        score += 2

    return score


consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

alert_producer = KafkaProducer(
    bootstrap_servers='broker:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

for tx in consumer:
    transaction = tx.value
    score = score_transaction(transaction)

    if score >= 3:
        alert = {"tx_id": transaction.get("tx_id"), "score": score}
        print("ALERT", alert)
        alert_producer.send("alerts", alert)

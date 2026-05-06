from kafka import KafkaConsumer
from collections import Counter, defaultdict
import json

consumer = KafkaConsumer(
    'transactions',
    bootstrap_servers='broker:9092',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

store_counts = Counter()
total_amount = defaultdict(float)
msg_count = 0

for msg in consumer:
    data = msg.value
    store = data.get('store')
    amount = float(data.get('amount', 0))
    store_counts[store] += 1
    total_amount[store] += amount
    msg_count += 1
    
    if msg_count % 10 == 0:
        print("\n Statystyki")
        print(f"{'Sklep':20} {'Liczba':10} {'Suma':10}")
        print("-" * 45)

        for store_name in sorted(store_counts.keys()):
            print(f"{store_name:20} {store_counts[store_name]:10} {total_amount[store_name]:10.2f}")

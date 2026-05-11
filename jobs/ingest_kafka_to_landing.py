from kafka import KafkaConsumer
import json
import time
import os
import argparse
from datetime import datetime
from pathlib import Path

def consume_batch(topics: list, batch_duration_sec: int, output_path: str):
    """
    Consumes from multiple Kafka topics sequentially and writes to landing.
    """
    os.makedirs(output_path, exist_ok=True)

    consumer = KafkaConsumer(
        bootstrap_servers=['localhost:9094'],
        api_version=(0, 10, 2),
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='landing-zone-multi-ingestor',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    consumer.subscribe(topics)
    
    topic_buffers = {topic: [] for topic in topics}
    start_time = time.time()
    
    print(f"[*] Monitoring topics: {topics} for {batch_duration_sec}s...")

    try:
        while time.time() - start_time < batch_duration_sec:
            records = consumer.poll(timeout_ms=1000)
            
            for tp, partition_records in records.items():
                topic_name = tp.topic
                for record in partition_records:
                    topic_buffers[topic_name].append(record.value)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        for topic_name, messages in topic_buffers.items():
            if messages:
                file_name = f"{topic_name}_{timestamp}.json"
                full_path = os.path.join(output_path, file_name)
                
                with open(full_path, 'w', encoding='utf-8') as f:
                    json.dump(messages, f, indent=2)
                print(f"[+] {topic_name}: Wrote {len(messages)} records.")
            else:
                print(f"[!] {topic_name}: No data found in this window.")

    finally:
        consumer.close()

if __name__ == "__main__":
    
    PARENT_DIRECTORY = str(Path(__file__).resolve().parent.parent)

    
    consume_batch(
        topics=["transaction_events"],
        batch_duration_sec=5, 
        output_path=f"{PARENT_DIRECTORY}/opt/spark-data/landing/transaction_events"
    )

    consume_batch(
        topics=["user_events"],
        batch_duration_sec=5, 
        output_path=f"{PARENT_DIRECTORY}/opt/spark-data/landing/user_events"
    )
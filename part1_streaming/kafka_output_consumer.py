import json
from kafka import KafkaConsumer

topic_name = "athlete_enriched_agg_golubchyk"

consumer = KafkaConsumer(
    topic_name,
    bootstrap_servers=["127.0.0.1:9092"],
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="fp_output_viewer_golubchyk",
)

print(f"Зчитування повідомлень із топіку '{topic_name}'...\n")
try:
    for idx, msg in enumerate(consumer, start=1):
        print(json.dumps(msg.value, ensure_ascii=False))
        if idx >= 20:
            break
finally:
    consumer.close()

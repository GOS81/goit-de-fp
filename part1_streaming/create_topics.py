from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

admin = KafkaAdminClient(bootstrap_servers=["127.0.0.1:9092"], client_id="fp_admin")

topics = [
    NewTopic(name="athlete_event_results", num_partitions=2, replication_factor=1),
    NewTopic(
        name="athlete_enriched_agg_golubchyk", num_partitions=2, replication_factor=1
    ),
]

for topic in topics:
    try:
        admin.create_topics(new_topics=[topic], validate_only=False)
        print(f"Топік '{topic.name}' створено.")
    except TopicAlreadyExistsError:
        print(f"Топік '{topic.name}' уже існує.")

admin.close()

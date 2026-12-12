import string
from collections import defaultdict
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    "sentences",
    bootstrap_servers=["localhost:29092", "localhost:39092", "localhost:49092"],
    auto_offset_reset="earliest",
    group_id="word-count-group",
    value_deserializer=lambda v: v.decode("utf-8")
)

producer = KafkaProducer(
    bootstrap_servers=["localhost:29092", "localhost:39092", "localhost:49092"],
    value_serializer=lambda v: v.encode("utf-8")
)

word_counts = defaultdict(int)
print("Word Count Application Started")
print("Waiting for messages...")

for message in consumer:
    text = message.value.lower().translate(str.maketrans("", "", string.punctuation))
    words = text.split()
    for word in words:
        word_counts[word] += 1
        output = f"{word}: {word_counts[word]}"
        print(output)
        producer.send("word-counts", value=output)
    producer.flush()

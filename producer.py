from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092"
)

messages = [
    "This is to test if the producer is sending the message to the consumer or not",
    "Hellooo"
]

for message in messages:
    producer.send(
        "college-topic",
        message.encode("utf-8")
    )
    print("Sent:", message)

producer.flush()
print("All messages sent successfully!")
producer.close()

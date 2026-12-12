from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:29092", "localhost:39092", "localhost:49092"],
    value_serializer=lambda v: v.encode("utf-8")
)

print("Word Count Producer Started")
print("Enter a sentence. Type exit to stop.")

while True:
    sentence = input("Enter message: ")
    if sentence.strip().lower() == "exit":
        break
    producer.send("sentences", value=sentence)
    producer.flush()
    print("Message sent to Kafka!")

producer.close()

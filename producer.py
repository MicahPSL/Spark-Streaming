
import csv
import json
import time
import subprocess
from pathlib import Path


CSV_FILE = Path(__file__).parent / "data" / "transactions.csv"

KAFKA_TOPIC = "transactions"
STREAM_DELAY = 1


def main():

    # Start the Kafka producer already installed in Docker
    producer = subprocess.Popen(
        [
            "docker", "exec", "-i", "kafka",
            "kafka-console-producer",
            "--bootstrap-server", "localhost:9092",
            "--topic", KAFKA_TOPIC,
            "--producer-property", "acks=all"
        ],
        stdin=subprocess.PIPE,
        text=True,
        encoding="utf-8"
    )

    try:
        # Read transactions from CSV
        with open(
            CSV_FILE,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:

            reader = csv.DictReader(file)

            for transaction in reader:

                # Convert transaction to JSON
                message = json.dumps(transaction)

                # Send message to Kafka
                producer.stdin.write(message + "\n")
                producer.stdin.flush()

                print(f"Sending: {message}")

                # Simulate real-time transactions
                time.sleep(STREAM_DELAY)

        print("Finished reading transactions.")

    except KeyboardInterrupt:
        print("Producer stopped.")

    finally:
        producer.stdin.close()
        producer.wait()

        if producer.returncode != 0:
            print("Kafka producer exited with an error.")


if __name__ == "__main__":
    main()

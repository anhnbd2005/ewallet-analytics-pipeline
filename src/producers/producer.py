import os
import json
import time
import random
import uuid
from datetime import datetime, timedelta
from kafka import KafkaProducer

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "wallet-transactions")

START_DATE = os.getenv("START_DATE", "2026-05-01 00:00:00")
END_DATE = os.getenv("END_DATE", "2026-06-01 23:59:59")

SEND_INTERVAL_SECONDS = float(os.getenv("SEND_INTERVAL_SECONDS", "0.05"))
INVALID_RECORD_RATE = float(os.getenv("INVALID_RECORD_RATE", "0.10"))

MIN_MESSAGES_PER_RUN = int(os.getenv("MIN_MESSAGES_PER_RUN", "30"))
MAX_MESSAGES_PER_RUN = int(os.getenv("MAX_MESSAGES_PER_RUN", "60"))

MAX_MESSAGES = int(os.getenv(
    "MAX_MESSAGES",
    str(random.randint(MIN_MESSAGES_PER_RUN, MAX_MESSAGES_PER_RUN))
))

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
    value_serializer=lambda x: json.dumps(x).encode("utf-8")
)

topic_name = KAFKA_TOPIC

print("Bat dau gia lap du lieu giao dich vi dien tu theo dinh dang mau...")
print("Nhan Ctrl+C de dung.\n")

transaction_types = ["withdraw", "payment", "transfer", "topup"]
statuses = ["success", "failed", "pending"]
wallet_ids = [f"W{str(i).zfill(3)}" for i in range(1, 21)]


def generate_random_date():
    start_date = datetime.strptime(START_DATE, "%Y-%m-%d %H:%M:%S")
    end_date = datetime.strptime(END_DATE, "%Y-%m-%d %H:%M:%S")
    random_date = start_date + timedelta(
        seconds=random.randint(0, int((end_date - start_date).total_seconds()))
    )
    return random_date.strftime("%Y-%m-%d %H:%M:%S")


def inject_quality_issue(transaction: dict) -> tuple[dict, str | None]:
    if random.random() >= INVALID_RECORD_RATE:
        return transaction, None

    issue = random.choice([
        "missing_wallet_id",
        "missing_amount",
        "negative_amount",
        "invalid_status",
        "invalid_transaction_type",
        "invalid_created_at",
        "missing_ingested_at",
    ])

    if issue == "missing_wallet_id":
        transaction.pop("wallet_id", None)
    elif issue == "missing_amount":
        transaction.pop("amount", None)
    elif issue == "negative_amount":
        transaction["amount"] = -abs(transaction["amount"])
    elif issue == "invalid_status":
        transaction["status"] = "unknown"
    elif issue == "invalid_transaction_type":
        transaction["transaction_type"] = "refund_unknown"
    elif issue == "invalid_created_at":
        transaction["created_at"] = "not-a-date"
    elif issue == "missing_ingested_at":
        transaction.pop("ingested_at", None)

    return transaction, issue


sent_count = 0

try:
    while True:
        if MAX_MESSAGES > 0 and sent_count >= MAX_MESSAGES:
            print(f"Da gui du {MAX_MESSAGES} giao dich. Producer ket thuc.")
            break

        current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        transaction_data = {
            "transaction_id": f"TX-{uuid.uuid4().hex[:12].upper()}",
            "wallet_id": random.choice(wallet_ids),
            "transaction_type": random.choice(transaction_types),
            "amount": round(random.uniform(50000.0, 5000000.0), 2),
            "status": random.choice(statuses),
            "created_at": generate_random_date(),
            "ingested_at": current_time
        }

        transaction_data, simulated_issue = inject_quality_issue(transaction_data)

        if simulated_issue:
            print(f"[SIMULATED_ERROR={simulated_issue}] {transaction_data}")

        producer.send(topic_name, value=transaction_data)
        print("Da gui:", json.dumps(transaction_data, ensure_ascii=False))

        sent_count += 1
        time.sleep(SEND_INTERVAL_SECONDS)

except KeyboardInterrupt:
    print("\nDa dung producer an toan.")
finally:
    producer.flush()
    producer.close()

#!/usr/bin/env python3
"""Kafka Connect S3 Sink - Stream Kafka messages to S3 with batching."""
import json
import gzip
import signal
from datetime import datetime
from dataclasses import dataclass, field
from io import BytesIO
from confluent_kafka import Consumer, KafkaError
import boto3

@dataclass
class S3SinkConfig:
    bootstrap_servers: str = "localhost:9092"
    group_id: str = "s3-sink"
    topics: list[str] = field(default_factory=lambda: ["events"])
    s3_bucket: str = "my-bucket"
    s3_prefix: str = "kafka-data"
    batch_size: int = 1000
    flush_interval_seconds: int = 60
    compression: bool = True

class KafkaS3Sink:
    def __init__(self, config: S3SinkConfig):
        self.config = config
        self.running = True
        self.buffer: list[dict] = []
        self.last_flush = datetime.now()

        self.consumer = Consumer({
            'bootstrap.servers': config.bootstrap_servers,
            'group.id': config.group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': False
        })

        self.s3 = boto3.client('s3')

        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    def _shutdown(self, *args):
        print("\nShutting down...")
        self.running = False

    def _should_flush(self) -> bool:
        if len(self.buffer) >= self.config.batch_size:
            return True
        elapsed = (datetime.now() - self.last_flush).seconds
        if elapsed >= self.config.flush_interval_seconds and self.buffer:
            return True
        return False

    def _generate_s3_key(self, topic: str) -> str:
        now = datetime.utcnow()
        partition = now.strftime("%Y/%m/%d/%H")
        timestamp = now.strftime("%Y%m%d_%H%M%S_%f")
        ext = "json.gz" if self.config.compression else "json"
        return f"{self.config.s3_prefix}/{topic}/{partition}/{timestamp}.{ext}"

    def _flush_to_s3(self, topic: str):
        if not self.buffer:
            return

        # Prepare data
        data = "\n".join(json.dumps(msg) for msg in self.buffer)

        if self.config.compression:
            buffer = BytesIO()
            with gzip.GzipFile(fileobj=buffer, mode='wb') as gz:
                gz.write(data.encode('utf-8'))
            body = buffer.getvalue()
            content_type = "application/gzip"
        else:
            body = data.encode('utf-8')
            content_type = "application/json"

        # Upload to S3
        key = self._generate_s3_key(topic)
        self.s3.put_object(
            Bucket=self.config.s3_bucket,
            Key=key,
            Body=body,
            ContentType=content_type
        )

        print(f"Flushed {len(self.buffer)} messages to s3://{self.config.s3_bucket}/{key}")
        self.buffer.clear()
        self.last_flush = datetime.now()

    def run(self):
        self.consumer.subscribe(self.config.topics)
        print(f"Sinking topics {self.config.topics} to s3://{self.config.s3_bucket}/{self.config.s3_prefix}/")

        current_topic = None
        total_messages = 0

        while self.running:
            msg = self.consumer.poll(1.0)

            if msg is None:
                if self._should_flush():
                    self._flush_to_s3(current_topic or "unknown")
                    self.consumer.commit(asynchronous=False)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Error: {msg.error()}")
                continue

            try:
                data = json.loads(msg.value().decode('utf-8'))
                data['_kafka_meta'] = {
                    'topic': msg.topic(),
                    'partition': msg.partition(),
                    'offset': msg.offset(),
                    'timestamp': msg.timestamp()[1]
                }
                self.buffer.append(data)
                current_topic = msg.topic()
                total_messages += 1

                if self._should_flush():
                    self._flush_to_s3(current_topic)
                    self.consumer.commit(asynchronous=False)

            except Exception as e:
                print(f"Error processing message: {e}")

        # Final flush
        if self.buffer:
            self._flush_to_s3(current_topic or "unknown")
            self.consumer.commit(asynchronous=False)

        print(f"\nTotal messages processed: {total_messages}")
        self.consumer.close()


def main():
    config = S3SinkConfig(
        topics=["events", "logs"],
        s3_bucket="my-data-lake",
        s3_prefix="raw/kafka",
        batch_size=500,
        flush_interval_seconds=30
    )

    sink = KafkaS3Sink(config)
    sink.run()


if __name__ == "__main__":
    main()

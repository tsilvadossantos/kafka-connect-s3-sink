# Kafka Connect S3 Sink

Stream Kafka messages to S3 with batching and compression.

## Quick Start

```bash
pip install -r requirements.txt
export AWS_ACCESS_KEY_ID=xxx
export AWS_SECRET_ACCESS_KEY=xxx
python main.py
```

## Features

- Batch uploads (size or time-based)
- Gzip compression
- Partitioned S3 paths (year/month/day/hour)
- Kafka metadata preservation
- At-least-once delivery

## Config

| Option | Description |
|--------|-------------|
| `topics` | Source topics |
| `s3_bucket` | Destination bucket |
| `s3_prefix` | Key prefix |
| `batch_size` | Messages per file |
| `flush_interval_seconds` | Max time before flush |
| `compression` | Enable gzip |

## S3 Path Format

```
s3://bucket/prefix/topic/YYYY/MM/DD/HH/timestamp.json.gz
```

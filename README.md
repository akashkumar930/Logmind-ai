# LogMind AI

Milestone 1: log generator -> Kafka -> Spark Structured Streaming -> bronze Delta table.

## Requirements
Docker, Python 3.11, Java 17. On Windows, run everything inside WSL2.

## Run (from this folder)
    python -m venv .venv && source .venv/bin/activate
    pip install -r requirements.txt
    docker compose up -d

Terminal 1:  python generator/producer.py
Terminal 2:  python streaming/bronze.py     (first run downloads Spark packages)
Terminal 3:  python streaming/check_bronze.py

Inject a failure: stop the producer, then
    python generator/producer.py --fail payment

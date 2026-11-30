import time

import typer
from confluent_kafka import OFFSET_BEGINNING, Consumer, Producer, TopicPartition
from loguru import logger
from prometheus_client import start_http_server
from psycopg_pool import ConnectionPool

from payments_pipeline.config import get_settings
from payments_pipeline.consumer import PaymentConsumer
from payments_pipeline.kafka import (
    KafkaDeadLetterPublisher,
    consumer_config,
    create_topics,
    producer_config,
)
from payments_pipeline.logging import setup_logging
from payments_pipeline.processor import EventProcessor
from payments_pipeline.producer import produce_events
from payments_pipeline.repository import PostgresPaymentRepository

app = typer.Typer(help="Payment events pipeline: Kafka → idempotent consumer → PostgreSQL.")


@app.callback()
def main() -> None:
    settings = get_settings()
    setup_logging(settings.log_level, settings.log_json)


@app.command("init-topics")
def init_topics() -> None:
    """Create the payments topic and its DLQ (idempotent)."""
    create_topics(get_settings())


@app.command()
def produce(
    count: int = typer.Option(1000, help="Number of messages; 0 = run until stopped"),
    per_second: float = typer.Option(50, help="Rate limit; 0 = as fast as possible"),
    duplicate_rate: float = typer.Option(0.05, help="Share of re-sent events (same event_id)"),
    poison_rate: float = typer.Option(0.01, help="Share of invalid messages"),
) -> None:
    """Publish fake payment events."""
    settings = get_settings()
    produce_events(
        Producer(producer_config(settings)),
        settings.topic_payments,
        count,
        per_second,
        duplicate_rate,
        poison_rate,
    )


@app.command()
def consume() -> None:
    """Run the consumer and expose Prometheus metrics."""
    settings = get_settings()
    start_http_server(settings.metrics_port)
    logger.info("metrics exposed", port=settings.metrics_port)

    with ConnectionPool(settings.database_url, min_size=1, max_size=4, timeout=5) as pool:
        processor = EventProcessor(
            PostgresPaymentRepository(pool),
            KafkaDeadLetterPublisher(Producer(producer_config(settings)), settings.topic_dlq),
            max_retries=settings.max_retries,
            backoff_seconds=settings.retry_backoff_seconds,
        )
        PaymentConsumer(
            Consumer(consumer_config(settings)), processor, settings.topic_payments
        ).run()


@app.command()
def prune(
    every_seconds: int = typer.Option(0, help="Repeat every N seconds; 0 = run once"),
) -> None:
    """Delete stored payments older than PIPELINE_PRUNE_AFTER_DAYS (demo database)."""
    settings = get_settings()
    with ConnectionPool(settings.database_url, min_size=1, max_size=1, timeout=10) as pool:
        repository = PostgresPaymentRepository(pool)
        while True:
            deleted = repository.prune(settings.prune_after_days)
            logger.info("pruned", deleted=deleted, older_than_days=settings.prune_after_days)
            if every_seconds <= 0:
                return
            time.sleep(every_seconds)


@app.command("replay-dlq")
def replay_dlq(
    limit: int = typer.Option(100, help="Maximum messages to replay"),
    idle_seconds: float = typer.Option(5, help="Stop after this long without messages"),
) -> None:
    """Send DLQ messages back to the main topic (after the root cause is fixed).

    Only messages already in the DLQ when the replay starts are replayed: if one fails
    again it lands back in the DLQ, and must not be picked up by this same run (loop).
    """
    settings = get_settings()
    topic = settings.topic_dlq
    consumer = Consumer(consumer_config(settings, group_id=f"{settings.consumer_group}-dlq-replay"))
    producer = Producer(producer_config(settings))

    partitions = [
        TopicPartition(topic, p) for p in consumer.list_topics(topic, 10).topics[topic].partitions
    ]
    end_offsets = {
        tp.partition: consumer.get_watermark_offsets(tp, timeout=10)[1] for tp in partitions
    }
    start = [
        TopicPartition(topic, tp.partition, tp.offset if tp.offset >= 0 else OFFSET_BEGINNING)
        for tp in consumer.committed(partitions, 10)
    ]
    pending = {
        tp.partition
        for tp in start
        if tp.offset == OFFSET_BEGINNING or tp.offset < end_offsets[tp.partition]
    }
    consumer.assign(start)

    replayed, last_seen = 0, time.monotonic()
    try:
        while pending and replayed < limit and time.monotonic() - last_seen < idle_seconds:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            last_seen = time.monotonic()
            partition, offset = msg.partition(), msg.offset()
            assert partition is not None and offset is not None
            if offset >= end_offsets[partition]:
                pending.discard(partition)  # reached what was there at start
                continue
            if offset == end_offsets[partition] - 1:
                pending.discard(partition)
            producer.produce(settings.topic_payments, key=msg.key(), value=msg.value())
            if producer.flush(10) > 0:
                raise typer.Exit(code=1)  # not delivered: keep it in the DLQ
            consumer.commit(message=msg, asynchronous=False)
            replayed += 1
    finally:
        consumer.close()
    logger.info("dlq replay finished", replayed=replayed)


if __name__ == "__main__":
    app()

"""The package README's Python block, kept where the README test finds it and mypy checks it."""

# snippet:kafka-usage begin
import snodra
from snodra_kafka import KafkaConfig, KafkaEventStore


async def serve(store: snodra.MessageStore) -> None:
    settings = snodra.Settings.from_env(service_name="orders-service")
    events = KafkaEventStore(KafkaConfig.from_env())
    try:
        # The message store keeps the outbox, the processed-event markers and the dead letters;
        # the event store is the Kafka log the relay publishes to and the processors read.
        app = snodra.App(settings, store=store, event_store=events)
        await app.run()
    finally:
        await events.close()


# snippet:kafka-usage end

"""The package README's Python block, kept where the README test finds it and mypy checks it."""

# snippet:rabbitmq-usage begin
import snodra
from snodra_rabbitmq import RabbitMQConfig, RabbitMQEventStore


async def serve(store: snodra.MessageStore) -> None:
    settings = snodra.Settings.from_env(service_name="orders-service")
    events = RabbitMQEventStore(RabbitMQConfig.from_env())
    try:
        # The message store keeps the outbox, the processed-event markers and the dead letters;
        # the event store is the super stream the relay publishes to and the processors read.
        app = snodra.App(settings, store=store, event_store=events)
        await app.run()
    finally:
        await events.close()


# snippet:rabbitmq-usage end

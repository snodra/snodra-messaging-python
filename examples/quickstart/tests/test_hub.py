"""The README's in-process hub snippet, run by pytest.

Two apps of one test, a hub of their own on loopback and a query between them: no broker, no container.
"""

# snippet:hub begin
from dataclasses import dataclass

from snodra import App, Settings, message_type
from snodra.testing import InProcessHub


@message_type("orders.Note")
@dataclass
class Note:
    text: str


async def test_a_note_reaches_the_other_service() -> None:
    async with InProcessHub() as hub:
        service = App(Settings(service_name="audit", hub_address=(hub.address,)))
        caller = App(Settings(service_name="api", hub_address=(hub.address,)))

        @service.query_handler
        async def echo(note: Note) -> Note:
            return note

        async with service, caller:
            await caller.ready(5)
            assert await caller.queries.send(Note("hello"), Note) == Note("hello")
            assert hub.registered() == sorted([caller.instance_id, service.instance_id])


# snippet:hub end

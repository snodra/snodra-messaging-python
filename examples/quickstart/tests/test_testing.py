"""The README's testing snippet, run by pytest."""

# snippet:testing begin
from dataclasses import dataclass

from snodra import App, message_type
from snodra.testing import InMemory


@message_type("orders.Note")
@dataclass
class Note:
    text: str


async def test_a_note_is_handled() -> None:
    def register(app: App) -> None:
        @app.event_handler
        async def on_note(note: Note) -> None:
            pass

    async with InMemory("audit", register=register) as memory:
        event_id = await memory.publish(Note("hello"))
        await memory.await_processed(event_id)


# snippet:testing end

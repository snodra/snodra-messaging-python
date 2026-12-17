import dataclasses
import datetime as dt
import enum
import json
import sys
import types
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any, Optional

import pytest
import snodra
from snodra._codec import JsonCodec
from snodra._contracts import Document, payload_document, response_document
from snodra._messages import schema_override, type_version
from snodra._schema import canonical, check_limits, schema_of, subscription_schema_of

DIALECT = '"$schema":"https://json-schema.org/draft/2020-12/schema"'


def canon(text: str) -> str:
    return canonical(text)


@dataclasses.dataclass
class Address:
    street: str
    city: str
    zip: str | None


@snodra.message_type("fixtures.PlaceOrder", version=2)
@dataclasses.dataclass
class PlaceOrder:
    order_id: str
    quantity: int
    price: float
    tags: list[str]
    attributes: dict[str, str]
    placed_at: dt.datetime
    address: Address
    extra: snodra.RawJson
    note: str | None
    express: bool = False


@snodra.message_type("fixtures.OrderPlaced")
@dataclasses.dataclass
class OrderPlaced:
    order_id: str


@dataclasses.dataclass
class Summary:
    total: int


@snodra.message_type("fixtures.Row", version=4)
@dataclasses.dataclass
class Row:
    n: int


@dataclasses.dataclass
class Moved:
    account: int
    delta: int


@snodra.message_type("fixtures.Cancel")
@dataclasses.dataclass
class Cancel:
    pass


@snodra.message_type("fixtures.GetSummary")
@dataclasses.dataclass
class GetSummary:
    pass


@snodra.message_type("fixtures.Export", version=3)
@dataclasses.dataclass
class Export:
    pass


@snodra.message_type("fixtures.Watch")
@dataclasses.dataclass
class Watch:
    pass


GOLDEN = (
    f'{{{DIALECT},"title":"fixtures.PlaceOrder","type":"object",'
    '"properties":{"orderId":{"type":"string"},"quantity":{"type":"integer"},"price":{"type":"number"},'
    '"express":{"type":"boolean"},"note":{"anyOf":[{"type":"string"},{"type":"null"}]},'
    '"tags":{"type":"array","items":{"type":"string"}},'
    '"attributes":{"type":"object","additionalProperties":{"type":"string"}},'
    '"placedAt":{"type":"string","format":"date-time"},'
    '"address":{"type":"object","properties":{"street":{"type":"string"},"city":{"type":"string"},'
    '"zip":{"anyOf":[{"type":"string"},{"type":"null"}]}},"required":["city","street"]},'
    '"extra":{}},'
    '"required":["address","attributes","extra","orderId","placedAt","price","quantity","tags"]}'
)


def keys(document: Document) -> dict[str, Any]:
    parsed: dict[str, Any] = json.loads(document.schema)
    return parsed


def test_the_golden_fixture_generates_the_golden_document() -> None:
    document = payload_document(PlaceOrder)
    assert document.version == 2
    assert not document.override
    assert canon(document.schema.decode()) == canon(GOLDEN)
    assert canon(schema_of(PlaceOrder, "fixtures.PlaceOrder")) == canon(GOLDEN)


def test_the_reply_document() -> None:
    document = response_document(PlaceOrder, OrderPlaced)
    assert document.version == 1
    assert not document.override
    assert canon(document.schema.decode()) == canon(
        f'{{{DIALECT},"title":"fixtures.OrderPlaced","type":"object",'
        '"properties":{"orderId":{"type":"string"}},"required":["orderId"]}'
    )


def test_a_none_reply_is_an_empty_object_titled_with_response() -> None:
    document = response_document(Cancel, type(None))
    assert document.version == 1
    assert canon(document.schema.decode()) == canon(f'{{{DIALECT},"title":"fixtures.Cancel.Response","type":"object"}}')
    assert response_document(Cancel, None).schema == document.schema


def test_a_reply_without_a_name_takes_the_request_title_and_version_1() -> None:
    document = response_document(GetSummary, Summary)
    assert document.version == 1
    assert canon(document.schema.decode()) == canon(
        f'{{{DIALECT},"title":"fixtures.GetSummary.Response","type":"object",'
        '"properties":{"total":{"type":"integer"}},"required":["total"]}'
    )


def test_a_list_reply_keeps_its_element_type() -> None:
    document = response_document(GetSummary, list[OrderPlaced])
    assert document.version == 1
    assert canon(document.schema.decode()) == canon(
        f'{{{DIALECT},"title":"fixtures.GetSummary.Response","type":"array","items":{{"type":"object",'
        '"properties":{"orderId":{"type":"string"}},"required":["orderId"]}}'
    )


def test_a_streaming_response_is_the_item_type_with_its_own_name_and_version() -> None:
    document = response_document(Export, Row)
    assert document.version == 4
    assert canon(document.schema.decode()) == canon(
        f'{{{DIALECT},"title":"fixtures.Row","type":"object","properties":{{"n":{{"type":"integer"}}}},"required":["n"]}}'
    )
    assert payload_document(Export).version == 3


def test_a_nullable_reply_drops_its_nullability() -> None:
    document = response_document(GetSummary, Summary | None)
    assert keys(document)["type"] == "object"
    assert "anyOf" not in keys(document)
    assert response_document(GetSummary, Optional[OrderPlaced]).version == 1  # noqa: UP045
    assert keys(response_document(GetSummary, Optional[OrderPlaced]))["title"] == "fixtures.OrderPlaced"  # noqa: UP045


def test_a_subscription_response_holds_initial_and_update_under_defs() -> None:
    document = response_document(Watch, Row, update=Moved)
    assert document.version == 4
    assert canon(document.schema.decode()) == canon(
        f'{{{DIALECT},"title":"fixtures.Watch.Response","type":"object","$defs":{{'
        '"initial":{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]},'
        '"update":{"type":"object","properties":{"account":{"type":"integer"},"delta":{"type":"integer"}},'
        '"required":["account","delta"]}}}'
    )


def test_a_subscription_with_a_list_initial_is_version_1_and_never_null() -> None:
    document = response_document(Watch, list[Row], update=type(None))
    assert document.version == 1
    defs = keys(document)["$defs"]
    assert defs["initial"] == {
        "type": "array",
        "items": {"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]},
    }
    assert defs["update"] == {"type": "object"}
    nullable = response_document(Watch, Row | None, update=Moved | None)
    assert keys(nullable)["$defs"]["initial"]["type"] == "object"
    assert keys(nullable)["$defs"]["update"]["type"] == "object"
    assert nullable.version == 4


@dataclasses.dataclass
class Paint:
    shades: set[str]
    frozen: frozenset[int]
    colour: "Colour"
    seed: uuid.UUID
    raw: bytes
    pair: tuple[str, ...]


class Colour(enum.Enum):
    RED = "red"
    GREEN = "green"
    BLUE = "blue"


class Shade(enum.StrEnum):
    DARK = "dark"


def test_a_set_adds_unique_items_and_an_enum_lists_its_names_in_declaration_order() -> None:
    properties = json.loads(schema_of(Paint, "fixtures.Paint"))["properties"]
    assert properties["shades"] == {"type": "array", "items": {"type": "string"}, "uniqueItems": True}
    assert properties["frozen"] == {"type": "array", "items": {"type": "integer"}, "uniqueItems": True}
    assert properties["colour"] == {"type": "string", "enum": ["RED", "GREEN", "BLUE"]}
    assert properties["seed"] == {"type": "string", "format": "uuid"}
    assert properties["raw"] == {"type": "string", "contentEncoding": "base64"}
    assert properties["pair"] == {"type": "array", "items": {"type": "string"}}
    assert schema_of(Shade, "t") == canon(f'{{{DIALECT},"title":"t","type":"string","enum":["DARK"]}}')


def test_a_top_level_any_json_payload_has_only_the_schema_and_the_title() -> None:
    expected = canon(f'{{{DIALECT},"title":"fixtures.Whatever"}}')
    assert schema_of(snodra.RawJson, "fixtures.Whatever") == expected
    assert schema_of(Any, "fixtures.Whatever") == expected
    assert schema_of(Any | None, "fixtures.Whatever") == expected

    @snodra.message_type("fixtures.Anything")
    class Anything(snodra.RawJson):
        pass

    assert payload_document(Anything).schema == canon(f'{{{DIALECT},"title":"fixtures.Anything"}}').encode()


def test_an_empty_dataclass_is_an_object_without_properties() -> None:
    @dataclasses.dataclass
    class Free:
        pass

    assert schema_of(Free, "fixtures.Free") == canon(f'{{{DIALECT},"title":"fixtures.Free","type":"object"}}')


@dataclasses.dataclass
class Flags:
    is_active: bool
    type_: str
    url_path: str = "/"
    json_name: int = dataclasses.field(default=0, metadata={"json": "JSONName"})
    maybe: Any | None = None
    anything: Any = None
    listed: list[Any] = dataclasses.field(default_factory=list)
    when: dt.datetime | None = None


def test_the_generated_property_names_are_the_names_the_default_codec_writes() -> None:
    value = Flags(is_active=True, type_="t", when=dt.datetime(2026, 1, 1, tzinfo=dt.UTC))
    written = json.loads(JsonCodec().encode(value))
    schema = json.loads(schema_of(Flags, "fixtures.Flags"))
    assert (
        set(written)
        == set(schema["properties"])
        == {
            "isActive",
            "type",
            "urlPath",
            "JSONName",
            "maybe",
            "anything",
            "listed",
            "when",
        }
    )
    assert schema["required"] == ["isActive", "type"]
    assert schema["properties"]["maybe"] == {"anyOf": [{}, {"type": "null"}]}
    assert schema["properties"]["anything"] == {}


def test_every_golden_property_is_a_key_the_codec_writes() -> None:
    value = PlaceOrder(
        "o-1",
        1,
        1.5,
        ["a"],
        {"k": "v"},
        dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        Address("s", "c", None),
        snodra.RawJson({"a": 1}),
        None,
    )
    written = json.loads(JsonCodec().encode(value))
    assert set(written) == set(json.loads(schema_of(PlaceOrder, "x"))["properties"])
    assert set(written["address"]) == set(json.loads(schema_of(PlaceOrder, "x"))["properties"]["address"]["properties"])


type Names = list[str]
type Maybe = str | None


@dataclasses.dataclass
class Aliased:
    names: Names
    maybe: Maybe


def test_a_type_alias_is_resolved() -> None:
    schema = json.loads(schema_of(Aliased, "t"))
    assert schema["properties"]["names"] == {"type": "array", "items": {"type": "string"}}
    assert schema["properties"]["maybe"] == {"anyOf": [{"type": "string"}, {"type": "null"}]}
    assert schema["required"] == ["names"]


@dataclasses.dataclass
class Node:
    next: "Node | None"


@dataclasses.dataclass
class Tree:
    children: list["Tree"]


@dataclasses.dataclass
class Leaf:
    parent: "Branch"


@dataclasses.dataclass
class Branch:
    children: list[Leaf]


@dataclasses.dataclass
class Holder:
    link: Node


@snodra.message_type("fixtures.Node")
@dataclasses.dataclass
class NamedNode:
    next: Node | None


def test_a_recursive_type_fails_naming_the_type_the_field_and_the_override() -> None:
    with pytest.raises(snodra.InvalidContract) as e:
        payload_document(NamedNode)
    message = str(e.value)
    assert "message type 'fixtures.Node'" in message
    assert "field 'next.next'" in message
    assert "recursive" in message
    assert "@message_type(..., schema=...)" in message
    with pytest.raises(snodra.InvalidContract, match=r"field 'link\.next'"):
        schema_of(Holder, "fixtures.Holder")


def test_recursion_through_a_list_names_the_whole_field_path() -> None:
    with pytest.raises(snodra.InvalidContract, match=r"field 'children'.*recursive"):
        schema_of(Tree, "fixtures.Tree")
    with pytest.raises(snodra.InvalidContract, match=r"field 'children\.parent'.*recursive"):
        schema_of(Branch, "fixtures.Branch")


def test_the_error_text_follows_the_contract() -> None:
    @dataclasses.dataclass
    class Timed:
        every: dt.timedelta

    with pytest.raises(snodra.InvalidContract) as e:
        schema_of(Timed, "fixtures.Timed")
    assert str(e.value).startswith("Cannot generate a JSON Schema for message type 'fixtures.Timed': field 'every' ")
    assert str(e.value).endswith("Describe it with a checked-in JSON Schema: @message_type(..., schema=...).")
    assert "datetime.timedelta" in str(e.value)


def _refused(tp: Any) -> str:
    @dataclasses.dataclass
    class Holds:
        value: Any

    Holds.__annotations__["value"] = tp
    with pytest.raises(snodra.InvalidContract) as e:
        schema_of(Holds, "fixtures.Holds")
    return str(e.value)


class Number(enum.IntEnum):
    ONE = 1


@dataclasses.dataclass
class Plain:
    pass


class Strange:
    pass


def test_what_the_codec_refuses_the_generator_refuses_too() -> None:
    assert "time type datetime.date" in _refused(dt.date)
    assert "time type datetime.time" in _refused(dt.time)
    assert "time type datetime.timedelta" in _refused(dt.timedelta)
    assert "string keys" in _refused(dict[int, str])
    assert "string keys" in _refused(dict[Colour, str])
    assert "string keys" in _refused(dict[Shade, str])
    assert schema_of(Number, "t") == canon(f'{{{DIALECT},"title":"t","type":"string","enum":["ONE"]}}')
    assert "union" in _refused(int | str)
    assert "union" in _refused(int | str | None)
    assert "outside the supported field types" in _refused(Strange)
    assert "tuple[X, ...]" in _refused(tuple[int, str])
    assert "collection type" in _refused(range)


def test_an_enum_with_repeated_values_lists_each_member_name() -> None:
    class Twin(enum.Enum):
        FIRST = "same"
        SECOND = "same"
        THIRD = "other"

    assert schema_of(Twin, "t") == canon(f'{{{DIALECT},"title":"t","type":"string","enum":["FIRST","SECOND","THIRD"]}}')


def test_a_duck_typed_model_is_refused_unless_overridden() -> None:
    class Model:
        @classmethod
        def model_validate(cls, value: object) -> "Model":
            return cls()

        def model_dump(self, **_: object) -> dict[str, object]:
            return {}

        @classmethod
        def model_json_schema(cls, **_: object) -> dict[str, object]:
            return {"type": "object", "title": "Model"}

    message = _refused(Model)
    assert "model" in message
    assert "differs" in message
    assert "@message_type(..., schema=...)" in message

    @snodra.message_type("fixtures.Modelled", schema={"type": "object", "title": "Model"})
    class Modelled(Model):
        pass

    assert payload_document(Modelled).override


def test_a_set_of_unsupported_elements_names_the_field() -> None:
    @dataclasses.dataclass
    class Dates:
        days: list[dt.date]

    with pytest.raises(snodra.InvalidContract, match="field 'days'"):
        schema_of(Dates, "fixtures.Dates")


def test_two_fields_on_one_key_are_refused() -> None:
    @dataclasses.dataclass
    class Twice:
        a_b: int
        aB: int

    with pytest.raises(snodra.InvalidContract, match="both JSON key 'aB'"):
        schema_of(Twice, "fixtures.Twice")


def test_a_field_that_cannot_be_resolved_is_refused_naming_the_type() -> None:
    @dataclasses.dataclass
    class Broken:
        value: "Missing"  # type: ignore[name-defined]  # noqa: F821

    with pytest.raises(snodra.InvalidContract, match="cannot be resolved"):
        schema_of(Broken, "fixtures.Broken")


def test_four_hundred_nested_lists_are_refused_as_nested_too_deeply() -> None:
    tp: Any = int
    for _ in range(400):
        tp = list[tp]

    @dataclasses.dataclass
    class Nested:
        value: Any

    Nested.__annotations__["value"] = tp
    generators: list[Callable[[], str]] = [
        lambda: schema_of(Nested, "fixtures.Nested"),
        lambda: schema_of(tp, "fixtures.Nested"),
        lambda: subscription_schema_of(tp, Moved, "fixtures.Nested"),
    ]
    for generate in generators:
        with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Nested.*nested too deeply or expands without end"):
            generate()


def test_a_recursion_error_while_generating_is_refused_naming_the_type(monkeypatch: pytest.MonkeyPatch) -> None:
    tp: Any = int
    for _ in range(95):
        tp = list[tp]
    import snodra._schema as module

    def explode(self: Any, hint: Any, path: list[str]) -> Any:
        raise RecursionError

    monkeypatch.setattr(module._Generator, "_shape", explode)
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Deep.*nested too deeply or expands without end"):
        schema_of(tp, "fixtures.Deep")


def test_generation_stops_at_the_size_limit_before_building_the_document(monkeypatch: pytest.MonkeyPatch) -> None:
    import snodra._schema as module

    built: list[int] = []
    original = module._Generator.field

    def counting(self: Any, hint: Any, path: list[str]) -> Any:
        built.append(1)
        return original(self, hint, path)

    monkeypatch.setattr(module._Generator, "field", counting)
    fields = [(f"field_{i:05d}_{'x' * 40}", int) for i in range(5000)]
    huge = dataclasses.make_dataclass("Huge", fields)
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Huge.*expands past the limit of 65536 bytes"):
        schema_of(huge, "fixtures.Huge")
    assert len(built) < 2000


def holder_of_enum(values: list[str]) -> type:
    @dataclasses.dataclass
    class Holds:
        f: Any

    Holds.__annotations__["f"] = enum.Enum("Many", {value: value for value in values})
    return Holds


def padded(count: int, pad: int) -> list[str]:
    values = [f"v{i:05d}" for i in range(count)]
    values[-1] += "x" * pad
    return values


def test_an_ascii_enum_of_about_61_kib_is_accepted() -> None:
    document = payload_document(snodra.message_type("fixtures.Wide")(holder_of_enum(padded(6900, 0))))
    assert 60 * 1024 < len(document.schema) < 64 * 1024


def test_a_cjk_enum_of_about_40_kib_is_accepted() -> None:
    values = [chr(0x4E00 + i) + chr(0x4E00 + i // 7) + chr(0x6C34) for i in range(3400)]
    document = payload_document(snodra.message_type("fixtures.Wide")(holder_of_enum(values)))
    assert 39 * 1024 < len(document.schema) < 41 * 1024
    assert len(json.dumps(json.loads(document.schema))) > 64 * 1024  # as ASCII escapes it would not fit
    assert "\\u" not in document.schema.decode("utf-8")


def final_size(pad: int) -> int:
    return len(schema_of(holder_of_enum(padded(6000, pad)), "fixtures.Edge").encode("utf-8"))


def test_a_document_of_exactly_64_kib_is_accepted_and_one_byte_more_is_refused_by_the_final_check() -> None:
    pad = 65536 - final_size(0)
    assert final_size(pad) == 65536
    edge: type = snodra.message_type("fixtures.Edge")(holder_of_enum(padded(6000, pad)))
    assert len(payload_document(edge).schema) == 65536
    over: type = snodra.message_type("fixtures.Edge")(holder_of_enum(padded(6000, pad + 1)))
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Edge.*65537 bytes, over the limit of 65536 bytes"):
        payload_document(over)


def test_the_running_budget_never_counts_more_than_the_document_takes() -> None:
    import snodra._schema as module

    cases: list[Any] = [
        PlaceOrder,
        Paint,
        Flags,
        Aliased,
        holder_of_enum(padded(6900, 0)),
        holder_of_enum([chr(0x4E00 + i) + "\u00e9\U0001f600" for i in range(2000)]),
        list[list[dict[str, Address | None]]],
    ]
    for tp in cases:
        generator = module._Generator("fixtures.Budget")
        body = generator.top(tp, [])
        assert 0 < generator._size <= len(module._text(module._document("fixtures.Budget", body)).encode("utf-8"))


def test_a_type_that_expands_without_end_is_recursive_not_endless() -> None:
    @dataclasses.dataclass
    class Wrapper:
        inner: list["Wrapper"]

    with pytest.raises(snodra.InvalidContract, match="recursive"):
        schema_of(Wrapper, "fixtures.Wrapper")


# ---- overrides ----------------------------------------------------------------------------------------------------


def override_of(name: str, schema: Any, version: int = 1) -> type:
    @snodra.message_type(name, version=version, schema=schema)
    @dataclasses.dataclass
    class Overridden:
        value: int

    return Overridden


def test_a_dict_override_wins_is_serialised_once_and_flagged() -> None:
    cls = override_of("fixtures.PlaceOrder", {"title": "mine", "type": "object", "d": "caf\u00e9 \u20ac"}, 2)
    document = payload_document(cls)
    assert document.version == 2
    assert document.override
    assert document.schema == '{"title":"mine","type":"object","d":"café €"}'.encode()
    assert schema_override(cls) == document.schema


def test_a_path_override_is_sent_byte_for_byte(tmp_path: Path) -> None:
    raw = '{"z":1e2,"n":-0.0,"p":1.50,"title":"caf\u00e9 \u20ac",\n  "a":[1E+2, 0.10]}\n'.encode()
    path = tmp_path / "schema.json"
    path.write_bytes(raw)
    for given in (path, str(path)):
        document = payload_document(override_of("fixtures.PlaceOrder", given, 2))
        assert document.override
        assert document.schema == raw


def test_an_override_on_a_reply_type_is_found_by_its_own_name_and_flagged() -> None:
    reply = override_of("fixtures.Reply", {"type": "object", "title": "reply"}, 3)
    request = override_of("fixtures.Ask", {"type": "object"})
    document = response_document(request, reply)
    assert document.override
    assert document.version == 3
    assert document.schema == b'{"type":"object","title":"reply"}'
    assert payload_document(request).override
    assert not payload_document(snodra_plain()).override


def snodra_plain() -> type:
    @snodra.message_type("fixtures.Plain")
    @dataclasses.dataclass
    class Plain:
        pass

    return Plain


def test_a_subscription_without_overrides_is_generated() -> None:
    assert not response_document(Watch, Row, update=Moved).override


@dataclasses.dataclass
class Folder:
    name: str
    children: list["Folder"]


def request_with(name: str, **kwargs: Any) -> type:
    @snodra.message_type(name, **kwargs)
    @dataclasses.dataclass
    class Request:
        pass

    return Request


RECURSIVE = {"type": "object", "title": "whole", "$defs": {"initial": {"$ref": "#"}, "update": {}}}


def test_a_subscription_with_a_recursive_initial_takes_the_response_schema_of_the_request() -> None:
    with pytest.raises(
        snodra.InvalidContract, match=r"fixtures\.Browse\.Response.*field 'initial\.children'.*recursive"
    ):
        response_document(request_with("fixtures.Browse"), Folder, update=Moved)
    request = request_with("fixtures.Browse", response_schema=RECURSIVE)
    document = response_document(request, Folder, update=Moved)
    assert document.override
    assert document.version == 1
    assert document.schema == json.dumps(RECURSIVE, separators=(",", ":")).encode()
    assert not payload_document(request).override


def test_the_response_schema_of_a_subscription_is_at_the_version_of_the_initial_type() -> None:
    request = request_with("fixtures.Browse", response_schema=RECURSIVE)
    assert response_document(request, Row, update=Moved).version == 4
    assert response_document(request, list[Row], update=Moved).version == 1


def test_an_override_on_the_initial_or_update_type_of_a_subscription_is_refused_pointing_at_the_request() -> None:
    initial = override_of("fixtures.Initial", {"type": "object"}, 2)
    update = override_of("fixtures.Update", {"type": "object"})
    for request, args in (
        (request_with("fixtures.Watching"), (initial, Moved)),
        (request_with("fixtures.Watching"), (Row, update)),
    ):
        with pytest.raises(snodra.InvalidContract) as e:
            response_document(request, args[0], update=args[1])
        assert "fixtures.Watching" in str(e.value)
        assert ("fixtures.Initial" if args[0] is initial else "fixtures.Update") in str(e.value)
        assert "response_schema" in str(e.value)
        assert "nested" in str(e.value)


def test_a_subscription_with_a_response_schema_and_a_nested_override_is_refused_naming_both_types() -> None:
    initial = override_of("fixtures.Initial", {"type": "object"}, 2)
    update = override_of("fixtures.Update", {"type": "object"})
    whole = request_with("fixtures.Watching", response_schema={"type": "object"})
    for args in ((initial, Moved), (Row, update), (initial, update)):
        with pytest.raises(snodra.InvalidContract) as e:
            response_document(whole, args[0], update=args[1])
        message = str(e.value)
        assert "fixtures.Watching" in message
        assert ("fixtures.Initial" in message) or ("fixtures.Update" in message)
        assert "never used" in message
    # a decorated initial type without its own schema is fine: its version is the response version
    assert response_document(whole, Row, update=Moved).version == 4


def test_a_response_schema_on_a_request_whose_reply_is_a_message_type_is_refused_naming_both_types() -> None:
    request = request_with("fixtures.Ask", response_schema={"title": "whole"})
    reply = override_of("fixtures.Reply", {"title": "own"}, 3)
    for reply_type in (OrderPlaced, reply, Row, OrderPlaced | None):
        with pytest.raises(snodra.InvalidContract) as e:
            response_document(request, reply_type)
        message = str(e.value)
        assert "'fixtures.Ask'" in message
        assert "response_schema" in message
        assert "ignored" in message
    with pytest.raises(snodra.InvalidContract, match=r"'fixtures\.Ask'.*'fixtures\.OrderPlaced'"):
        response_document(request, OrderPlaced)
    # without response_schema the same reply types are described by themselves
    plain = request_with("fixtures.Ask")
    assert response_document(plain, reply).schema == b'{"title":"own"}'
    assert response_document(plain, OrderPlaced).version == 1


def test_a_schema_on_a_nested_field_type_does_not_apply() -> None:
    nested = override_of("fixtures.Nested", {"type": "object", "title": "nested override"})

    @dataclasses.dataclass
    class Holder:
        inner: Any
        many: list[Any]

    Holder.__annotations__["inner"] = nested
    Holder.__annotations__["many"] = list[nested]  # type: ignore[valid-type]
    properties = json.loads(schema_of(Holder, "fixtures.Holder"))["properties"]
    assert properties["inner"] == {
        "type": "object",
        "properties": {"value": {"type": "integer"}},
        "required": ["value"],
    }
    assert properties["many"]["items"] == properties["inner"]


def test_a_reply_without_a_name_takes_the_response_schema_of_the_request() -> None:
    request = request_with("fixtures.Summarise", response_schema={"type": "object", "title": "summary"})
    for reply in (Summary, list[Summary], Summary | None, dict[str, int]):
        document = response_document(request, reply)
        assert document.override
        assert document.version == 1
        assert document.schema == b'{"type":"object","title":"summary"}'


def test_a_no_content_reply_takes_the_response_schema_of_the_request(tmp_path: Path) -> None:
    path = tmp_path / "cancel.json"
    path.write_bytes(b'{ "type" : "object", "x": 1e2 }\n')
    request = request_with("fixtures.Cancelling", response_schema=path)
    for reply in (None, type(None)):
        document = response_document(request, reply)
        assert document.override
        assert document.schema == b'{ "type" : "object", "x": 1e2 }\n'


def test_a_response_schema_is_validated_like_any_override(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_bytes(b"\xef\xbb\xbf{}")
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Cancelling\.Response.*byte order mark"):
        response_document(request_with("fixtures.Cancelling", response_schema=path), None)
    path.write_text('{"a":1,"a":2}', encoding="utf-8")
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Cancelling\.Response"):
        response_document(request_with("fixtures.Cancelling", response_schema=path), None)
    big = request_with("fixtures.Cancelling", response_schema={"d": "x" * (65 * 1024)})
    with pytest.raises(snodra.InvalidContract, match="65536"):
        response_document(big, None)
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Cancelling.*text keys"):
        request_with("fixtures.Cancelling", response_schema={1: "x"})


def test_a_response_schema_is_only_for_the_request_not_its_payload() -> None:
    request = request_with("fixtures.Ask", response_schema={"title": "whole"})
    assert not payload_document(request).override


def test_an_override_starting_with_a_byte_order_mark_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "bom.json"
    path.write_bytes(b"\xef\xbb\xbf{}")
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Free.*byte order mark"):
        payload_document(override_of("fixtures.Free", path))


def test_an_override_that_is_not_valid_utf8_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_bytes(b'{"a":"' + bytes([0xC3, 0x28]) + b'"}')
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Free.*UTF-8"):
        payload_document(override_of("fixtures.Free", path))


def test_an_override_with_duplicate_keys_or_trailing_content_is_refused(tmp_path: Path) -> None:
    for text in ('{"a":1,"a":2}', '{"a":1} {"b":2}', '{"a":1}x', "{", '{"a":NaN}'):
        path = tmp_path / "x.json"
        path.write_text(text, encoding="utf-8")
        with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Free"):
            payload_document(override_of("fixtures.Free", path))


def test_an_override_that_is_not_an_object_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "array.json"
    path.write_text("[]", encoding="utf-8")
    with pytest.raises(snodra.InvalidContract, match="JSON object"):
        payload_document(override_of("fixtures.Free", path))


def test_a_missing_override_file_names_the_type_and_the_path(tmp_path: Path) -> None:
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Free.*missing\.json"):
        payload_document(override_of("fixtures.Free", tmp_path / "missing.json"))


def test_a_65_kib_override_fails_naming_the_type(tmp_path: Path) -> None:
    path = tmp_path / "big.json"
    path.write_text('{"type":"object","description":"' + "x" * (65 * 1024) + '"}', encoding="utf-8")
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.PlaceOrder.*65536"):
        payload_document(override_of("fixtures.PlaceOrder", path, 2))
    with pytest.raises(snodra.InvalidContract, match="65536"):
        payload_document(override_of("fixtures.PlaceOrder", {"d": "x" * (65 * 1024)}, 2))


def test_an_override_nested_too_deep_fails() -> None:
    deep = json.loads("[" * 99 + "]" * 99)
    payload_document(override_of("fixtures.Free", {"a": deep}))
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Free.*levels deep"):
        payload_document(override_of("fixtures.Free", {"a": [deep]}))


def test_a_dict_override_with_a_key_that_is_not_text_is_refused_at_any_level() -> None:
    schemas: list[Any] = [{1: "x"}, {"a": {2: "x"}}, {"a": [{"b": {None: 1}}]}, {"a": ({True: 1},)}]
    for schema in schemas:
        with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Keys.*text keys"):
            snodra.message_type("fixtures.Keys", schema=schema)


def test_a_dict_override_that_refers_to_itself_is_refused() -> None:
    loop: dict[str, Any] = {}
    loop["self"] = loop
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Keys"):
        snodra.message_type("fixtures.Keys", schema=loop)


def test_a_relative_path_is_read_from_the_directory_of_the_defining_module(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "schemas").mkdir()
    (tmp_path / "schemas" / "order.json").write_bytes(b'{"type":"object","from":"module"}')
    module = types.ModuleType("fake_service.messages")
    module.__file__ = str(tmp_path / "messages.py")
    monkeypatch.setitem(sys.modules, "fake_service.messages", module)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)

    @dataclasses.dataclass
    class Order:
        pass

    Order.__module__ = "fake_service.messages"
    marked = snodra.message_type(
        "fixtures.Order", schema="schemas/order.json", response_schema=Path("schemas/order.json")
    )(Order)
    document = payload_document(marked)
    assert document.override
    assert document.schema == b'{"type":"object","from":"module"}'
    assert response_document(marked, None).schema == document.schema
    absolute = types.ModuleType("fake_service.absolute")
    absolute.__file__ = str(tmp_path / "elsewhere" / "x.py")
    monkeypatch.setitem(sys.modules, "fake_service.absolute", absolute)

    @dataclasses.dataclass
    class Other:
        pass

    Other.__module__ = "fake_service.absolute"
    kept = snodra.message_type("fixtures.Other", schema=tmp_path / "schemas" / "order.json")(Other)
    assert payload_document(kept).schema == document.schema


def test_a_relative_path_without_a_module_file_is_read_from_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "s.json").write_bytes(b'{"type":"object"}')
    monkeypatch.chdir(tmp_path)

    @dataclasses.dataclass
    class Lost:
        pass

    Lost.__module__ = "no.such.module"
    assert payload_document(snodra.message_type("fixtures.Lost", schema="s.json")(Lost)).schema == b'{"type":"object"}'


def test_an_override_must_be_a_dict_or_a_path() -> None:
    with pytest.raises(TypeError, match=r"fixtures\.Free"):
        snodra.message_type("fixtures.Free", schema=3)  # type: ignore[arg-type]
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Free"):
        snodra.message_type("fixtures.Free", schema={"a": object()})


# ---- limits and canonical form -------------------------------------------------------------------------------------


def test_check_limits_accepts_64_kib_and_depth_100_and_rejects_a_bigger_or_deeper_document() -> None:
    padding = "x" * (64 * 1024 - len('{"d":""}'))
    check_limits("t", f'{{"d":"{padding}"}}')
    with pytest.raises(snodra.InvalidContract, match="65537"):
        check_limits("t", f'{{"d":"{padding}x"}}')
    check_limits("t", '{"a":' + "[" * 99 + "]" * 99 + "}")
    with pytest.raises(snodra.InvalidContract, match="levels deep"):
        check_limits("t", '{"a":' + "[" * 100 + "]" * 100 + "}")
    with pytest.raises(snodra.InvalidContract, match="JSON object"):
        check_limits("t", "[1]")


def test_size_is_measured_on_the_utf8_bytes() -> None:
    check_limits("t", '{"d":"' + "é" * 32000 + '"}')
    with pytest.raises(snodra.InvalidContract, match="bytes"):
        check_limits("t", '{"d":"' + "é" * 33000 + '"}')


def test_brackets_inside_strings_do_not_count_as_depth() -> None:
    check_limits("t", '{"a":"' + "[" * 500 + '\\""}')


def test_canonical_sorts_object_keys_and_drops_whitespace() -> None:
    assert canonical('{ "b": 1, "a": { "d": [ {"z":1, "y":2} ], "c": " x " } }') == (
        '{"a":{"c":" x ","d":[{"y":2,"z":1}]},"b":1}'
    )


def test_canonical_keeps_number_text_as_written() -> None:
    assert canonical('{ "b": 0.10, "a": [1e2, -0.0, 1.50, 1E+2] }') == '{"a":[1e2,-0.0,1.50,1E+2],"b":0.10}'


def test_canonical_orders_keys_by_code_point() -> None:
    assert canonical('{"\U0001f600":1,"\uffff":2,"a":3}') == '{"a":3,"\uffff":2,"\U0001f600":1}'


def test_canonical_rejects_content_that_is_not_one_json_value() -> None:
    for text in ('{"a":1} {"b":2}', "{", '{"a":1,"a":2}', ""):
        with pytest.raises(ValueError, match=r".*"):
            canonical(text)


def test_required_is_sorted_by_code_point_at_every_level() -> None:
    @dataclasses.dataclass
    class Inner:
        b_key: int
        a_key: int
        upper: int = dataclasses.field(metadata={"json": "Zed"})

    @dataclasses.dataclass
    class Outer:
        inner: Inner
        a: int

    schema = json.loads(schema_of(Outer, "t"))
    assert schema["required"] == ["a", "inner"]
    assert schema["properties"]["inner"]["required"] == ["Zed", "aKey", "bKey"]


# ---- versions ------------------------------------------------------------------------------------------------------


def test_a_message_type_declares_its_version_and_defaults_to_1() -> None:
    assert type_version(PlaceOrder) == 2
    assert type_version(PlaceOrder(*[None] * 10)) == 2  # type: ignore[arg-type]
    assert type_version(OrderPlaced) == 1
    assert type_version(Summary) == 1


@pytest.mark.parametrize("version", [0, -1, 2**32])
def test_a_version_out_of_range_fails_naming_the_type(version: int) -> None:
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Zero"):
        snodra.message_type("fixtures.Zero", version=version)


def test_a_version_is_an_integer() -> None:
    with pytest.raises(TypeError, match=r"fixtures\.Zero"):
        snodra.message_type("fixtures.Zero", version=True)
    with pytest.raises(TypeError, match=r"fixtures\.Zero"):
        snodra.message_type("fixtures.Zero", version="2")  # type: ignore[arg-type]


def test_a_subclass_does_not_inherit_the_version_or_the_override() -> None:
    @snodra.message_type("fixtures.Parent", version=5, schema={"type": "object"})
    class Parent:
        pass

    class Child(Parent):
        pass

    assert type_version(Child) == 1
    assert schema_override(Child) is None
    assert type_version(Parent) == 5


def test_a_document_is_a_value() -> None:
    document = payload_document(OrderPlaced)
    assert document == Document(1, document.schema, False)
    assert subscription_schema_of(Row, Moved, "t") == response_document(
        Watch, Row, update=Moved
    ).schema.decode().replace("fixtures.Watch.Response", "t")


def test_a_generated_document_over_64_kib_fails_naming_the_type() -> None:
    fields = [(f"field_{i:04d}_{'x' * 40}", int) for i in range(1500)]
    huge = dataclasses.make_dataclass("Huge", fields)
    huge = snodra.message_type("fixtures.Huge")(huge)
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Huge.*65536"):
        payload_document(huge)


def test_a_generated_document_nested_over_100_levels_fails_naming_the_type() -> None:
    def chain(depth: int) -> Any:
        tp: Any = int
        for _ in range(depth):
            tp = list[tp]
        return tp

    @dataclasses.dataclass
    class Deep:
        value: Any

    Deep.__annotations__["value"] = chain(99)
    deep = snodra.message_type("fixtures.Deep")(Deep)
    with pytest.raises(snodra.InvalidContract, match=r"fixtures\.Deep.*levels deep"):
        payload_document(deep)

    @dataclasses.dataclass
    class Shallow:
        value: Any

    Shallow.__annotations__["value"] = chain(97)
    payload_document(snodra.message_type("fixtures.Shallow")(Shallow))

"""Ports ``PatchingCompliance``: changes to parts of documents that are not loaded."""

from collections.abc import AsyncIterator, Callable
from decimal import Decimal
from uuid import UUID, uuid4

import psycopg
import pytest
import sqlalchemy as sa
from pydantic import BaseModel, Field, ValidationError

from pymarten import (
    AutoCreate,
    Concurrency,
    ConfigurationError,
    DocumentStore,
    Int64,
    Patch,
    StoreOptions,
    TenancyStyle,
)
from tests.compliance.widgets import Widget, load, persist
from tests.database import MartenDatabases
from tests.loose import fields


def ports(*names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"PatchingCompliance.{name}" for name in names))


class Child(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    name: str = "child"


class Inner(BaseModel):
    number: int = 0
    string: str | None = None
    another_string: str | None = None


class Nested(BaseModel):
    children: list[Child] = Field(default_factory=lambda: [Child(), Child(), Child()])


class Target(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    color: str = "Blue"
    number: int = 0
    long: Int64 = 0
    double: float = 0.0
    decimal: Decimal = Decimal(0)
    string: str | None = "text"
    another_string: str | None = "other"
    string_field: str | None = None
    number_array: list[int] = [1, 2, 3]
    words: list[str] = []
    children: list[Child] = Field(default_factory=lambda: [Child(), Child(), Child(), Child()])
    optional_numbers: list[int] | None = None
    optional_children: list[Child] | None = None
    number_by_key: dict[str, int] = {}
    number_by_guid_key: dict[UUID, int] = {}
    long_by_key: dict[str, Int64] = {}
    double_by_key: dict[str, float] = {}
    decimal_by_key: dict[str, Decimal] = {}
    children_dictionary: dict[str, Child] = Field(default_factory=lambda: {"first": Child()})
    inner: Inner | None = Field(default_factory=lambda: Inner(number=5, string="deep"))
    nested_object: Nested = Field(default_factory=Nested)


class Shipment(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    status: str = "one"
    note: str = ""


class Archivable(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    title: str = "here"


x, w = fields(Target), fields(Widget)
type Change = Callable[[Patch[Target]], object]


@pytest.fixture
def conninfo(marten_databases: MartenDatabases) -> str:
    return marten_databases.new(StoreOptions())


@pytest.fixture
async def store(conninfo: str) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(conninfo, StoreOptions(auto_create=AutoCreate.CREATE_ONLY)) as store:
        store.documents.register(Shipment, concurrency=Concurrency.OPTIMISTIC, duplicated=["status"])
        store.documents.register(Archivable, soft_deleted=True)
        yield store


async def loaded(store: DocumentStore, target: Target) -> Target:
    async with store.query_session() as session:
        found = await session.load(Target, target.id)
        assert found is not None
        return found


async def patched(store: DocumentStore, target: Target, *changes: Change) -> Target:
    """The document after some patches, each in a session of its own."""
    await persist(store, target)
    for change in changes:
        async with store.lightweight_session() as session:
            change(session.patch(Target, target.id))
            await session.save_changes()
    return await loaded(store, target)


async def shows(store: DocumentStore, target: Target, change: Change, **expected: object) -> None:
    """The change leads to these values, and changes nothing else."""
    assert await patched(store, target, change) == target.model_copy(update=expected)


@ports("set_an_immediate_property_by_id", "set_a_deep_property_by_id", "set_a_nested_property_by_name_and_parent")
async def test_set(store: DocumentStore) -> None:
    await shows(store, Target(number=5), lambda p: p.set(x.number, 10), number=10)
    deep = Inner(number=10, string="deep")
    await shows(store, Target(), lambda p: p.set(x.inner.number, 10), inner=deep)
    by_name = Inner(number=5, string="by name")
    await shows(store, Target(), lambda p: p.set("Inner.String", "by name"), inner=by_name)


@ports("set_an_immediate_property_by_where_clause", "patch_by_predicate_touches_every_match", "set_a_property_by_name")
async def test_patch_where(store: DocumentStore) -> None:
    blue, green = [Target(number=n) for n in (1, 2)], Target(color="Green", number=0)
    await persist(store, *blue, green)
    async with store.lightweight_session() as session:
        session.patch_where(Target, x.color == "Blue").set(x.number, 2)
        session.patch_where(Target, x.number > 0, x.color.is_not(None)).increment(x.number, 10)
        session.patch_where(Target, x.color == "Blue").set("StringField", "initialised")
        await session.save_changes()
    assert [(await loaded(store, t)).number for t in (*blue, green)] == [12, 12, 0]
    assert [(await loaded(store, t)).string_field for t in (*blue, green)] == ["initialised", "initialised", None]


@ports("duplicate_to_new_field", "duplicate_to_multiple_new_fields")
async def test_duplicate(store: DocumentStore) -> None:
    await shows(store, Target(), lambda p: p.duplicate(x.string, x.another_string), another_string="text")
    await shows(
        store,
        Target(inner=None),
        lambda p: p.duplicate(x.string, x.string_field, x.inner.string, x.inner.another_string),
        string_field="text",
        inner=Inner(string="text", another_string="text"),
    )


@ports(
    "increment_for_int",
    "increment_for_int_with_explicit_increment",
    "increment_for_long",
    "increment_for_double",
    "increment_for_float",
    "increment_for_decimal",
)
async def test_increment(store: DocumentStore) -> None:
    await shows(store, Target(number=6), lambda p: p.increment(x.number), number=7)
    await shows(store, Target(number=6), lambda p: p.increment(x.number, 3), number=9)
    await shows(store, Target(long=2**40), lambda p: p.increment(x.long), long=2**40 + 1)
    await shows(store, Target(double=11.2), lambda p: p.increment(x.double, 2.4), double=13.6)
    target = Target(decimal=Decimal("11.2"))
    async with store.lightweight_session() as session:
        session.store(target)
        session.patch(Target, target.id).increment(x.decimal, Decimal("2.4"))
        await session.save_changes()
    assert (await loaded(store, target)).decimal == Decimal("13.6")


@ports(
    "increment_for_int_from_dictionary",
    "increment_for_int_from_dictionary_with_guid_key",
    "increment_for_int_with_explicit_increment_from_dictionary",
    "increment_for_long_from_dictionary",
    "increment_for_double_from_dictionary",
    "increment_for_float_from_dictionary",
    "increment_for_decimal_from_dictionary",
)
async def test_increment_in_a_dictionary(store: DocumentStore) -> None:
    key, number = uuid4(), Decimal("11.2")
    target = Target(
        number_by_key={"a": 6, str(key): 1, "it's": 1},
        number_by_guid_key={key: 6},
        long_by_key={"a": 13},
        double_by_key={"a": 11.2},
        decimal_by_key={"a": number},
    )
    await shows(
        store,
        target,
        lambda p: (
            p.increment(x.number_by_key["a"])
            .increment(x.number_by_key["a"], 3)
            .increment(x.number_by_key[str(key)])
            .increment(x.number_by_key["it's"])
            .increment(x.number_by_guid_key[key])
            .increment(x.long_by_key["a"])
            .increment(x.double_by_key["a"], 2.4)
            .increment(x.decimal_by_key["a"], Decimal("2.4"))
        ),
        number_by_key={"a": 10, str(key): 2, "it's": 2},
        number_by_guid_key={key: 7},
        long_by_key={"a": 14},
        double_by_key={"a": 13.6},
        decimal_by_key={"a": Decimal("13.6")},
    )
    async with store.query_session() as session:
        assert await session.query(Target).where(x.number_by_guid_key[key] == 7).count() == 1
        assert await session.query(Target).where(x.number_by_guid_key.has_key(key)).count() == 1


@ports("append_to_a_primitive_array", "append_if_not_exists_to_a_primitive_array", "append_to_an_empty_array")
async def test_append(store: DocumentStore) -> None:
    await shows(store, Target(), lambda p: p.append(x.number_array, 4), number_array=[1, 2, 3, 4])
    await shows(store, Target(), lambda p: p.append_if_not_exists(x.number_array, 3))
    await shows(store, Target(), lambda p: p.append_if_not_exists(x.number_array, 4), number_array=[1, 2, 3, 4])
    await shows(store, Target(), lambda p: p.append(x.words, "first"), words=["first"])


@ports(
    "append_complex_element",
    "append_if_not_exists_complex_element",
    "append_if_not_exists_complex_element_by_predicate",
    "insert_complex_element",
    "insert_if_not_exists_last_complex_element",
    "insert_if_not_exists_last_complex_element_by_predicate",
)
async def test_add_objects(store: DocumentStore) -> None:
    changes: list[Callable[[Patch[Target], Child], object]] = [
        lambda p, child: p.append(x.children, child),
        lambda p, child: p.append_if_not_exists(x.children, child),
        lambda p, child: p.append_if_not_exists(x.children, child, where=lambda c: c.id == child.id),
        lambda p, child: p.insert(x.children, child),
        lambda p, child: p.insert_if_not_exists(x.children, child),
        lambda p, child: p.insert_if_not_exists(x.children, child, where=lambda c: c.id == child.id),
    ]
    for change in changes:
        target, new = Target(), Child()
        await shows(store, target, lambda p: change(p, new), children=[*target.children, new])  # noqa: B023
    for change in (changes[1], changes[2], changes[4], changes[5]):
        target = Target()
        await shows(store, target, lambda p: change(p, target.children[1]))  # noqa: B023


@ports(
    "append_complex_element_key_value", "append_if_not_exists_complex_element_key_value", "remove_complex_element_key"
)
async def test_dictionaries(store: DocumentStore) -> None:
    target, new = Target(), Child()
    both = {**target.children_dictionary, "new": new}
    add: Change = lambda p: p.append(x.children_dictionary, new, key="new")  # noqa: E731
    await shows(store, target, add, children_dictionary=both)
    again: Change = lambda p: p.append_if_not_exists(x.children_dictionary, Child(), key="new")  # noqa: E731
    assert (await patched(store, target, add, again)).children_dictionary == both
    add = lambda p: p.append_if_not_exists(x.children_dictionary, new, key="new")  # noqa: E731
    await shows(store, target, add, children_dictionary=both)
    remove: Change = lambda p: p.remove_key(x.children_dictionary, "new")  # noqa: E731
    assert await patched(store, target, add, remove) == target
    key = uuid4()
    by_guid = Target(number_by_guid_key={key: 1})
    await shows(store, by_guid, lambda p: p.remove_key(x.number_by_guid_key, key), number_by_guid_key={})
    await shows(store, Target(), lambda p: p.append(x.number_by_guid_key, 2, key=key), number_by_guid_key={key: 2})


@ports(
    "insert_with_no_index_appends",
    "insert_if_not_exists_last_to_a_primitive_array",
    "insert_to_a_primitive_array_at_a_certain_position",
    "insert_if_not_exists_at_a_certain_position",
    "insert_at_the_front_the_middle_and_the_end",
    "insert_past_the_end_appends",
    "insert_into_an_empty_array",
    "insert_into_an_absent_member",
)
async def test_insert(store: DocumentStore) -> None:
    numbers: list[tuple[Change, list[int]]] = [
        (lambda p: p.insert(x.number_array, 4), [1, 2, 3, 4]),
        (lambda p: p.insert_if_not_exists(x.number_array, 1), [1, 2, 3]),
        (lambda p: p.insert_if_not_exists(x.number_array, 4), [1, 2, 3, 4]),
        (lambda p: p.insert(x.number_array, 4, 2), [1, 2, 4, 3]),
        (lambda p: p.insert_if_not_exists(x.number_array, 3, 2), [1, 2, 3]),
        (lambda p: p.insert_if_not_exists(x.number_array, 4, 2), [1, 2, 4, 3]),
        (lambda p: p.insert(x.number_array, 0, 0).insert(x.number_array, 9, 2), [0, 1, 9, 2, 3]),
        (lambda p: p.insert(x.number_array, 9, 99), [1, 2, 3, 9]),
    ]
    for change, expected in numbers:
        await shows(store, Target(), change, number_array=expected)
    await shows(store, Target(), lambda p: p.insert(x.words, "only", 3), words=["only"])
    await shows(store, Target(words=["a"]), lambda p: p.delete(x.words).insert(x.words, "reborn"), words=["reborn"])


@ports("rename_shallow_prop", "rename_deep_prop")
async def test_rename(store: DocumentStore) -> None:
    await shows(store, Target(), lambda p: p.rename("String", x.another_string), string="text", another_string="text")
    renamed = Inner(number=5, another_string="deep")
    await shows(store, Target(), lambda p: p.rename("String", x.inner.another_string), inner=renamed)


@ports("remove_primitive_element", "remove_takes_the_first_match_by_default", "remove_repeated_primitive_elements")
async def test_remove(store: DocumentStore) -> None:
    await shows(store, Target(), lambda p: p.remove(x.number_array, 2), number_array=[1, 3])
    twice = Target(number_array=[1, 2, 3, 2])
    await shows(store, twice, lambda p: p.remove(x.number_array, 2), number_array=[1, 3, 2])
    await shows(store, twice, lambda p: p.remove(x.number_array, 2, every=True), number_array=[1, 3])


@ports(
    "remove_complex_element",
    "remove_complex_element_by_predicate",
    "remove_complex_elements_by_predicate",
    "remove_by_predicate_honours_remove_first",
    "remove_complex_nested_elements_by_predicate",
)
async def test_remove_objects(store: DocumentStore) -> None:
    target = Target()
    a, b, c, d = target.children
    await shows(store, target, lambda p: p.remove(x.children, b), children=[a, c, d])
    await shows(store, target, lambda p: p.remove_where(x.children, lambda i: i.id == c.id), children=[a, b, d])
    await shows(store, target, lambda p: p.remove_where(x.children, lambda i: i.id != b.id), children=[b, c, d])
    others: Change = lambda p: p.remove_where(x.children, lambda i: i.id != b.id, every=True)  # noqa: E731
    await shows(store, target, others, children=[b])
    first, second, third = target.nested_object.children
    await shows(
        store,
        target,
        lambda p: p.remove_where(x.nested_object.children, lambda i: i.id == second.id),
        nested_object=Nested(children=[first, third]),
    )


@ports(
    "remove_a_value_from_an_absent_member_leaves_the_document_unchanged",
    "remove_an_object_from_an_absent_member_leaves_the_document_unchanged",
    "remove_by_predicate_from_an_absent_member_leaves_the_document_unchanged",
)
@pytest.mark.parametrize("every", [False, True])
async def test_what_is_absent(store: DocumentStore, conninfo: str, every: bool) -> None:
    target, child = Target(), Child()
    await patched(store, target, lambda p: p.delete(x.optional_numbers).delete(x.optional_children).delete("String"))
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        query = "select data from mt_doc_target"
        before = await (await connection.execute(query)).fetchone()
        assert before is not None
        assert "OptionalNumbers" not in before[0]
        changes: list[Change] = [
            lambda p: p.remove(x.optional_numbers, 3, every=every),
            lambda p: p.remove(x.optional_children, child, every=every),
            lambda p: p.remove_where(x.optional_children, lambda i: i.id == child.id, every=every),
            # The released .NET functions lose the whole document here, so the save fails there.
            lambda p: p.rename("String", x.another_string),
            lambda p: p.duplicate(x.string, x.another_string, x.inner.string),
        ]
        for change in changes:
            async with store.lightweight_session() as session:
                change(session.patch(Target, target.id))
                await session.save_changes()
            assert await (await connection.execute(query)).fetchone() == before


@ports(
    "delete_redundant_property",
    "delete_redundant_nested_property",
    "delete_existing_property",
    "delete_property_from_many_documents",
)
async def test_delete(store: DocumentStore, conninfo: str) -> None:
    targets = [Target() for _ in range(15)]
    await persist(store, *targets, Target(color="Green"))
    async with store.lightweight_session() as session:
        session.patch_where(Target, x.color == "Blue").delete("String").delete("Inner.String").delete(x.nested_object)
        await session.save_changes()
    async with await psycopg.AsyncConnection.connect(conninfo) as connection:
        rows = await connection.execute(
            "select data ? 'String', data -> 'Inner' ? 'String', data ? 'NestedObject', data ? 'Inner', count(*) "
            "from mt_doc_target group by 1, 2, 3, 4 order by 5"
        )
        assert await rows.fetchall() == [(True, True, True, True, 1), (False, False, False, True, 15)]


@ports(
    "able_to_chain_patch_operations",
    "a_patch_commits_with_the_rest_of_the_unit_of_work",
    "a_patch_is_not_visible_until_it_commits",
)
async def test_unit_of_work(store: DocumentStore) -> None:
    await shows(store, Target(number=5), lambda p: p.set(x.number, 10).increment(x.number, 10), number=20)
    target, other = Target(number=1), Target()
    await persist(store, target)
    async with store.lightweight_session() as session:
        patch = session.patch(Target, target.id).increment(x.number)
        session.store(other)
        session.delete(other)
        patch.increment(x.number)
        assert (await loaded(store, target)).number == 1
        await session.save_changes()
        assert (await loaded(store, target)).number == 3
        await session.save_changes()
        assert (await loaded(store, target)).number == 3
        assert not await session.check_exists(Target, other.id)


@ports("a_patch_moves_the_version")
async def test_version_and_duplicated_fields(store: DocumentStore) -> None:
    shipment, other = Shipment(), Shipment()
    await persist(store, shipment, other)
    async with store.lightweight_session() as session:
        before, others = await session.metadata_for(shipment), await session.metadata_for(other)
        session.patch(Shipment, shipment.id).set(fields(Shipment).status, "two")
        await session.save_changes()
        after = await session.metadata_for(shipment)
        assert before is not None
        assert after is not None
        assert after.version != before.version
        assert after.last_modified != before.last_modified
        assert await session.metadata_for(other) == others
        # The condition uses the duplicated column.
        found = await session.query(Shipment).where(fields(Shipment).status == "two").to_list()
        assert [each.id for each in found] == [shipment.id]


@ports("a_patch_does_not_reach_a_soft_deleted_document")
async def test_soft_deleted(store: DocumentStore) -> None:
    gone, kept = Archivable(), Archivable()
    await persist(store, gone, kept)
    async with store.lightweight_session() as session:
        session.delete(gone)
        await session.save_changes()
        title = fields(Archivable).title
        session.patch(Archivable, gone.id).set(title, "changed")
        session.patch_where(Archivable, sa.true()).append_if_not_exists("Tags", "x").set(title, "new")
        await session.save_changes()
        found = await session.query(Archivable).include_deleted().to_list()
        assert {each.id: each.title for each in found} == {gone.id: "here", kept.id: "new"}


@ports(
    "an_empty_patch_by_id_alone_saves_nothing",
    "an_empty_patch_by_filter_alone_saves_nothing",
    "an_empty_patch_beside_other_work_leaves_that_work_to_save",
    "many_empty_patches_interleaved_with_other_work",
)
async def test_empty_patches(store: DocumentStore) -> None:
    widget, others = Widget(name="original", weight=1), [Widget(name=f"other {n}") for n in range(4)]
    await persist(store, widget)
    async with store.lightweight_session() as session:
        before = await session.metadata_for(widget)
        session.patch(Widget, widget.id)
        session.patch_where(Widget, w.name == "original")
        await session.save_changes()
        assert await session.metadata_for(widget) == before
        for other in others:
            session.patch(Widget, widget.id)
            session.store(other)
        session.patch(Widget, widget.id).increment(w.weight)
        session.patch(Widget, uuid4()).set(w.weight, 9)
        await session.save_changes()
    assert await load(store, widget.id) == widget.model_copy(update={"weight": 2})
    for other in others:
        assert await load(store, other.id) == other


async def test_tenants(marten_databases: MartenDatabases) -> None:
    options = StoreOptions(auto_create=AutoCreate.CREATE_ONLY, tenancy=TenancyStyle.CONJOINED)
    async with DocumentStore(marten_databases.new(options), options) as store:
        store.documents.register(Widget, duplicated=["weight"])
        widget = Widget()
        await persist(store, widget, tenant="a")
        await persist(store, widget, tenant="b")
        async with store.lightweight_session(tenant="a") as session:
            session.patch(Widget, widget.id).set(w.weight, 1)
            session.patch_where(Widget, sa.true()).increment(w.weight)
            await session.save_changes()
            assert await session.query(Widget).where(w.weight == 2).count() == 1
        async with store.query_session(tenant="b") as session:
            assert await session.load(Widget, widget.id) == widget


async def test_what_cannot_be_patched(store: DocumentStore) -> None:
    async with store.lightweight_session() as session:
        patch = session.patch(Target, uuid4())
        refused: list[tuple[Callable[[], object], str]] = [
            (lambda: patch.set(w.name, "x"), "cannot use a field of Widget"),
            (lambda: patch.set(x.id, uuid4()), "cannot be changed"),
            (lambda: patch.set("Id", uuid4()), "cannot be changed"),
            (lambda: patch.set(x, Target()), "not all of it"),
            (lambda: patch.set(5, 5), "not a part"),
            (lambda: patch.increment(x.string), "only a number"),
            (lambda: patch.increment(x.words), "only a number"),
            (lambda: patch.duplicate(x.number, x.number_by_key["a.b"]), "dot in a key"),
            (lambda: patch.append(x.number, 1), "only lists and dictionaries"),
            (lambda: patch.duplicate(x.number), "at least one"),
            (lambda: patch.remove_where(x.words, lambda i: i.like("a%")), "can only compare"),
            (lambda: patch.remove_where("Words", lambda i: i == "a"), "needs a list"),
            (lambda: session.patch_where(Target), "at least one condition"),
            (lambda: session.patch(Target, "text"), "id"),
        ]
        for change, message in refused:
            with pytest.raises(ConfigurationError, match=message):
                change()
        with pytest.raises(ValidationError):
            patch.set(x.number, "many")
        with pytest.raises(ValidationError):
            patch.append(x.number_array, "many")
        assert not patch


async def test_conditions_on_items(store: DocumentStore) -> None:
    children = [Child(name=name) for name in ("a", 'b"\\', "c", "d")]
    names = {
        "a": lambda i: i.name == "a",
        'b"\\': lambda i: i.name == 'b"\\',
        "c": lambda i: (i.name > "b") & ~(i.name == "d") & (i.name != 'b"\\'),
        "d": lambda i: (i.name == "d") | i.name.is_(None),
    }
    for name, condition in names.items():
        left = [child for child in children if child.name != name]
        change: Change = lambda p: p.remove_where(x.children, condition, every=True)  # noqa: B023, E731
        await shows(store, Target(children=children), change, children=left)
    await shows(
        store, Target(), lambda p: p.remove_where(x.number_array, lambda n: n >= 2, every=True), number_array=[1]
    )

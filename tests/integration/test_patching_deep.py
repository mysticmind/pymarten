"""Patches of what is deep inside of a document, or missing there."""

from collections.abc import AsyncIterator
from decimal import Decimal
from uuid import uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    DocumentSession,
    DocumentStore,
    Int64,
    JsonOptions,
    StoreOptions,
)
from tests.database import MartenDatabases
from tests.loose import fields

EXPRESSIONS = "PatchingTests.PatchExpressionTests"
REGRESSIONS = "PatchingTests.patching_regressions"


class Leaf(BaseModel):
    numbers: list[int] = []
    whole: int = 0
    large: Int64 = 0
    ratio: float = 0
    price: Decimal = Decimal(0)


class Branch(Leaf):
    leaf: Leaf | None = None
    names: list[str] = []


class Tree(Leaf):
    id: int
    branch: Branch = Branch()
    first_name: str | None = None
    last_name: str | None = None


class Shelf(BaseModel):
    id: int
    by_place: dict[str, Leaf] = {}
    total: int = 0


t, s = fields(Tree), fields(Shelf)


@pytest.fixture(params=Casing)
async def session(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentSession]:
    options = StoreOptions(
        schema=f"deep_{uuid4().hex}",
        auto_create=AutoCreate.CREATE_OR_UPDATE,
        json=JsonOptions(casing=request.param),
    )
    async with DocumentStore(marten_databases.empty(), options) as store, store.lightweight_session() as session:
        yield session


async def load(session: DocumentSession) -> Tree:
    await session.save_changes()
    tree = await session.load(Tree, 1)
    assert tree is not None
    return tree


@pytest.mark.baseline(
    *(
        f"{EXPRESSIONS}.increment_{kind}_with_default{deep}"
        for kind in ("decimal", "double", "float", "long")
        for deep in ("", "_deep")
    ),
    f"{EXPRESSIONS}.increment_int_with_explicit_interval",
    f"{EXPRESSIONS}.check_camel_case_serialized_property",
)
async def test_increments(session: DocumentSession) -> None:
    start = {"whole": 1, "large": 2**40, "ratio": 1.5, "price": Decimal("2.25")}
    session.store(Tree.model_validate({"id": 1, **start, "branch": {"leaf": start}}))
    await session.save_changes()
    for part in (t, t.branch.leaf):
        session.patch(Tree, 1).increment(part.whole, 5).increment(part.large).increment(part.ratio).increment(
            part.price
        )
    tree = await load(session)
    assert tree.branch.leaf is not None
    for leaf in (tree, tree.branch.leaf):
        assert (leaf.whole, leaf.large, leaf.ratio, leaf.price) == (6, 2**40 + 1, 2.5, Decimal("3.25"))


@pytest.mark.baseline(
    f"{EXPRESSIONS}.append_deep",
    f"{EXPRESSIONS}.append_if_not_exists_deep",
    f"{EXPRESSIONS}.insert_deep",
    f"{EXPRESSIONS}.insert_if_not_exists_deep",
)
async def test_deep_lists(session: DocumentSession) -> None:
    session.store(Tree(id=1, branch=Branch(leaf=Leaf(numbers=[1, 2]))))
    await session.save_changes()
    numbers = t.branch.leaf.numbers
    patch = session.patch(Tree, 1).append(numbers, 5).append_if_not_exists(numbers, 5).append_if_not_exists(numbers, 6)
    patch.insert(numbers, 7).insert(numbers, 0, 0).insert_if_not_exists(numbers, 7, 0).insert_if_not_exists(
        numbers, 8, 1
    )
    tree = await load(session)
    assert tree.branch.leaf == Leaf(numbers=[0, 8, 1, 2, 5, 6, 7])


@pytest.mark.baseline(
    f"{REGRESSIONS}.duplicate_of_a_member_the_document_does_not_hold",
    f"{REGRESSIONS}.rename_of_a_member_the_document_does_not_hold",
)
async def test_what_the_document_does_not_hold(session: DocumentSession) -> None:
    session.store(Tree(id=1, first_name="Ann"))
    await session.save_changes()
    session.patch(Tree, 1).delete(t.last_name)
    await session.save_changes()
    # As if the document were from before there was such a field.
    session.patch(Tree, 1).duplicate(t.last_name, t.first_name).rename("Unknown", t.first_name).append(t.numbers, 1)
    assert await load(session) == Tree(id=1, first_name="Ann", numbers=[1])


@pytest.mark.baseline(
    f"{REGRESSIONS}.empty_patches_spanning_more_than_one_page",
    f"{REGRESSIONS}.remove_by_predicate_resolves_aliases_in_the_json_path",
)
async def test_many_patches_with_empty_ones(session: DocumentSession) -> None:
    session.store(*(Tree(id=n, numbers=[1, 2, 3]) for n in range(1, 801)))
    await session.save_changes()
    for n in range(1, 801):
        patch = session.patch(Tree, n)
        if n % 7 == 0:
            patch.remove_where(t.numbers, lambda number: number > 1, every=True)
    await session.save_changes()
    trees = await session.query(Tree).order_by(t.id).to_list()
    assert [tree.numbers for tree in trees] == [[1] if n % 7 == 0 else [1, 2, 3] for n in range(1, 801)]


@pytest.mark.baseline(f"{REGRESSIONS}.increment_a_dotted_key", f"{REGRESSIONS}.set_and_delete_a_dotted_key")
async def test_a_key_with_a_dot(session: DocumentSession) -> None:
    session.store(Shelf(id=1, by_place={"north.east": Leaf(whole=1), "north": Leaf(whole=2)}))
    await session.save_changes()
    place = s.by_place["north.east"]
    session.patch(Shelf, 1).set(place.whole, 5).increment(place.whole, 2).append(place.numbers, 3).duplicate(
        place.whole, s.total
    )
    await session.save_changes()
    changed = Shelf(id=1, by_place={"north.east": Leaf(whole=7, numbers=[3]), "north": Leaf(whole=2)}, total=7)
    assert await session.load(Shelf, 1) == changed
    with pytest.raises(ConfigurationError, match="has a dot in a key"):
        session.patch(Shelf, 1).duplicate(s.total, place.whole)
    session.patch(Shelf, 1).delete(place)
    await session.save_changes()
    assert await session.load(Shelf, 1) == Shelf(id=1, by_place={"north": Leaf(whole=2)}, total=7)

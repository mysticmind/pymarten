"""Ports ``DocumentSessionCompliance``, ``DocumentDeleteCompliance``, ``DocumentIdentityAssignmentCompliance``, and
``DocumentLoadAndStoreCompliance``, whose typed ids are in ``test_typed_ids.py``."""

from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel

from pymarten import (
    ConfigurationError,
    DocumentAlreadyExistsError,
    DocumentNotFoundError,
    DocumentStore,
    Int64,
    fields,
)
from tests.compliance.widgets import Gadget, Widget, load, persist

LOAD = "DocumentLoadAndStoreCompliance"
SESSION = "DocumentSessionCompliance"
DELETE = "DocumentDeleteCompliance"
IDENTITY = "DocumentIdentityAssignmentCompliance"


class Numbered(BaseModel):
    id: int = 0


class BigNumbered(BaseModel):
    id: Int64 | None = None


@pytest.mark.baseline(
    "DocumentDbTests.storing_documents.persist_a_single_document",
)
@pytest.mark.compliance(
    f"{LOAD}.store_and_load_by_guid_identity",
    f"{LOAD}.the_object_overload_resolves_canonical_identities_too",
    f"{SESSION}.lightweight_session_round_trips_a_document",
    f"{SESSION}.a_query_session_can_read_every_document_type",
)
async def test_store_and_load_by_uuid(documents: DocumentStore) -> None:
    widget = Widget(name="Cog", color="blue", weight=11)
    await persist(documents, widget)
    await persist(documents, Gadget(id="gadget-boxed", kind="spanner"))
    async with documents.query_session() as session:
        assert await session.load(Widget, widget.id) == widget
        assert await session.load(Gadget, "gadget-boxed") == Gadget(id="gadget-boxed", kind="spanner")


@pytest.mark.compliance(f"{LOAD}.store_and_load_by_string_identity")
async def test_store_and_load_by_string(documents: DocumentStore) -> None:
    gadget = Gadget(id="gadget'42 %s", kind="ratchet", weight=3)
    await persist(documents, gadget)
    async with documents.query_session() as session:
        assert await session.load(Gadget, gadget.id) == gadget


@pytest.mark.compliance(
    f"{LOAD}.load_returns_null_for_a_missing_guid_identity",
    f"{LOAD}.load_returns_null_for_a_missing_string_identity",
    f"{LOAD}.load_many_with_no_ids_returns_an_empty_list",
)
async def test_missing_documents(documents: DocumentStore) -> None:
    async with documents.query_session() as session:
        assert await session.load(Widget, uuid4()) is None
        assert await session.load(Gadget, "nothing-here") is None
        assert await session.load_many(Widget, []) == []
        assert await session.load_many(Gadget, []) == []


@pytest.mark.baseline(
    "DocumentDbTests.document_identity_shared_store_regressions.try_to_load_a_guid_identified_type_with_wrong_type",
    "DocumentDbTests.document_identity_shared_store_regressions.try_to_load_a_guid_identified_type_with_wrong_type_async",
)
async def test_an_id_of_another_type_is_refused(documents: DocumentStore) -> None:
    async with documents.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="is not an id of Widget"):
            await session.load(Widget, "a-string")
        with pytest.raises(ConfigurationError, match="is not an id of Gadget"):
            session.delete(Gadget, uuid4())


@pytest.mark.compliance(f"{LOAD}.load_many_by_guid_returns_the_documents_that_exist")
async def test_load_many_by_uuid(documents: DocumentStore) -> None:
    a, b = Widget(name="A"), Widget(name="B")
    await persist(documents, a, b, Widget(name="Not asked for"))
    async with documents.query_session() as session:
        loaded = await session.load_many(Widget, [b.id, uuid4(), a.id, b.id])
    assert sorted(widget.name for widget in loaded) == ["A", "B"]


@pytest.mark.compliance(f"{LOAD}.load_many_by_string_returns_the_documents_that_exist")
async def test_load_many_by_string(documents: DocumentStore) -> None:
    await persist(documents, *(Gadget(id=f"many-{i}") for i in (1, 2, 3)))
    async with documents.query_session() as session:
        loaded = await session.load_many(Gadget, ["many-2", "nothing-here", "many-1", "many-2"])
    assert sorted(gadget.id for gadget in loaded) == ["many-1", "many-2"]


@pytest.mark.compliance(f"{LOAD}.load_many_is_not_bounded_by_a_query_parameter_ceiling")
@pytest.mark.compliance(f"{LOAD}.store_accepts_many_documents_in_one_call")
async def test_thousands_of_documents(documents: DocumentStore) -> None:
    widgets = [Widget(name=f"W{i}") for i in range(2_500)]
    await persist(documents, *widgets)
    async with documents.query_session() as session:
        loaded = await session.load_many(Widget, [widget.id for widget in widgets])
    assert {widget.id: widget for widget in loaded} == {widget.id: widget for widget in widgets}


@pytest.mark.compliance(f"{LOAD}.storing_an_existing_identity_overwrites_it")
async def test_storing_overwrites(documents: DocumentStore) -> None:
    widget = Widget(name="Original", weight=1)
    await persist(documents, widget)
    await persist(documents, Widget(id=widget.id, name="Replacement", weight=2))
    async with documents.query_session() as session:
        [loaded] = await session.query(Widget).to_list()
    assert loaded == Widget(id=widget.id, name="Replacement", weight=2)


@pytest.mark.compliance(f"{LOAD}.storing_the_same_identity_twice_within_one_session_keeps_the_last_write")
async def test_the_last_write_in_a_session_wins(documents: DocumentStore) -> None:
    widget_id = uuid4()
    await persist(documents, Widget(id=widget_id, name="First"), Widget(id=widget_id, name="Last"))
    loaded = await load(documents, widget_id)
    assert loaded is not None
    assert loaded.name == "Last"


@pytest.mark.compliance(
    f"{SESSION}.changes_are_invisible_until_save_changes",
    f"{SESSION}.sessions_are_independent_units_of_work",
    f"{LOAD}.a_writable_session_can_read_as_well_as_write",
)
async def test_sessions_are_separate_units_of_work(documents: DocumentStore) -> None:
    first, second = Widget(name="One"), Widget(name="Two")
    async with documents.lightweight_session() as one, documents.lightweight_session() as two:
        one.store(first)
        two.store(second)
        assert await two.load(Widget, first.id) is None
        await one.save_changes()
        assert await two.load(Widget, first.id) == first
        assert await one.load(Widget, second.id) is None
        await two.save_changes()
    assert await load(documents, second.id) == second


@pytest.mark.compliance(f"{SESSION}.abandoning_a_session_without_saving_discards_the_work")
async def test_unsaved_work_is_discarded(documents: DocumentStore) -> None:
    widget = Widget(name="Never saved")
    async with documents.lightweight_session() as session:
        session.store(widget)
    async with documents.lightweight_session() as session:
        session.store(widget)
        session.eject_all_pending_changes()
        await session.save_changes()
    assert await load(documents, widget.id) is None


@pytest.mark.compliance(
    f"{SESSION}.save_changes_with_no_pending_work_is_a_no_op",
    f"{SESSION}.saving_twice_does_not_replay_the_first_batch",
)
async def test_each_change_is_saved_once(documents: DocumentStore) -> None:
    widget = Widget(name="First")
    async with documents.lightweight_session() as session:
        await session.save_changes()
        session.insert(widget)
        await session.save_changes()
        await session.save_changes()  # Would insert it again.
        session.store(widget.model_copy(update={"name": "Second"}))
        await session.save_changes()
    loaded = await load(documents, widget.id)
    assert loaded is not None
    assert loaded.name == "Second"


async def test_inserting_an_existing_document_fails(documents: DocumentStore) -> None:
    widget, other = Widget(name="Original"), Widget(name="Same save")
    await persist(documents, widget)
    async with documents.lightweight_session() as session:
        session.insert(other, widget)
        with pytest.raises(DocumentAlreadyExistsError, match=str(widget.id)):
            await session.save_changes()
    assert await load(documents, other.id) is None


async def test_update_needs_an_existing_document(documents: DocumentStore) -> None:
    widget = Widget(name="Original")
    await persist(documents, widget)
    async with documents.lightweight_session() as session:
        widget.name = "Changed"
        session.update(widget)
        await session.save_changes()
        assert await session.load(Widget, widget.id) == widget
        session.update(Widget())
        with pytest.raises(DocumentNotFoundError):
            await session.save_changes()


@pytest.mark.compliance(
    f"{DELETE}.delete_by_entity",
    f"{DELETE}.delete_by_guid_identity",
    f"{DELETE}.delete_is_not_applied_until_save_changes",
)
@pytest.mark.parametrize("by_id", [True, False])
async def test_delete(documents: DocumentStore, *, by_id: bool) -> None:
    doomed, kept = Widget(name="Doomed"), Widget(name="Kept")
    await persist(documents, doomed, kept)
    async with documents.lightweight_session() as session:
        if by_id:
            session.delete(Widget, doomed.id)
        else:
            session.delete(doomed)
        assert await load(documents, doomed.id) == doomed
        await session.save_changes()
    assert await load(documents, doomed.id) is None
    assert await load(documents, kept.id) == kept


@pytest.mark.compliance(f"{DELETE}.delete_by_string_identity", f"{DELETE}.deleting_a_missing_identity_is_a_no_op")
async def test_delete_by_string_and_delete_nothing(documents: DocumentStore) -> None:
    await persist(documents, Gadget(id="gadget-doomed"))
    async with documents.lightweight_session() as session:
        session.delete(Gadget, "gadget-doomed")
        session.delete(Gadget, "never-existed")
        session.delete(Widget, uuid4())
        await session.save_changes()
        assert await session.load(Gadget, "gadget-doomed") is None


@pytest.mark.compliance(
    f"{DELETE}.delete_where_removes_only_the_matching_documents",
    f"{DELETE}.delete_where_matches_documents_the_session_never_loaded",
    f"{DELETE}.delete_where_is_not_applied_until_save_changes",
    f"{DELETE}.delete_where_matching_nothing_is_a_no_op",
    f"{DELETE}.delete_only_touches_the_named_document_type",
)
async def test_delete_where(documents: DocumentStore) -> None:
    w = fields(Widget)
    await persist(documents, Widget(color="blue", weight=100), Widget(color="red", weight=100), Widget(color="red"))
    await persist(documents, Gadget(id="gadget-1", weight=100))
    async with documents.lightweight_session() as session:
        session.delete_where(Widget, w.color == "chartreuse")
        session.delete_where(Widget, w.color == "red", w.weight > 50)
        assert await session.query(Widget).count() == 3
        await session.save_changes()
        assert sorted(await session.query(Widget).select(w.color, w.weight).to_list()) == [("blue", 100), ("red", 0)]
        assert await session.load(Gadget, "gadget-1") is not None


@pytest.mark.compliance(
    f"{IDENTITY}.store_assigns_a_new_guid_when_the_id_is_empty",
    f"{IDENTITY}.store_preserves_an_explicitly_set_guid",
    f"{IDENTITY}.many_guids_assigned_in_one_session_are_distinct",
)
async def test_empty_uuids_are_assigned(documents: DocumentStore) -> None:
    class Late(BaseModel):
        id: UUID | None = None

    known = uuid4()
    late = [Late(id=known), Late(id=UUID(int=0)), *(Late() for _ in range(5))]
    async with documents.lightweight_session() as session:
        session.store(*late)
        ids = [document.id for document in late]
        await session.save_changes()
        assert len({*ids, None, UUID(int=0)}) == 9
        assert ids[0] == known
        assert await session.query(Late).count() == 7


@pytest.mark.compliance(
    f"{IDENTITY}.an_int_identity_left_at_zero_is_assigned",
    f"{IDENTITY}.a_long_identity_left_at_zero_is_assigned",
    f"{IDENTITY}.sequential_ids_are_generated",
)
async def test_integers_are_assigned_when_saving(documents: DocumentStore) -> None:
    small, big = [Numbered() for _ in range(3)], [BigNumbered(id=70), *(BigNumbered() for _ in range(1_002))]
    async with documents.lightweight_session() as session:
        session.store(*small, *big)
        await session.save_changes()
        assert [document.id for document in small] == [1, 2, 3]
        assert [document.id for document in big] == [70, *range(1, 1_003)]
        assert await session.load(BigNumbered, 1_002) == BigNumbered(id=1_002)


async def test_a_string_id_must_be_given(documents: DocumentStore) -> None:
    async with documents.lightweight_session() as session:
        with pytest.raises(ConfigurationError, match="needs an id"):
            session.store(Gadget(id=""))

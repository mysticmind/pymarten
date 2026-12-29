"""Samples for the pages about documents."""

from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Annotated, Any
from uuid import UUID, uuid7

import psycopg
import pytest
import sqlalchemy
from psycopg import IsolationLevel
from pydantic import BaseModel, Field, RootModel

from pymarten import (
    BinaryData,
    BulkInsertMode,
    Concurrency,
    ConcurrencyError,
    DocumentAlreadyExistsError,
    DocumentDefaults,
    DocumentNotFoundError,
    DocumentStore,
    Hilo,
    Int64,
    Metadata,
    SessionOptions,
    StoreOptions,
    col,
    fields,
)


# region sample_document
class Address(BaseModel):
    street: str
    city: str


class Customer(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    address: Address | None = None
    tags: list[str] = []
    visits: int = 0


# endregion


# region sample_identity_types
class Invoice(BaseModel):
    id: int | None = None  # Counted by the store, when the document is saved.
    total: int


class Country(BaseModel):
    id: str  # You choose it.
    name: str


class ProductId(RootModel[UUID], frozen=True):
    """A type of its own, so that nobody passes the id of something else."""


class Product(BaseModel):
    id: ProductId = Field(default_factory=lambda: ProductId(uuid7()))
    name: str


# endregion


class Ticket(BaseModel):
    id: str | None = None
    subject: str


class Meter(BaseModel):
    id: Int64 | None = None
    place: str


class Page(BaseModel):
    slug: str
    title: str


@pytest.fixture
async def store(dsn: str, options: StoreOptions) -> AsyncIterator[DocumentStore]:
    async with DocumentStore(dsn, options) as store:
        yield store


async def test_storing(store: DocumentStore) -> None:
    # region sample_store
    customer = Customer(name="Alice", address=Address(street="1 Beach Road", city="Berlin"))
    async with store.lightweight_session() as session:
        session.store(customer)  # new or not
        await session.save_changes()
    # endregion

    # region sample_insert_and_update
    async with store.lightweight_session() as session:
        session.insert(Country(id="cz", name="Czech Republic"))  # must be new
        await session.save_changes()

        session.update(Country(id="cz", name="Czechia"))  # must exist
        await session.save_changes()
    # endregion

    async with store.lightweight_session() as session:
        session.insert(Country(id="cz", name="Czech Republic"))
        with pytest.raises(DocumentAlreadyExistsError):
            await session.save_changes()
        session.eject_all_pending_changes()
        session.update(Country(id="xx", name="Nowhere"))
        with pytest.raises(DocumentNotFoundError):
            await session.save_changes()

    # region sample_load
    async with store.query_session() as session:
        found = await session.load(Customer, customer.id)  # None if there is none
        countries = await session.load_many(Country, ["cz", "uk"])  # those that exist
        known = await session.check_exists(Country, "uk")
        text = await session.load_json(Country, "cz")
    # endregion
    assert found == customer
    assert countries == [Country(id="cz", name="Czechia")]
    assert not known
    assert text is not None
    assert "Czechia" in text


async def test_identities(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_identity_options
    store.documents.register(Page, id_field="slug")
    store.documents.register(Ticket, identity_key=True)  # "ticket/1", "ticket/2", ...
    store.documents.register(Meter, hilo=Hilo(max_lo=100))
    # endregion
    async with store, store.lightweight_session() as session:
        # region sample_assigned_ids
        invoice, ticket = Invoice(total=100), Ticket(subject="No tea")
        session.store(invoice, ticket)
        await session.save_changes()
        assert (invoice.id, ticket.id) == (1, "ticket/1")
        # endregion
        product, meter = Product(name="tea"), Meter(place="attic")
        session.store(product, meter, Page(slug="about", title="About us"))
        await session.save_changes()
        assert await session.load(Product, product.id) == product
        assert await session.load(Page, "about") == Page(slug="about", title="About us")
        assert meter.id == 1
        # region sample_reset_hilo
        await store.reset_hilo_sequence_floor(Invoice, 50_000)
        # endregion


async def test_sessions(store: DocumentStore) -> None:
    customer = Customer(name="Alice")
    async with store.lightweight_session() as session:
        session.store(customer)
        await session.save_changes()

    # region sample_identity_session
    async with store.identity_session() as session:
        first = await session.load(Customer, customer.id)
        second = await session.load(Customer, customer.id)
        assert first is second
    # endregion

    # region sample_dirty_tracked_session
    async with store.dirty_tracked_session() as session:
        loaded = await session.load(Customer, customer.id)
        assert loaded is not None
        loaded.visits += 1
        await session.save_changes()  # There is no need for session.store.
    # endregion

    async with store.lightweight_session() as session:
        # region sample_pending_changes
        session.store(customer)
        session.delete(Country, "xx")
        changes = session.pending_changes
        print(changes.updated, changes.deleted)

        session.eject(customer)  # Forget one document, ...
        session.eject_all_of_type(Country)  # ... all of a type, ...
        session.eject_all_pending_changes()  # ... or everything.
        # endregion
        assert not session.pending_changes.updated

    # region sample_use_identity_map_for
    async with store.lightweight_session() as session:
        session.use_identity_map_for(Customer)
        assert await session.load(Customer, customer.id) is await session.load(Customer, customer.id)
    # endregion


async def test_session_options(store: DocumentStore, dsn: str) -> None:
    customer = Customer(name="Alice")
    # region sample_session_options
    limited = SessionOptions(timeout=timedelta(seconds=5), isolation=IsolationLevel.SERIALIZABLE)
    async with store.lightweight_session(options=limited) as session:
        session.store(customer)
        await session.save_changes()
    # endregion
    async with await psycopg.AsyncConnection.connect(dsn, autocommit=True) as setup:
        await setup.execute("create table audit (note text)")

    # region sample_own_connection
    async with await psycopg.AsyncConnection.connect(dsn) as connection:
        await connection.execute("insert into audit (note) values ('customer changed')")
        async with store.lightweight_session(options=SessionOptions(connection=connection)) as session:
            session.store(customer)
            await session.save_changes()
        await connection.commit()  # Both or nothing: the transaction is yours.
    # endregion

    # region sample_transaction_participant
    async def note(connection: psycopg.AsyncConnection[Any]) -> None:
        await connection.execute("insert into audit (note) values ('saved')")

    async def tell() -> None:
        print("The transaction is committed.")

    async with store.lightweight_session() as session:
        session.store(customer)
        session.add_transaction_participant(note, after_commit=tell)
        await session.save_changes()
    # endregion
    async with await psycopg.AsyncConnection.connect(dsn) as connection:
        assert await (await connection.execute("select count(*) from audit")).fetchone() == (2,)


# region sample_soft_deleted_model
class Comment(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    text: str
    deleted: bool = False
    deleted_at: datetime | None = None


# endregion


async def test_deletes(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_soft_deletes
    store.documents.register(Comment, soft_deleted=True)
    # endregion
    async with store, store.lightweight_session() as session:
        customers = [Customer(name="Alice"), Customer(name="Bob", visits=1), Customer(name="Carol")]
        session.store(*customers)
        await session.save_changes()
        customer, customer_id = customers[0], customers[1].id
        # region sample_delete
        c = fields(Customer)
        session.delete(customer)
        session.delete(Customer, customer_id)
        session.delete_where(Customer, c.visits == 0, c.name.startswith("C"))
        await session.save_changes()
        # endregion
        assert await session.query(Customer).count() == 0

        comment = Comment(text="Nice!")
        session.store(comment)
        await session.save_changes()
        # region sample_soft_delete
        session.delete(comment)
        await session.save_changes()

        t = fields(Comment)
        assert await session.query(Comment).count() == 0
        assert await session.query(Comment).include_deleted().count() == 1
        [found] = await session.query(Comment).only_deleted().to_list()
        assert found.deleted

        session.undo_delete_where(Comment, t.id == comment.id)
        await session.save_changes()
        # endregion
        assert await session.query(Comment).count() == 1
        yesterday = datetime.now().astimezone() - timedelta(days=1)
        # region sample_hard_delete
        session.hard_delete(Comment, comment.id)
        session.hard_delete_where(Comment, col(t.deleted_at) < yesterday)
        await session.save_changes()
        # endregion
        # region sample_deleted_since
        recent = await session.query(Comment).deleted_since(yesterday).to_list()
        old = await session.query(Comment).deleted_before(yesterday).to_list()
        # endregion
        assert recent == old == []


# region sample_versioned_models
class Account(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    balance: int
    version: UUID | None = None


class Contract(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    text: str
    version: int = 0


# endregion


async def test_concurrency(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_concurrency
    store.documents.register(Account, concurrency=Concurrency.OPTIMISTIC)
    store.documents.register(Contract, concurrency=Concurrency.REVISIONS)
    # endregion
    account, contract = Account(balance=10), Contract(text="Draft")
    async with store:
        async with store.lightweight_session() as session:
            session.store(account, contract)
            await session.save_changes()

        # region sample_optimistic_concurrency
        async with store.lightweight_session() as mine, store.lightweight_session() as theirs:
            my_account = await mine.load(Account, account.id)
            their_account = await theirs.load(Account, account.id)
            assert my_account is not None
            assert their_account is not None

            theirs.store(their_account.model_copy(update={"balance": 20}))
            await theirs.save_changes()

            mine.store(my_account.model_copy(update={"balance": 5}))
            with pytest.raises(ConcurrencyError):  # Load it again, and decide anew.
                await mine.save_changes()
        # endregion

        async with store.lightweight_session() as session:
            found = await session.load(Account, account.id)
            assert found is not None
            version = session.version_for(found)
            assert isinstance(version, UUID)
            # region sample_expected_version
            found.balance = 30
            session.update_expected_version(found, version)  # for a version that you got from elsewhere
            session.assert_expected_version(Contract, contract.id, 1)  # also depends on this one
            await session.save_changes()
            # endregion

            # region sample_revisions
            contract.text = "Final"
            session.update_revision(contract, 2)  # fails unless 2 is higher than what is stored
            await session.save_changes()

            session.try_update_revision(contract, 2)  # does nothing in that case
            await session.save_changes()
            # endregion

            # region sample_delete_expected_version
            session.delete_expected_version(Contract, contract.id, 2)
            await session.save_changes()
            # endregion
            assert await session.load(Contract, contract.id) is None

        # region sample_without_version_checks
        async with store.lightweight_session(options=SessionOptions(check_versions=False)) as session:
            session.store(Account(id=account.id, balance=0))
            await session.save_changes()
        # endregion


# region sample_metadata_fields
class Order(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    item: str
    created_at: Annotated[datetime | None, Metadata.CREATED_AT] = None
    changed_at: Annotated[datetime | None, Metadata.LAST_MODIFIED] = None
    changed_by: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None


# endregion


async def test_metadata(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_metadata_registration
    store.documents.register(Country, metadata=True)  # everything
    store.documents.register(Customer, metadata=[Metadata.CREATED_AT, Metadata.CORRELATION_ID])
    # endregion
    async with store, store.lightweight_session() as session:
        # region sample_session_metadata
        session.metadata.last_modified_by = "alice"
        session.metadata.correlation_id = "request-17"
        session.metadata.headers["source"] = "import"

        order = Order(item="tea")
        session.store(order, Country(id="cz", name="Czech Republic"))
        await session.save_changes()
        assert order.changed_by == "alice"
        # endregion

        # region sample_metadata_for
        country = await session.load(Country, "cz")
        assert country is not None
        metadata = await session.metadata_for(country)
        assert metadata is not None
        print(metadata.last_modified, metadata.version, metadata.headers)
        # endregion
        assert metadata.headers == {"source": "import"}

        yesterday = datetime.now().astimezone() - timedelta(days=1)
        # region sample_query_metadata
        o = fields(Order)
        await session.query(Order).where(o.changed_by == "alice").order_by(o.changed_at).to_list()
        await session.query(Order).modified_since(yesterday).created_since(yesterday).to_list()
        await session.query(Order).modified_before(yesterday).to_list()
        # endregion
        assert await session.query(Order).created_before(yesterday).to_list() == []


# region sample_binary_document
class Photo(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    name: str
    content: BinaryData = None


# endregion


async def test_binary_documents(store: DocumentStore) -> None:
    # region sample_store_binary
    photo = Photo(name="cat.jpg", content=b"\xff\xd8...")
    async with store.lightweight_session() as session:
        session.store(photo)
        await session.save_changes()
        loaded = await session.load(Photo, photo.id)
        assert loaded is not None
        assert loaded.content == b"\xff\xd8..."
    # endregion


async def test_patching(store: DocumentStore) -> None:
    customer = Customer(name="Alice", address=Address(street="1 Beach Road", city="Berlin"), tags=["new"])
    async with store.lightweight_session() as session:
        session.store(customer)
        await session.save_changes()
        # region sample_patch
        c = fields(Customer)
        session.patch(Customer, customer.id).set(c.name, "Alice K.").increment(c.visits).append(c.tags, "vip")
        await session.save_changes()
        # endregion
        # region sample_patch_where
        session.patch_where(Customer, c.visits > 0).append_if_not_exists(c.tags, "regular").remove(c.tags, "new")
        await session.save_changes()
        # endregion
        found = await session.load(Customer, customer.id)
        assert found is not None
        assert (found.name, found.visits, found.tags) == ("Alice K.", 1, ["vip", "regular"])
        # region sample_patch_shape
        everyone = session.patch_where(Customer, sqlalchemy.true())
        everyone.rename("NickName", c.name)  # Name now has what was stored under NickName.
        everyone.insert(c.tags, "first", 0)
        everyone.remove_where(c.tags, lambda tag: tag == "regular", every=True)
        session.eject_all_pending_changes()
        # endregion


async def test_bulk_insert(store: DocumentStore) -> None:
    # region sample_bulk_insert
    customers = (Customer(name=f"Customer {number}") for number in range(10_000))
    count = await store.bulk_insert(customers)
    # endregion
    assert count == 10_000
    # region sample_bulk_insert_mode
    await store.bulk_insert([Country(id="cz", name="Czech Republic")], BulkInsertMode.OVERWRITE_EXISTING)
    # endregion


async def test_sequences_and_sql(dsn: str, options: StoreOptions) -> None:
    # region sample_sequence
    options = replace(
        options,
        schema_objects=(
            "create sequence {schema}.invoice_numbers start 1000",
            "create table {schema}.stock (item text, left_over int)",
        ),
    )
    store = DocumentStore(dsn, options)
    await store.storage.apply_all_configured_changes_to_database()

    async with store, store.lightweight_session() as session:
        number = await session.next_sequence_value("public.invoice_numbers")
        # endregion
        assert number == 1000
        item = "tea"
        # region sample_queue_sql
        session.store(Order(item=item))
        session.queue_sql(t"update stock set left_over = left_over - 1 where item = {item}")
        await session.save_changes()  # one transaction
        # endregion


async def test_initial_data(dsn: str, options: StoreOptions) -> None:
    # region sample_initial_data
    async def add_countries(store: DocumentStore) -> None:
        async with store.lightweight_session() as session:
            session.store(Country(id="cz", name="Czech Republic"), Country(id="uk", name="United Kingdom"))
            await session.save_changes()

    options = replace(options, initial_data=(add_countries,))
    async with DocumentStore(dsn, options) as store:
        await store.populate_initial_data()
        # endregion
        async with store.query_session() as session:
            assert await session.query(Country).count() == 2
        # region sample_reset_all_data
        await store.reset_all_data()  # in tests: deletes everything, and adds the initial data again
        # endregion


async def test_defaults(dsn: str, options: StoreOptions) -> None:
    # region sample_document_defaults
    options = replace(options, document_defaults=DocumentDefaults(soft_deleted=True, metadata=True))
    store = DocumentStore(dsn, options)
    store.documents.register(Country, soft_deleted=False)  # an exception
    # endregion
    store.documents.register(Customer)
    usage = {each.model: each.soft_deleted for each in store.describe_documents()}
    assert (usage[Customer], usage[Country]) == (True, False)


# region sample_hierarchy
class Vehicle(BaseModel):
    id: UUID = Field(default_factory=uuid7)
    plate: str


class Car(Vehicle):
    seats: int


class Truck(Vehicle):
    payload: int


# endregion


async def test_hierarchies(dsn: str, options: StoreOptions) -> None:
    store = DocumentStore(dsn, options)
    # region sample_register_hierarchy
    store.documents.register(Vehicle, subclasses=[Car, Truck])
    # endregion
    async with store, store.lightweight_session() as session:
        # region sample_query_hierarchy
        session.store(Car(plate="TN-01", seats=5), Truck(plate="TN-02", payload=900))
        await session.save_changes()

        everything = await session.query(Vehicle).order_by(fields(Vehicle).plate).to_list()
        assert [type(each) for each in everything] == [Car, Truck]

        t = fields(Truck)
        big = await session.query(Truck).where(t.payload > 500).to_list()
        # endregion
        assert [each.plate for each in big] == ["TN-02"]


async def test_storage_settings(dsn: str, options: StoreOptions) -> None:
    # region sample_storage_settings
    store = DocumentStore(dsn, replace(options, schema="shop"))
    store.documents.register(
        Customer,
        alias="client",  # The table is mt_doc_client.
        schema="crm",
        storage_parameters={"fillfactor": 90},
    )
    # endregion
    # region sample_describe_documents
    for usage in store.describe_documents():
        print(usage.model.__name__, usage.schema, usage.table, usage.indexes)
    # endregion
    [found] = [usage for usage in store.describe_documents() if usage.model is Customer]
    assert (found.schema, found.table) == ("crm", "mt_doc_client")
    async with store, store.lightweight_session() as session:
        session.store(Customer(name="Alice"))
        await session.save_changes()

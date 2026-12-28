"""Metadata on the fields of documents is the same on both sides."""

from datetime import UTC, datetime, timedelta
from typing import Annotated, Any

from pydantic import BaseModel

from pymarten import AutoCreate, DocumentStore, Index, Metadata, StoreOptions, TenancyStyle
from tests.compat.test_migrations import Schemas, schemas
from tests.loose import fields

__all__ = ["schemas"]


NEVER = datetime(1, 1, 1, tzinfo=UTC)


class Dossier(BaseModel):
    id: str
    changed_at: Annotated[datetime, Metadata.LAST_MODIFIED] = NEVER
    created_at: Annotated[datetime, Metadata.CREATED_AT] = NEVER
    correlation: Annotated[str | None, Metadata.CORRELATION_ID] = None
    causation: Annotated[str | None, Metadata.CAUSATION_ID] = None
    changed_by: Annotated[str | None, Metadata.LAST_MODIFIED_BY] = None
    headers: Annotated[dict[str, Any] | None, Metadata.HEADERS] = None
    owner: Annotated[str | None, Metadata.TENANT_ID] = None
    gone: Annotated[bool, Metadata.DELETED] = False


class Folder(BaseModel):
    id: str


m = fields(Dossier)


async def test_metadata(schemas: Schemas) -> None:
    def dotnet(schema: str, step: str | None = None) -> dict[str, Any]:
        settings: Any = {"start": step} if step else {}
        return schemas._bridge("metadata", schemas.conninfo, options, schema=schema, **settings)

    options = StoreOptions(schema=schemas.ours, auto_create=AutoCreate.CREATE_OR_UPDATE)
    async with DocumentStore(schemas.conninfo, options) as store:
        store.documents.register(
            Dossier, tenancy=TenancyStyle.CONJOINED, soft_deleted=True, indexes=[Index("changed_by")]
        )
        store.documents.register(Folder, metadata=[Metadata.CREATED_AT])
        async with store.lightweight_session() as session:
            session.metadata.correlation_id = "from Python"
            session.metadata.last_modified_by = "python"
            session.metadata.headers["Region"] = "in"
            session.store(Folder(id="python"))
            session.for_tenant("acme").store(Dossier(id="python", changed_by="nobody"))
            await session.save_changes()

        found = dotnet(schemas.ours, "store")
        assert (found["by_python"], found["jottings"]) == (["python"], 2)
        for memo, by, correlation, causation, region in zip(
            found["memos"],
            ("dotnet", "python"),
            ("from .NET", "from Python"),
            ("a request", None),
            ("eu", "in"),
            strict=True,
        ):
            assert (memo["Id"], memo["ChangedBy"], memo["Owner"], memo["Gone"]) == (by, by, "acme", False)
            assert (memo["Correlation"], memo["Causation"], memo["Headers"]) == (
                correlation,
                causation,
                {"Region": region},
            )
            assert datetime.now(UTC) - datetime.fromisoformat(memo["CreatedAt"]) < timedelta(minutes=1)

        async with store.query_session(tenant="acme") as reader:
            memos = await reader.query(Dossier).order_by(m.id).to_list()
            assert [memo.model_dump(mode="json") for memo in memos] == [
                {
                    "id": memo["Id"],
                    "changed_at": mine.changed_at.isoformat().replace("+00:00", "Z"),
                    "created_at": mine.created_at.isoformat().replace("+00:00", "Z"),
                    "correlation": memo["Correlation"],
                    "causation": memo["Causation"],
                    "changed_by": memo["ChangedBy"],
                    "headers": memo["Headers"],
                    "owner": memo["Owner"],
                    "gone": False,
                }
                for memo, mine in zip(found["memos"], memos, strict=True)
            ]
            assert [memo.created_at for memo in memos] == [
                datetime.fromisoformat(memo["CreatedAt"]) for memo in found["memos"]
            ]
            assert await reader.query(Dossier).where(m.changed_by == "dotnet").select(m.id).to_list() == ["dotnet"]
            assert await reader.query(Dossier).where(m.headers["Region"] == "eu").select(m.id).to_list() == ["dotnet"]
        await store.storage.assert_database_matches_configuration()

    dotnet(schemas.theirs, "store")
    assert schemas.describe(schemas.ours) == schemas.describe(schemas.theirs)

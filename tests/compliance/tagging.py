"""Tags, events and stores that the suites for tags share."""

from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import BaseModel, RootModel

from pymarten import (
    AutoCreate,
    DocumentStore,
    Event,
    NewEvent,
    StoreOptions,
    StreamIdentity,
    TagQuery,
    TagStorage,
    TenancyStyle,
    applies,
)


def ports(suite: str, *names: str) -> pytest.MarkDecorator:
    return pytest.mark.compliance(*(f"{suite}Compliance.{name}" for name in names))


class StudentId(RootModel[UUID]):
    pass


class CourseId(RootModel[UUID]):
    pass


class StudentEnrolled(BaseModel):
    student: str
    course: str = "Math"


class AssignmentSubmitted(BaseModel):
    assignment: str
    score: int = 90


class StudentDropped(BaseModel):
    reason: str


class StudentGraded(BaseModel):
    student_id: StudentId
    course_id: CourseId
    grade: int


class Enrollment(BaseModel):
    id: UUID
    student: str = ""
    course: str = ""
    assignments: list[str] = []
    is_dropped: bool = False

    @applies
    def on_enrolled(self, event: StudentEnrolled) -> None:
        self.student, self.course = event.student, event.course

    @applies
    def on_submitted(self, event: AssignmentSubmitted) -> None:
        self.assignments.append(event.assignment)

    @applies
    def on_dropped(self, _: StudentDropped) -> None:
        self.is_dropped = True


class CourseLoad(BaseModel):
    """Has no id, because it is only built for boundaries."""

    enrollments: int = 0
    assignments: int = 0

    @applies
    def on_enrolled(self, _: StudentEnrolled) -> None:
        self.enrollments += 1

    @applies
    def on_submitted(self, _: AssignmentSubmitted) -> None:
        self.assignments += 1

    @applies
    def on_dropped(self, _: StudentDropped) -> None:
        self.enrollments -= 1


def new_student() -> StudentId:
    return StudentId(uuid4())


def new_course() -> CourseId:
    return CourseId(uuid4())


def tagged(data: BaseModel, *tags: RootModel[Any]) -> NewEvent[Any]:
    return NewEvent(data, tags=tags)


class TagStores:
    """Opens stores that have a schema of their own."""

    def __init__(self, conninfo: str, tag_storage: TagStorage) -> None:
        self._conninfo = conninfo
        self.tag_storage = tag_storage

    @asynccontextmanager
    async def open(
        self,
        register: Callable[[DocumentStore], object],
        *,
        stream_identity: StreamIdentity = StreamIdentity.GUID,
        tenancy: TenancyStyle = TenancyStyle.SINGLE,
        **options: Any,  # noqa: ANN401
    ) -> AsyncIterator[DocumentStore]:
        store = DocumentStore(
            self._conninfo,
            StoreOptions(
                schema=f"tags_{uuid4().hex}",
                auto_create=AutoCreate.CREATE_OR_UPDATE,
                stream_identity=stream_identity,
                tenancy=tenancy,
                tag_storage=self.tag_storage,
                **options,
            ),
        )
        register(store)
        async with store:
            yield store


async def append(
    store: DocumentStore,
    data: BaseModel | NewEvent[Any],
    *tags: RootModel[Any],
    stream: UUID | str | None = None,
    tenant: str | None = None,
) -> Any:  # noqa: ANN401
    """Append one event in a session of its own. Returns the stream."""
    stream_id = stream if stream is not None else uuid4()
    async with store.lightweight_session(tenant=tenant) as session:
        session.events.append(stream_id, tagged(data, *tags) if isinstance(data, BaseModel) else data)
        await session.save_changes()
    return stream_id


async def find(
    store: DocumentStore, query: TagQuery | RootModel[Any], *, tenant: str | None = None, include_tags: bool = False
) -> list[Event[Any]]:
    async with store.query_session(tenant=tenant) as session:
        tags = query if isinstance(query, TagQuery) else TagQuery(query)
        return await session.events.query_by_tags(tags, include_tags=include_tags)


async def count(store: DocumentStore, query: TagQuery | RootModel[Any], *, tenant: str | None = None) -> int:
    return len(await find(store, query, tenant=tenant))

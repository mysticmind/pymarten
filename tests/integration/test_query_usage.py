"""Queries for documents with their own property names, of subclasses, of groups and by tenants. From ``LinqTests``."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import BaseModel, Field
from sqlalchemy import func, true

from pymarten import (
    AutoCreate,
    Casing,
    ConfigurationError,
    DocumentStore,
    EnumStorage,
    Index,
    JsonOptions,
    MultipleDocumentsError,
    NoDocumentError,
    StoreOptions,
    TenancyStyle,
)
from tests.database import MartenDatabases
from tests.loose import each, fields


def marks(prefix: str, names: str) -> pytest.MarkDecorator:
    return pytest.mark.baseline(*(f"LinqTests.{prefix}.{name}" for name in names.split()))


def options(**json: Any) -> StoreOptions:  # noqa: ANN401
    return StoreOptions(
        schema=f"usage_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, json=JsonOptions(**json)
    )


class Reading(BaseModel):
    """With names that .NET gives with ``[JsonPropertyName]``."""

    id: UUID = Field(default_factory=uuid4)
    color: str = Field(alias="shade")
    at: datetime = Field(alias="ts")
    day: date = Field(alias="d_only")
    hour: time = Field(alias="t_only")
    actor: int = Field(alias="auid")


@marks(
    "json_naming_attributes",
    "recognize_newtonsoft_json_property_in_linq recognize_stj_json_property_in_linq "
    "recognize_stj_json_property_on_datetimeoffset_in_linq "
    "recognize_stj_json_property_on_datetimeoffset_required_init_in_linq "
    "recognize_stj_json_property_on_datetime_in_linq recognize_stj_json_property_on_dateonly_in_linq "
    "recognize_stj_json_property_on_timeonly_in_linq end_to_end_query_with_datetimeoffset_json_property_name",
)
@pytest.mark.parametrize("casing", Casing)
@pytest.mark.parametrize("duplicated", [False, True])
async def test_names_of_properties(marten_databases: MartenDatabases, casing: Casing, duplicated: bool) -> None:
    now = datetime.now(UTC)
    red = Reading(shade="Red", ts=now, d_only=now.date(), t_only=time(12), auid=42)
    old = Reading(shade="Blue", ts=now - timedelta(days=2), d_only=date(2020, 1, 1), t_only=time(3), auid=1)
    r = fields(Reading)
    async with DocumentStore(marten_databases.empty(), options(casing=casing)) as store:
        names = ["color", "at", "actor"] if duplicated else []
        store.documents.register(Reading, duplicated=names, indexes=[Index("day")])
        await store.bulk_insert([red, old])
        async with store.query_session() as session:
            query = session.query(Reading)
            for condition in (
                r.color == "Red",
                r.at >= now - timedelta(days=1),
                r.day >= now.date(),
                r.hour > time(6),
                r.actor == 42,
            ):
                assert await query.where(condition).to_list() == [red]
            text = await query.where(r.actor == 1).json().one()
            assert all(f'"{name}"' in text for name in ("shade", "ts", "d_only", "t_only", "auid"))
            assert await query.order_by(r.at).select(r.color, r.day).to_list() == [
                ("Blue", old.day),
                ("Red", red.day),
            ]


class Smurf(BaseModel):
    id: UUID = Field(default_factory=uuid4)
    ability: str


class Papa(Smurf):
    leader: bool = False
    is_papa: bool = True


class Brainy(Papa):
    pass


class Papy(Smurf):
    leader: bool = False


@marks(
    "query_with_inheritance",
    "get_all_subclasses_of_a_subclass get_all_subclasses_of_a_subclass2 get_all_subclasses_of_a_subclass_with_where "
    "get_all_subclasses_of_a_subclass_with_where_with_camel_casing search_on_property_of_subclass "
    "search_on_property_of_subclass_and_parent",
)
@pytest.mark.parametrize("casing", Casing)
async def test_subclasses(marten_databases: MartenDatabases, casing: Casing) -> None:
    smurf, papa = Smurf(ability="Follow the herd"), Papa(ability="Lead", leader=True)
    brainy, papy = Brainy(ability="Invent"), Papy(ability="Lead")
    s, p = fields(Smurf), fields(Papa)
    async with DocumentStore(marten_databases.empty(), options(casing=casing)) as store:
        store.documents.register(Smurf, subclasses=[Papa, Brainy, Papy], gin_index=True)
        async with store.lightweight_session() as session:
            session.store(smurf, papa, brainy, papy)
            await session.save_changes()

        async with store.query_session() as session:
            assert await session.query(Smurf).count() == 4
            assert await session.query(Papa).count() == 2
            assert await session.query(Papa).where(p.ability == "Invent").to_list() == [brainy]
            # Fields of a subclass find only those that have them.
            assert await session.query(Smurf).where(p.is_papa, s.ability == "Invent").to_list() == [brainy]
            assert await session.query(Papa).where(p.leader).to_list() == [papa]


class Color(Enum):
    RED = 0
    BLUE = 1
    GREEN = 2


class Target(BaseModel):
    id: int
    color: Color = Color.RED
    text: str = ""
    number: int = 0
    ratio: float = 0
    price: Decimal | None = None
    flag: bool | None = None
    maybe: Color | None = None
    tags: list[str] = []


TARGETS = [
    Target(id=1, color=Color.BLUE, number=10, text="Alpha", ratio=1.5, price=Decimal("1.5"), flag=True),
    Target(id=2, color=Color.BLUE, number=20, text="Alpha", ratio=2.5, flag=False, maybe=Color.GREEN),
    Target(id=3, color=Color.GREEN, number=30, text="Beta", ratio=3.5, maybe=Color.RED, tags=["a"]),
    Target(id=4, color=Color.GREEN, number=40, text="Beta", ratio=4.5, price=Decimal(2)),
    Target(id=5, color=Color.GREEN, number=50, text="Gamma", ratio=5.5, flag=True, tags=["a", "b"]),
    Target(id=6, color=Color.RED, number=60, text="Gamma", ratio=6.5, maybe=Color.BLUE),
]
t = fields(Target)


@pytest.fixture(params=[(storage, duplicated) for storage in EnumStorage for duplicated in (False, True)], ids=str)
async def store(marten_databases: MartenDatabases, request: pytest.FixtureRequest) -> AsyncIterator[DocumentStore]:
    enums, duplicated = request.param
    async with DocumentStore(marten_databases.empty(), options(enums=enums)) as store:
        names = ["color", "number", "text", "price", "flag", "maybe"] if duplicated else []
        store.documents.register(Target, duplicated=names)
        await store.bulk_insert(TARGETS)
        yield store


@dataclass(frozen=True)
class Group:
    color: Color
    total: int
    first: int


@pytest.mark.compliance(
    "LinqGroupByCompliance.average_over_a_group_into_an_anonymous_type",
    "LinqGroupByCompliance.long_count_over_a_group_into_an_anonymous_type",
    "LinqGroupByCompliance.several_aggregates_over_one_group_into_an_anonymous_type",
)
@marks(
    "group_by_operator",
    "group_by_simple_key_with_count group_by_simple_key_with_multiple_aggregates group_by_with_having "
    "group_by_with_average group_by_with_long_count order_and_page_a_grouped_projection_by_renamed_aggregate_and_key "
    "order_and_page_composite_groups_by_renamed_key_and_aggregate "
    "take_and_skip_between_group_by_and_select_page_the_groups",
)
@marks(
    "group_by_predicate_aggregates",
    "scalar_key_count_null_predicate scalar_key_long_count_null_predicate "
    "scalar_aggregate_projections_keep_count_and_long_count_types "
    "predicates_use_normal_where_translation_and_parameters",
)
async def test_groups(store: DocumentStore) -> None:
    total = func.sum(t.number)
    async with store.query_session() as session:
        query = session.query(Target).group_by(t.color)
        groups = query.order_by(total.desc()).select_as(Group, color=t.color, total=total, first=func.min(t.number))
        blue, green, red = Group(Color.BLUE, 30, 10), Group(Color.GREEN, 120, 30), Group(Color.RED, 60, 60)
        assert await groups.to_list() == [green, red, blue]
        assert await groups.offset(1).limit(1).to_list() == [red]
        assert await groups.count() == 3
        assert await groups.having(func.count() > 1).to_list() == [green, blue]

        averages = await query.select(t.color, func.avg(t.ratio), func.max(t.number)).to_list()
        assert {row[0]: row[1:] for row in averages} == {
            Color.BLUE: (2.0, 20),
            Color.GREEN: (4.5, 50),
            Color.RED: (6.5, 60),
        }

        # Only some of a group count.
        counts = query.select(
            t.color,
            func.count().filter(t.price.is_(None)),
            func.count().filter(t.price > 1),
            func.sum(t.price),
            func.count().filter(t.flag.is_(None)),
        )
        assert {row[0]: row[1:] for row in await counts.to_list()} == {
            Color.BLUE: (1, 1, Decimal("1.5"), 0),
            Color.GREEN: (2, 1, Decimal(2), 2),
            Color.RED: (1, 0, None, 1),
        }

        pairs = session.query(Target).group_by(t.color, t.text).order_by(func.min(t.number), t.text.desc())
        assert await pairs.offset(1).limit(2).select(t.color, t.text, func.min(t.number)).to_list() == [
            (Color.GREEN, "Beta", 30),
            (Color.GREEN, "Gamma", 50),
        ]


@marks(
    "distinct_operator",
    "get_distinct_number get_distinct_numbers get_distinct_string get_distinct_strings get_distinct_enums "
    "get_distinct_nullable_enums get_distinct_nullable_string_enums",
)
@marks("distinct_by_operator", "distinct_by_a_projected_member distinct_by_combined_with_where")
async def test_distinct(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Target)
        assert await query.select(t.text).distinct().order_by(t.text).to_list() == ["Alpha", "Beta", "Gamma"]
        assert await query.select(t.number / 30 > 1).distinct().count() == 2
        assert set(await query.select(t.color).distinct().to_list()) == set(Color)
        maybe = await query.select(t.maybe).distinct().to_list()
        assert len(maybe) == 4
        assert set(maybe) == {None, *Color}
        pairs = await query.select(t.text, t.color).distinct().to_list()
        assert len(pairs) == 4
        first = query.distinct_on(t.text).order_by(t.text, t.number.desc())
        assert await first.select(t.id).to_list() == [2, 4, 6]
        assert await first.where(t.number < 40).select(t.id).to_list() == [2, 3]


@marks(
    "count_operator",
    "count_matching_properties_within_type count_matching_properties_within_type_notequals "
    "count_matching_properties_within_type_async count_with_a_where_clause",
)
@marks(
    "first_operator",
    "first_correct_hit_with_more_than_one_match first_or_default_correct_hit_with_more_than_one_match "
    "first_correct_hit_with_more_than_one_match_async first_or_default_correct_hit_with_more_than_one_match_async",
)
@marks(
    "single_operator",
    "single_hit_with_only_one_document single_or_default_hit_with_only_one_document "
    "single_or_default_hit_with_more_than_one_match single_or_default_hit_with_more_than_one_match_async",
)
@marks("nullable_types", "query_against_nullable_bool_not_true query_against_nullable_bool_not_false")
@marks(
    "enum_usage",
    "use_enum_values_with_jil_that_are_duplicated "
    "use_enum_values_with_newtonsoft_that_are_duplicated_as_string_storage "
    "use_enum_values_with_jil_that_are_duplicated_with_bulk_import use_nullable_enum_values_as_part_of_in_query "
    "use_nullable_enum_values_as_part_of_notin_query",
)
async def test_which_and_how_many(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Target).order_by(t.id)

        async def ids(condition: Any) -> list[int]:  # noqa: ANN401
            found = await query.where(condition).select(t.id).to_list()
            assert await query.where(condition).count() == len(found)
            assert await query.where(condition).exists() == bool(found)
            return found

        assert await ids(t.color == Color.GREEN) == [3, 4, 5]
        assert await ids(t.color != Color.GREEN) == [1, 2, 6]
        assert await ids(t.maybe.in_([None, Color.GREEN])) == [1, 2, 4, 5]
        assert await ids(t.maybe.not_in([None, Color.GREEN])) == [3, 6]
        assert await ids(t.flag.is_not(true())) == [2, 3, 4, 6]
        assert await ids(~t.flag) == [2, 3, 4, 6]
        assert await ids(t.flag == False) == [2]  # noqa: E712
        assert await ids(t.price.is_(None) & (t.number > 100)) == []

        assert await query.where(t.text == "Gamma").first() == TARGETS[4]
        assert await query.where(t.number > 20).first() == TARGETS[2]
        assert await query.where(t.number == 20).one() == TARGETS[1]
        assert await query.where(t.number == 20).one_or_none() == TARGETS[1]
        assert await query.where(t.number == 21).one_or_none() is None
        for get in (query.where(t.number > 20).one, query.where(t.number > 20).one_or_none):
            with pytest.raises(MultipleDocumentsError):
                await get()
        with pytest.raises(NoDocumentError):
            await query.where(t.number == 21).one()


@marks("Bug_1884_multi_tenancy_and_Any_query", "any_filter_honors_tenancy can_query_with_AnyTenant")
@marks(
    "Bug_1884_multi_tenancy_and_Any_query",
    "will_isolate_tenants_when_using_any_and_tenants_use_unique_ids "
    "any_tenant_with_child_collection_any_in_separate_where_clauses",
)
@marks("group_by_predicate_aggregates", "composite_projection_sums_counts_tenants_and_grouped_paging")
async def test_lists_and_groups_of_tenants(marten_databases: MartenDatabases) -> None:
    settings = StoreOptions(
        schema=f"usage_{uuid4().hex}", auto_create=AutoCreate.CREATE_OR_UPDATE, tenancy=TenancyStyle.CONJOINED
    )
    async with DocumentStore(marten_databases.empty(), settings) as store:
        for tenant, number in (("acme", 1), ("beta", 100)):
            targets = [target.model_copy(update={"number": number * target.number}) for target in TARGETS]
            await store.bulk_insert(targets, tenant=tenant)
        async with store.query_session(tenant="acme") as session:
            tagged = session.query(Target).where(t.tags.any(lambda tag: tag == "b"))
            assert await tagged.select(t.number).to_list() == [50]
            everywhere = tagged.for_all_tenants().where(t.tags.contains("a")).order_by(t.number)
            assert await everywhere.select(t.number).to_list() == [50, 5000]
            by_color = session.query(Target).group_by(t.color).order_by(func.sum(t.number).desc()).limit(2)
            sums = by_color.select(t.color, func.sum(t.number), func.count().filter(t.price.is_(None)))
            assert await sums.to_list() == [(Color.GREEN, 120, 2), (Color.RED, 60, 1)]
            assert await sums.for_tenants("beta").to_list() == [(Color.GREEN, 12000, 2), (Color.RED, 6000, 1)]
            assert await sums.for_all_tenants().to_list() == [(Color.GREEN, 12120, 4), (Color.RED, 6060, 2)]


@dataclass(frozen=True)
class Label:
    text: str
    number: int
    first_tag: str | None = None


@marks(
    "select_clause_usage",
    "use_select_to_another_type_with_first use_select_to_transform_to_an_anonymous_type "
    "use_select_with_multiple_fields_in_anonymous use_select_with_multiple_fields_to_other_type "
    "use_select_with_multiple_fields_to_other_type_using_constructor "
    "use_select_with_multiple_fields_to_other_type_using_constructor_and_properties transform_with_deep_properties "
    "transform_with_deep_properties_to_anonymous_type transform_with_deep_properties_to_type_using_constructor "
    "use_select_to_anonymous_type_with_to_json_array use_select_to_another_type_as_to_json_array",
)
async def test_other_shapes(store: DocumentStore) -> None:
    async with store.query_session() as session:
        query = session.query(Target).where(t.number.in_([30, 60])).order_by(t.id)
        labels = query.select_as(Label, text=t.text, number=t.number, first_tag=t.tags[0])
        assert await labels.to_list() == [Label("Beta", 30, "a"), Label("Gamma", 60)]
        assert await labels.first() == Label("Beta", 30, "a")
        assert await query.select(t.text, t.color, t.tags).to_list() == [
            ("Beta", Color.GREEN, ["a"]),
            ("Gamma", Color.RED, []),
        ]
        with pytest.raises(ConfigurationError):
            query.select()


class Kid(BaseModel):
    name: str
    age: int = 7


class Family(BaseModel):
    """Has got more fields since the first ones were stored."""

    id: int
    name: str
    rank: int = 5
    checked: bool = False
    kinds: list[str] = ["x"]
    prices: dict[str, int] = {}
    kid: Kid = Kid(name="k")
    oldest: Kid = Kid(name="o", age=70)
    maybe: int | None = 3
    chosen: Kid | None = None
    kids: list[Kid] = []
    required: int


class Clan(Family):
    motto: str = "none"


@marks(
    "select_regressions",
    "absent_key_does_not_break_a_multi_member_projection scalar_projection_of_an_absent_key_still_works "
    "whole_document_load_of_an_absent_key_still_works present_values_still_project "
    "explicitly_stored_null_in_a_dictionary_member_is_preserved "
    "a_stored_null_in_a_nullable_value_type_stays_in_the_projection the_projected_json_keeps_the_null_keys "
    "a_missing_key_projected_into_a_non_nullable_target_is_still_stripped",
)
@pytest.mark.parametrize("duplicated", [False, True])
async def test_fields_that_stored_documents_lack(marten_databases: MartenDatabases, duplicated: bool) -> None:
    f, m = fields(Family), fields(Clan)
    old = Family(id=1, name="old", kids=[Kid(name="z")], required=1)
    new = Clan(
        id=2, name="new", rank=9, checked=True, kinds=[], maybe=None, required=2, motto="on", oldest=Kid(name="a")
    )
    settings, conninfo = options(), marten_databases.empty()
    async with DocumentStore(conninfo, settings) as store:
        names = ["rank", "checked"] if duplicated else []
        store.documents.register(Family, subclasses=[Clan], duplicated=names)
        await store.bulk_insert([old, new])
        async with await psycopg.AsyncConnection.connect(conninfo, autocommit=True) as connection:
            lacking = "'{Rank,Checked,Kinds,Prices,Kid,Oldest,Maybe,Required}'::text[]"
            reset = ", rank = null, checked = null" if duplicated else ""
            await connection.execute(
                f"update {settings.schema}.mt_doc_family set data = jsonb_set(data - {lacking}, "  # noqa: S608
                f"'{{Kids}}', '[{{\"Name\": \"z\"}}]'){reset} where id = 1"
            )

        async with store.query_session() as session:
            query = session.query(Family).order_by(f.id)
            assert await query.select(f.rank).to_list() == [5, 9]
            assert await query.select(f.rank.label("value")).first() == 5
            rows = await query.select(f.checked, f.kinds, f.prices, f.kid, f.kid.age, f.maybe, f.chosen).to_list()
            assert rows == [
                (False, ["x"], {}, Kid(name="k"), 7, None, None),
                (True, [], {}, Kid(name="k"), 7, None, None),
            ]
            assert rows[0][1] is not Family.model_fields["kinds"].default
            assert '"rank":5' in (await query.select_as(dict, rank=f.rank).json().to_text()).replace(" ", "").lower()

            # It is not clear which default counts, if there is one at all, or if there is such a field.
            assert await query.select(f.oldest.age, f.required).first() == (None, None)
            assert await query.select(m.motto).to_list() == [None, "on"]
            assert await session.query(Family).select(f.rank).distinct().order_by(f.rank).to_list() == [9, None]
            assert await query.select(f.rank + 1).to_list() == [None, 10]

            kid, other = each(f.kids), fields(Family, alias="other")
            assert await query.join(kid).select(kid.age, kid.name).to_list() == [(7, "z")]
            assert await query.outer_join(kid).select(kid.age).to_list() == [None, None]  # There may be no kid.
            assert await query.join(other, other.id < f.id).select(other.rank, f.rank).to_list() == [(5, 9)]
            assert await query.outer_join(other, other.id < f.id).select(other.rank).to_list() == [None, None]

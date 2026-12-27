"""Connection strings of .NET."""

import pytest
from psycopg.conninfo import conninfo_to_dict

from pymarten import ConfigurationError
from pymarten.npgsql import from_npgsql, to_npgsql


@pytest.mark.parametrize(
    ("dotnet", "expected"),
    [
        (
            "Host=db;Port=5433;Database=acme;Username=app;Password=secret",
            {"host": "db", "port": "5433", "dbname": "acme", "user": "app", "password": "secret"},
        ),
        (
            "server = db ; user id=app; Pwd='a;b''c';DATABASE=\"x\"\"y\";Pooling=true;Maximum Pool Size=5;",
            {"host": "db", "user": "app", "password": "a;b'c", "dbname": 'x"y'},
        ),
        (
            "Host=db;SSL Mode=VerifyFull;Application Name=my app;Search Path=one,two;Timeout=3",
            {
                "host": "db",
                "sslmode": "verify-full",
                "application_name": "my app",
                "options": "-c search_path=one,two",
                "connect_timeout": "3",
            },
        ),
        ("Host=db;SSL Mode=VerifyCA;Password=", {"host": "db", "sslmode": "verify-ca"}),
    ],
)
def test_what_dotnet_wrote(dotnet: str, expected: dict[str, str]) -> None:
    assert conninfo_to_dict(from_npgsql(dotnet)) == expected


@pytest.mark.parametrize(
    "conninfo",
    [
        "postgresql://app:p%3Bw%22x'@db:5433/acme?sslmode=verify-full&application_name=a%20b",
        "host=db dbname=acme password=' x ' sslmode=verify-ca target_session_attrs=read-write",
        "host=db sslmode=require options='-c statement_timeout=5s'",
    ],
)
def test_there_and_back(conninfo: str) -> None:
    assert conninfo_to_dict(from_npgsql(to_npgsql(conninfo))) == conninfo_to_dict(conninfo)


def test_what_cannot_be_converted() -> None:
    with pytest.raises(ConfigurationError, match="keepalives_idle"):
        to_npgsql("host=db keepalives_idle=5")
    with pytest.raises(ConfigurationError) as caught:
        from_npgsql("Host=db;Password secret")
    assert "secret" not in str(caught.value)

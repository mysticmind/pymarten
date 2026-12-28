"""Connection strings of .NET, which Marten keeps in the table of tenant databases."""

import re
from collections.abc import Iterator
from datetime import timedelta

from psycopg.conninfo import conninfo_to_dict, make_conninfo

from pymarten.errors import ConfigurationError

_PART = re.compile(r"""\s*([^=;]+?)\s*=\s*("(?:[^"]|"")*"|'(?:[^']|'')*'|[^;]*?)\s*(?:;|$)""")
_NAMES = {
    "host": ("host", "server"),
    "port": ("port",),
    "dbname": ("database", "db"),
    "user": ("username", "userid", "user", "uid"),
    "password": ("password", "psw", "pwd"),
    "passfile": ("passfile",),
    "sslmode": ("sslmode",),
    "sslcert": ("sslcertificate",),
    "sslkey": ("sslkey",),
    "sslpassword": ("sslpassword",),
    "sslrootcert": ("rootcertificate",),
    "application_name": ("applicationname",),
    "connect_timeout": ("timeout",),
    "target_session_attrs": ("targetsessionattributes",),
    "options": ("options",),
}
_KEYWORDS = {alias: name for name, aliases in _NAMES.items() for alias in aliases}
_WRITTEN = {
    "host": "Host",
    "port": "Port",
    "dbname": "Database",
    "user": "Username",
    "password": "Password",
    "passfile": "Passfile",
    "sslmode": "SSL Mode",
    "sslcert": "SSL Certificate",
    "sslkey": "SSL Key",
    "sslpassword": "SSL Password",
    "sslrootcert": "Root Certificate",
    "application_name": "Application Name",
    "connect_timeout": "Timeout",
    "target_session_attrs": "Target Session Attributes",
    "options": "Options",
}


def _words(text: str) -> str:
    """VerifyFull as verify-full, for example."""
    return re.sub(r"(?<=[a-z])(?=[A-Z])", "-", text).lower()


def _parts(text: str) -> Iterator[tuple[str, str]]:
    position = 0
    while text[position:].strip(" ;"):
        part = _PART.match(text, position)
        if part is None:
            # Not the text itself, which has a password.
            raise ConfigurationError("a connection string of .NET cannot be read")
        name, value = part.groups()
        if value[:1] in ("'", '"'):
            value = value[1:-1].replace(value[0] * 2, value[0])
        yield name.lower().replace(" ", ""), value
        position = part.end()


def from_npgsql(text: str) -> str:
    """The connection string for psycopg. Settings of the pool and others that only Npgsql has are left out."""
    settings: dict[str, str] = {}
    schemas = None
    for name, value in _parts(text):
        if name == "searchpath":
            schemas = value
        elif name in _KEYWORDS and value:
            keyword = _KEYWORDS[name]
            settings[keyword] = _words(value) if keyword in ("sslmode", "target_session_attrs") else value
    if schemas:
        path = schemas.replace("\\", "\\\\").replace(" ", "\\ ")
        settings["options"] = f"{settings.get('options', '')} -c search_path={path}".strip()
    return make_conninfo(**settings)


def command_timeout_of(text: str) -> timedelta | None:
    """The `Command Timeout` in a connection string, or None if it has none, or if commands may take forever."""
    found = None
    for name, value in _parts(text):
        if name == "commandtimeout" and value:
            if not value.isdecimal():
                raise ConfigurationError(f"the command timeout {value!r} of a connection string is not in seconds")
            found = timedelta(seconds=int(value)) or None
    return found


def to_npgsql(conninfo: str) -> str:
    """The connection string for .NET."""
    settings = conninfo_to_dict(conninfo)
    if unknown := settings.keys() - _WRITTEN.keys():
        raise ConfigurationError(f"a connection string of .NET cannot have {', '.join(sorted(unknown))}")
    return ";".join(f"{_WRITTEN[name]}={_quote(name, str(settings[name]))}" for name in _WRITTEN if name in settings)


def _quote(name: str, value: str) -> str:
    if name in ("sslmode", "target_session_attrs"):
        value = "".join("CA" if word == "ca" else word.capitalize() for word in value.split("-"))
    if re.search(r"""[;='"]|^\s|\s$""", value):
        value = '"' + value.replace('"', '""') + '"'
    return value

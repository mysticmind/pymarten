"""Runs .NET Marten for the tests, through the small app in ``dotnet/Bridge``."""

import fcntl
import json
import os
import shutil
import subprocess
from collections.abc import Iterator, Sequence
from contextlib import suppress
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from psycopg.conninfo import conninfo_to_dict

from pymarten import StoreOptions, StreamIdentity
from pymarten.errors import StreamId

PROJECT = Path(__file__).parent / "dotnet" / "Bridge"
ASSEMBLY = PROJECT / "bin/Debug/net10.0/Bridge.dll"
BUILD_TIMEOUT = 300


def is_built(assembly: Path) -> bool:
    """Whether the bridge is newer than everything it is built from."""
    sources = [*PROJECT.glob("*.cs"), *PROJECT.glob("*.csproj"), PROJECT.parent / "nuget.config"]
    return assembly.exists() and assembly.stat().st_mtime > max(source.stat().st_mtime for source in sources)


class DotnetError(Exception):
    """The .NET side threw."""

    def __init__(self, name: str, message: str) -> None:
        super().__init__(f"{name}: {message}")
        self.name = name


class DotnetMarten:
    """Sends requests to a running bridge."""

    def __init__(self, process: subprocess.Popen[str]) -> None:
        self._process = process

    def __call__(
        self,
        command: str,
        conninfo: str,
        options: StoreOptions,
        *,
        tenant: str | None = None,
        stream: StreamId | None = None,
        taken: StreamId | None = None,
        events: Sequence[tuple[str, dict[str, Any]]] = (),
        **settings: int | str | bool | list[str],
    ) -> dict[str, Any]:
        database = conninfo_to_dict(conninfo)
        request = {
            "command": command,
            "connection": f"Host={database['host']};Port={database['port']};Database={database['dbname']};"
            f"Username={database['user']};Password={database['password']}",
            "stringIds": options.stream_identity is StreamIdentity.STRING,
            "tenant": tenant,
            "stream": str(stream),
            "taken": str(taken),
            "events": [{"type": name, "data": data} for name, data in events],
            **settings,
        }
        assert self._process.stdin is not None
        assert self._process.stdout is not None
        self._process.stdin.write(json.dumps(request) + "\n")
        self._process.stdin.flush()
        line = self._process.stdout.readline()
        assert line, "the .NET bridge stopped; see its error output"
        response: dict[str, Any] = json.loads(line, parse_float=Decimal)
        if "error" in response:
            raise DotnetError(response["error"], response["message"])
        return response


@pytest.fixture(scope="session")
def dotnet_marten() -> Iterator[DotnetMarten]:
    dotnet = shutil.which("dotnet")
    if dotnet is None:
        # On a build server these tests must not silently disappear.
        (pytest.fail if os.environ.get("CI") else pytest.skip)("the .NET SDK is not installed")
    folder = os.open(PROJECT, os.O_RDONLY)
    try:
        fcntl.flock(folder, fcntl.LOCK_EX)  # Parallel test workers share the build.
        if not is_built(ASSEMBLY):
            build = subprocess.run(
                [dotnet, "build", str(PROJECT), "--nologo", "-v", "quiet"],
                capture_output=True,
                text=True,
                timeout=BUILD_TIMEOUT,
                check=False,
            )
            assert build.returncode == 0, build.stdout
    finally:
        os.close(folder)
    process = subprocess.Popen(
        [dotnet, str(ASSEMBLY)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        # It does not live long enough to earn back the time that profiling takes.
        env={**os.environ, "DOTNET_TieredPGO": "0"},
    )
    with process:
        try:
            yield DotnetMarten(process)
        finally:
            assert process.stdin is not None
            process.stdin.close()
            with suppress(subprocess.TimeoutExpired):
                process.wait(timeout=10)
            process.kill()

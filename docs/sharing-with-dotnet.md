# Sharing a Database with .NET

PyMarten stores documents, events, metadata and the progress of projections as Marten 10 does. Its tests run both on the
same database. An application in Python can read what .NET has written, and the other way round, while both are running.

## Match the configuration

- **Leave `auto_create` at `AutoCreate.NONE`, its default,** so that .NET alone manages the schema.
- Set the same `schema`, `event_schema`, `stream_identity`, `tenancy` and `tenant_id_style` in [`StoreOptions`](/configuration/storeoptions).
- Set [`JsonOptions`](/configuration/json) to the casing and the enums of the .NET serializer.
- Register each document type with the settings that it has in .NET. PyMarten refuses tables that do not fit.
- Give numeric ids the same [`Hilo`](/documents/identity#numbers) settings, or the same id could be assigned twice.

If names differ, say how they are stored. `alias` and `dotnet_type` do that for a document type, and `register_as` for
an event:

snippet: sample_dotnet_names

.NET reads the `dotnet_type` to find the class of a document in a hierarchy, or of an event that it has not registered.

Properties that your model does not have are kept when you save a document that you have loaded.

## Connection strings

.NET writes them in another way. `pymarten.npgsql` translates them, for example from the settings of an existing application:

snippet: sample_npgsql

Settings that only Npgsql has are left out. For its `Command Timeout`, there is `StoreOptions.command_timeout`.

## Projections

::: danger Inline projections written in .NET do not run for events that Python appends
Nor do those in Python for events of .NET. Make the projection async, so that a daemon sees all events, or register the same
one on both sides. If both update the same documents of many streams inline, they can overwrite each other.
:::

The daemons of both record progress and take locks in the same way, so either can run a projection that both have registered
under the same `name`. Run it in mode `HOT_COLD` on both sides.

.NET Marten 10.8 can rebuild a projection by identity, and go on later if that was interrupted. Until then, its documents are
incomplete, so daemons in Python refuse to run it with `RebuildIncompleteError`. Either side can
[resume the rebuild](/events/projections/rebuilding#by-identity), or start it anew.

A position from `session.last_appended_position` can go to a .NET service in a header, which can then
[wait for its projections](/events/projections/waiting), and back.

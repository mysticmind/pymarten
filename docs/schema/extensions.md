# Your Own Database Objects

Tables, functions and sequences of your own can be created and updated with those of the store. Tables are described with SQLAlchemy, anything else is SQL:

snippet: sample_schema_objects

`{schema}` is the schema of the store, where everything has to be. What you remove from the list stays in the database. A projection can have `schema_objects` too.

`extensions` names extensions of PostgreSQL that your documents need. Those for [vectors](/documents/pgvector) and [places](/documents/postgis) are added by their indexes.

For a table with a partition for each tenant, see [`TenantTable`](/documents/multi-tenancy#partitions).

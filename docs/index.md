---
layout: home

hero:
  name: PyMarten
  text: Document database and event store for Python
  tagline: Pydantic models in, PostgreSQL JSONB underneath. Shares its databases with .NET Marten.
  image:
    src: /logo.svg
    alt: Nilgiri Marten, the logo of PyMarten
  actions:
    - theme: brand
      text: Get Started
      link: /getting-started
    - theme: alt
      text: Document DB
      link: /documents/
    - theme: alt
      text: Event Store
      link: /events/

features:
  - title: Document database
    details: Store Pydantic models as JSONB, and query and index what is inside, in the style of SQLAlchemy, with full text, vector and spatial search.
    link: /documents/
  - title: Event store
    details: Write your rules as deciders, two pure functions that need no database to test. PyMarten does the rest.
    link: /events/deciders
  - title: Projections
    details: Turn events into documents, tables and messages, in the same transaction or in the background.
    link: /events/projections/
  - title: One transaction
    details: Documents, events, projections and your own SQL are saved together or not at all.
    link: /documents/sessions
  - title: Wire-compatible with .NET Marten
    details: Python and .NET can work with the same documents and events at the same time.
    link: /sharing-with-dotnet
  - title: Typed throughout
    details: Editors suggest the fields of your models in queries, and type checkers find the typos.
    link: /documents/querying/operators
---

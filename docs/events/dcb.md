# Dynamic Consistency Boundary

Some rules concern more than one stream: a course has a number of seats, and a student can take five courses. Neither the stream of the course nor that of the student knows everything. A *Dynamic Consistency Boundary* consists of the events that matter for one decision, wherever they are. They are found by tags.

## Tagging events

A tag is an id with a type of its own:

snippet: sample_tag_types

Fields that are marked with `EventTag` become tags:

snippet: sample_tagged_events

Register the types with a name, which is part of the name of their table:

snippet: sample_register_tags

.NET applications that share the event store must use the same names.

## Deciding

This is a [decider](./deciders) like any other. Its state needs no id:

snippet: sample_boundary_state

snippet: sample_boundary_decider

A `TagQuery` says which events matter. `|` adds others, and `types` limits a part to some types of events:

snippet: sample_decide_by_tags

If others save events in the meantime that this query finds, it decides again. In a session, `save_changes()` fails with `TagConcurrencyError` instead:

snippet: sample_session_decide_by_tags

To append the events yourself, fetch the `EventBoundary`:

snippet: sample_fetch_for_writing_by_tags

If the same query comes again and again and finds many events, the process can [remember the state](./optimizing#remember-decisions).

## Which stream gets the events?

The boundary appends an event to the stream that one of its tags names: the tag whose type is registered with `stream_identity=True`, or with an `aggregate`, whose streams it then starts. If several types have a `stream_identity`, one can be `primary`. If that leaves it open, you get `AmbiguousTagError`. An event without such a tag starts a stream of its own.

## Other ways to tag

By a rule, for events that you cannot change:

snippet: sample_tag_with

For a single event:

snippet: sample_tags_of_new_event

Or later, for events that are stored already:

snippet: sample_assign_tags

## Reading by tags

snippet: sample_query_by_tags

`fetch_tag_values` lists the tags that events have, in a `TagPage` with a `TagValue` for each:

snippet: sample_fetch_tag_values

## Projections by tag

A snapshot can have one document for each tag instead of each stream:

snippet: sample_snapshot_by_tag

And a [multi stream projection](./projections/multi-stream-projections) can group its events by a tag:

snippet: sample_identity_from_tag

snippet: sample_register_by_tag

## Storage

`TagStorage.TABLES` keeps a table for each type of tags. An event can then have several of one type. `TagStorage.HSTORE` has them in a column of the events, which needs the extension `hstore`, and allows one tag of each type:

snippet: sample_tag_storage

This cannot be changed once there are events with tags. More settings of [`StoreOptions`](/reference/store#storeoptions):

- `auto_discover_tag_types=False` only accepts types that you have registered. Otherwise, typed ids of aggregates and types of fields with `EventTag` count as well.
- `tag_version_fill_factor` leaves free space in a table whose rows change with every boundary.
- `build_tag_index_concurrently` builds the index of `HSTORE` without blocking those who append.

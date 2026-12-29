# Multi Stream Projections

A `MultiStreamProjection` builds documents from the events of many streams. Rules say which document an event belongs to:

snippet: sample_multi_stream_projection

| Rule | Gives an event to |
|---|---|
| `identity(EventType, function)` | One document, or none if the function returns `None` |
| `identities(EventType, function)` | Several documents |
| `identity_from_stream(EventType)` | The document with the id of its stream |
| `identity_from_tag(TagType)` | The documents of its [tags](../dcb#projections-by-tag) |
| `custom_grouping(function)` | Whatever the function decides |
| `roll_up_by_tenant()` | One document for its tenant |

The rules add up. A rule for `Event[TripStarted]` gets the metadata, and one for a base class covers all events derived from it. Everything else works as in a [single stream projection](./single-stream-projections).

## Grouping with a query

If the event does not say where it belongs, a function can find out. It gets many events at once, so that one query serves all of them:

snippet: sample_custom_grouping

An `EventGrouping` has `add_event` and `add_events`.

## Events that contain others

`fan_out` follows an event with others that it contains. With `before_grouping`, these are grouped by rules of their own:

snippet: sample_fan_out

## Finding the events of a document again

To [park](./failures) or rebuild a single document, PyMarten must find its events. `IdentityAccess` tells how that can be done:

- With only `identity_from_stream` and `identity_from_tag`, the rules can be followed backwards.
- Otherwise, call `use_slice_index()`. The daemon then notes which documents each event went to. `retention=None` keeps these notes forever, which rebuilding a single document needs.
- Without either, only reading all events helps, and the whole projection waits if one document fails.

## Looking at one document

snippet: sample_fetch_document_events

`DocumentEvents.is_complete` tells whether these are all of them. You can also build documents from a query, without storing them:

snippet: sample_aggregate_to_many

## Tenants

Each tenant has documents of its own. `across_tenants()` lets the events of all tenants build the same ones, and `roll_up_by_tenant()` builds one for each tenant.

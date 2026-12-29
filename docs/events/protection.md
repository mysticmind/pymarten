# Removing Protected Information

Personal data in events must be removable. Say for each type of event how:

snippet: sample_masking_rule

A rule can change the event, or return another one. It also applies to types that are derived from this one. Nothing happens until you ask for it:

snippet: sample_apply_masking

The conditions are those of [queries for events](./querying), and also find archived events. The `headers` are added to the events that were changed. The result is their number.

Documents and tables that were built from the events keep the data until you [rebuild them](./projections/rebuilding), and so do backups.

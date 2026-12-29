# Sequences

A sequence of PostgreSQL gives out numbers that are never used twice, for example for invoices that people should be able to read out.
Declare it as one of the [database objects](/schema/extensions) of the store:

snippet: sample_sequence

Numbers of saves that failed are lost, so there can be gaps. If the number is the id itself, the store can
[assign it](./identity#numbers).

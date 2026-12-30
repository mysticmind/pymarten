# Performance

How PyMarten compares with .NET Marten, and with the Python library [eventsourcing](https://github.com/pyeventsourcing/eventsourcing) on PostgreSQL and on [UmaDB](https://github.com/umadb-io/umadb). All of it was measured on one small machine, so compare the columns rather than expect these numbers elsewhere. The best of each row is bold.

## Events by tag

Each event is tagged with the id of its trip, and a decision depends on the events with that tag, as in [Dynamic Consistency Boundary](/events/dcb). *ES + PG* is `eventsourcing` on PostgreSQL, and *ES + UmaDB* is `eventsourcing` on UmaDB.

| In a second | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | **533** | 482 | 493 | 415 |
| Append 1 event, 10 at once | **2,920** | 1,550 | 530 | 2,130 |
| Append 20 events | 291 | 256 | **427** | 314 |
| Find 20 events by tag | **2,060** | 1,550 | 1,820 | 1,990 |
| Find 20 events by tag, 10 at once | **6,530** | 2,410 | 2,340 | 2,870 |
| Load, decide, append | 357 | 289 | **459** | 320 |
| Load, decide, append, 10 at once | 1,670 | 760 | 768 | **1,780** |

The processor time for one operation in microseconds, as client + database:

| In µs | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | 628 + 688 | 656 + 388 | 185 + 795 | **183 + 235** |
| Append 1 event, 10 at once | 268 + 607 | 563 + 354 | 197 + 953 | **161 + 86** |
| Append 20 events | 798 + 2,124 | 1,228 + 1,641 | 429 + 850 | **308 + 300** |
| Find 20 events by tag | 352 + 333 | 492 + 149 | **280 + 204** | 259 + 285 |
| Find 20 events by tag, 10 at once | **169 + 355** | 415 + 139 | 522 + 211 | 499 + 280 |
| Load, decide, append | 1,117 + 1,439 | 1,541 + 850 | **532 + 542** | 589 + 629 |
| Load, decide, append, 10 at once | 497 + 1,272 | 1,300 + 860 | 559 + 595 | **619 + 423** |

## Events by stream

.NET Marten and PyMarten use the same tables here.

| In a second | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | **610** | 570 |
| Append 1 event, 10 at once | **3,580** | 2,260 |
| Append 20 events | **432** | 374 |
| Read a stream of 20 events | **3,580** | 2,410 |
| Read a stream of 20 events, 10 at once | **10,970** | 3,790 |
| Load, decide, append | **463** | 407 |
| Load, decide, append, 10 at once | **2,260** | 1,050 |
| Read all events (events) | **214,000** | 118,000 |

The processor time in microseconds for one operation, or for one event in the last row, as client + database:

| In µs | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | 591 + 472 | **515 + 238** |
| Append 1 event, 10 at once | 261 + 413 | **438 + 207** |
| Append 20 events | 713 + 1,099 | **909 + 784** |
| Read a stream of 20 events | 316 + 146 | **310 + 80** |
| Read a stream of 20 events, 10 at once | **139 + 152** | 264 + 78 |
| Load, decide, append | 1,021 + 844 | **1,066 + 416** |
| Load, decide, append, 10 at once | **447 + 742** | 942 + 433 |
| Read all events (events) | **6.6 + 0.7** | 8.2 + 1.2 |

## Rebuilding projections

How many events the [daemon](/events/projections/async-daemon) applies in a rebuild, in one process and with the database in memory:

| Events in a second | .NET Marten | PyMarten |
|---|---:|---:|
| One document for each stream | **107,000** | 83,000 |
| Documents from many streams | **93,000** | 84,000 |

## What the numbers say

- **.NET Marten is ahead of PyMarten in every row for speed**, by about a tenth when one event is appended at a time, and by 1.6 to 2.9 times when ten tasks run at once. One Python process uses one core, while .NET uses all of them. Several processes of PyMarten get further.
- **By stream, PyMarten needs less time in the database** for each operation than .NET Marten, about half of it for most. Its limit is Python.
- **By tag, PyMarten is the slowest of the four at commands**, and close to `eventsourcing` on PostgreSQL if ten run at once. Decide by stream where one stream is enough.
- **UmaDB needs the least processor time for appends**, and is the fastest for commands by tag if ten run at once. One at a time, it appends fewer events in a second than the others.
- **`eventsourcing` on PostgreSQL is the fastest at single commands by tag.** Its appends hardly get faster with ten at once.

## How it was measured

- **Machine:** a virtual machine with 4 cores of an AMD Ryzen 7 255 and a virtual disk. The client and the database share it.
- **Versions:** Marten 10.7.0 on .NET 10, PyMarten after 0.1.0a4 on Python 3.14, `eventsourcing` 10.0.0b5 (a beta) with `eventsourcing-umadb` 0.5.0b13 (also a beta), PostgreSQL 18.7, and the UmaDB image of 2026-12-12. Measured on 2026-12-30.
- **Data:** 1,000 trips with 20 small events each, in a new database on disk. PostgreSQL ran `vacuum analyze` before the measurements, which it otherwise does by itself after a while. Without it, finding events by tag was several times slower.
- **Time:** two seconds for each number after a warm-up, in three rounds. The tables show the medians. The rounds were within about a tenth of each other, except for reading all events with .NET Marten, which varied by two thirds. Rebuilds were repeated three times in one run.
- **Commands:** load 20 or more events, build the state, decide, and append one event, unless somebody else was faster.
- **Appends** create a new stream. With `eventsourcing`, they use a new tag, which must not exist yet.
- **At once:** ten tasks in one process, or ten threads with `eventsourcing`.
- **Settings:** the defaults, except for a pool of ten connections for `eventsourcing` on PostgreSQL, where it ran with its event store for tags, `eventsourcing.postgres.dcb`.

## What cannot be compared

- UmaDB stores events only. Marten and PyMarten also write a stream, its version and the tags, and can store documents and projections in the same transaction.
- In the rows by tag, PyMarten and .NET Marten keep each event in a stream as well.
- The authors of the other libraries might set them up differently. If you know a better way, please [open an issue](https://github.com/mysticmind/pymarten/issues).

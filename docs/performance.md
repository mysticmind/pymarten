# Performance

How PyMarten compares with .NET Marten, and with the Python library [eventsourcing](https://github.com/pyeventsourcing/eventsourcing) on PostgreSQL and on [UmaDB](https://github.com/umadb-io/umadb). All of it was measured on one small machine, so compare the columns rather than expect these numbers elsewhere. The best of each row is bold.

## Events by tag

Each event is tagged with the id of its trip, and a decision depends on the events with that tag, as in [Dynamic Consistency Boundary](/events/dcb). *ES + PG* is `eventsourcing` on PostgreSQL, and *ES + UmaDB* is `eventsourcing` on UmaDB.

| In a second | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | 559 | **587** | 490 | 413 |
| Append 1 event, 10 at once | **3,300** | 2,050 | 538 | 2,110 |
| Append 20 events | 303 | 250 | **435** | 314 |
| Find 20 events by tag | 2,060 | **2,120** | 1,830 | 1,980 |
| Find 20 events by tag, 10 at once | **6,450** | 3,350 | 2,360 | 2,850 |
| Load, decide, append | 353 | 376 | **460** | 320 |
| Load, decide, append, 10 at once | 1,730 | 949 | 766 | **1,750** |

The processor time for one operation in microseconds, as client + database:

| In µs | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | 460 + 670 | 525 + 316 | 186 + 815 | **183 + 236** |
| Append 1 event, 10 at once | 218 + 593 | 478 + 308 | 197 + 947 | **163 + 86** |
| Append 20 events | 603 + 2,053 | 1,349 + 1,745 | 420 + 828 | **306 + 299** |
| Find 20 events by tag | 362 + 336 | **337 + 107** | 281 + 202 | 260 + 288 |
| Find 20 events by tag, 10 at once | 166 + 355 | **299 + 113** | 517 + 208 | 504 + 282 |
| Load, decide, append | 990 + 1,520 | 1,154 + 688 | **531 + 544** | 589 + 625 |
| Load, decide, append, 10 at once | 462 + 1,334 | 1,051 + 712 | 565 + 597 | **618 + 424** |

## Events by stream

.NET Marten and PyMarten use the same tables here.

| In a second | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | **651** | 624 |
| Append 1 event, 10 at once | **4,300** | 2,450 |
| Append 20 events | **442** | 371 |
| Read a stream of 20 events | **3,590** | 2,520 |
| Read a stream of 20 events, 10 at once | **10,900** | 4,130 |
| Load, decide, append | **478** | 425 |
| Load, decide, append, 10 at once | **2,510** | 1,120 |
| Read all events (events) | **213,000** | 116,000 |

The processor time in microseconds for one operation, or for one event in the last row, as client + database:

| In µs | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | 430 + 442 | **458 + 222** |
| Append 1 event, 10 at once | **202 + 383** | 407 + 193 |
| Append 20 events | **522 + 1,108** | 980 + 813 |
| Read a stream of 20 events | 316 + 145 | **292 + 80** |
| Read a stream of 20 events, 10 at once | **143 + 153** | 242 + 75 |
| Load, decide, append | 839 + 828 | **1,049 + 405** |
| Load, decide, append, 10 at once | **394 + 721** | 880 + 421 |
| Read all events (events) | **6.8 + 0.8** | 8.3 + 1.1 |

## Several processes

One Python process uses one core. If many tasks run at once, start a second process, for example with `uvicorn --workers 2`. The same ten tasks, divided among the processes:

| In a second | PyMarten, 1 process | PyMarten, 2 processes | .NET Marten |
|---|---:|---:|---:|
| Append 1 event | 2,540 | 3,570 | **4,300** |
| Read a stream of 20 events | 4,140 | 7,490 | **10,900** |
| Load, decide, append | 1,120 | 1,850 | **2,510** |
| Append 1 event with a tag | 2,040 | 3,010 | **3,300** |
| Find 20 events by tag | 3,280 | 6,010 | **6,450** |
| Load, decide, append by tag | 947 | 1,430 | **1,730** |

More than two processes were no faster here, because the database shares the 4 cores.

## Rebuilding projections

How many events the [daemon](/events/projections/async-daemon) applies in a rebuild, in one process and with the database in memory:

| Events in a second | .NET Marten | PyMarten |
|---|---:|---:|
| One document for each stream | **104,000** | 79,000 |
| Documents from many streams | **88,000** | 85,000 |

## What the numbers say

- **By stream, .NET Marten is ahead of PyMarten in every row for speed**, by about 4% when one event is appended at a time.
- **By tag, both are within about 7% of each other with one task at a time**, except for appending 20 events, where .NET Marten is ahead.
- **With ten tasks at once, .NET Marten is 1.6 to 2.6 times as fast.** One Python process uses one core, while .NET uses all of them. With [two processes](#several-processes), PyMarten gets to between 69% and 93% of .NET Marten.
- **By stream, PyMarten needs less time in the database** for each operation than .NET Marten, about half of it for most, except when it reads all events. Its limit is Python.
- **By stream, commands are faster than by tag** in both. Decide by stream where one stream is enough.
- **UmaDB needs the least processor time for appends.** For commands by tag, it and .NET Marten are the fastest if ten run at once. One at a time, it appends fewer events in a second than the others.
- **`eventsourcing` on PostgreSQL is the fastest at single commands by tag**, and at appending 20 events. Its appends hardly get faster with ten at once.

## How it was measured

- **Machine:** a virtual machine with 4 cores of an AMD Ryzen 7 255 and a virtual disk. The client and the database share it.
- **Versions:** Marten 10.8.0-alpha.3 on .NET 10, PyMarten 0.1.0a6 on Python 3.14, `eventsourcing` 10.0.0b5 (a beta) with `eventsourcing-umadb` 0.5.0b13 (also a beta), PostgreSQL 18.7, and the UmaDB image of 2026-12-12. Measured on 2026-12-30.
- **Data:** 1,000 trips with 20 small events each, in a new database on disk. PostgreSQL ran `vacuum analyze` before the measurements, which it otherwise does by itself after a while. Without it, finding events by tag was several times slower.
- **Time:** two seconds for each number after a warm-up, in three rounds. The tables show the medians. The rounds were within about a tenth of each other, except for reading all events with .NET Marten, which varied by two thirds and was measured seven times. Rebuilds were repeated three times in one run.
- **Commands:** load 20 or more events, build the state, decide, and append one event, unless somebody else was faster.
- **Appends** create a new stream. With `eventsourcing`, they use a new tag, which must not exist yet.
- **At once:** ten tasks in one process, or ten threads with `eventsourcing`. PyMarten in several processes was measured twice, and the table shows the average. The numbers for .NET Marten next to it are those of the tables above.
- **Settings:** the defaults, except for a pool of ten connections for `eventsourcing` on PostgreSQL, where it ran with its event store for tags, `eventsourcing.postgres.dcb`.

## What cannot be compared

- UmaDB stores events only. Marten and PyMarten also write a stream, its version and the tags, and can store documents and projections in the same transaction.
- In the rows by tag, PyMarten and .NET Marten keep each event in a stream as well.
- The authors of the other libraries might set them up differently. If you know a better way, please [open an issue](https://github.com/mysticmind/pymarten/issues).

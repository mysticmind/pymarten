# Performance

How PyMarten compares with .NET Marten, and with the Python library [eventsourcing](https://github.com/pyeventsourcing/eventsourcing) on PostgreSQL and on [UmaDB](https://github.com/umadb-io/umadb). All of it was measured on one small machine, so compare the columns rather than expect these numbers elsewhere. The best of each row is bold.

## Events by tag

Each event is tagged with the id of its trip, and a decision depends on the events with that tag, as in [Dynamic Consistency Boundary](/events/dcb). *ES + PG* is `eventsourcing` on PostgreSQL, and *ES + UmaDB* is `eventsourcing` on UmaDB.

| In a second | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | 557 | **572** | 497 | 410 |
| Append 1 event, 10 at once | **3,330** | 2,110 | 530 | 2,090 |
| Append 20 events | 298 | 246 | **425** | 314 |
| Find 20 events by tag | 2,070 | **2,140** | 1,830 | 2,010 |
| Find 20 events by tag, 10 at once | **6,580** | 3,340 | 2,370 | 2,890 |
| Load, decide, append | 352 | 384 | **461** | 316 |
| Load, decide, append, 10 at once | **1,760** | 910 | 777 | 1,750 |

The processor time for one operation in microseconds, as client + database:

| In µs | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | 453 + 676 | 551 + 328 | 183 + 803 | **178 + 231** |
| Append 1 event, 10 at once | 214 + 589 | 468 + 309 | 201 + 975 | **162 + 86** |
| Append 20 events | 604 + 2,099 | 1,357 + 1,779 | 436 + 882 | **304 + 296** |
| Find 20 events by tag | 358 + 332 | **341 + 100** | 279 + 205 | 257 + 282 |
| Find 20 events by tag, 10 at once | 164 + 353 | **299 + 101** | 516 + 211 | 499 + 277 |
| Load, decide, append | 987 + 1,530 | 1,161 + 679 | **530 + 556** | 594 + 633 |
| Load, decide, append, 10 at once | 454 + 1,326 | 1,096 + 714 | 557 + 596 | **617 + 420** |

## Decisions with a long history

The more events a decision by tags depends on, the longer they take to load. With [`cache_by_tags`](/events/optimizing#remember-decisions), a PyMarten process remembers what they result in, and only reads what is new. These are commands as above, one at a time:

| In a second | .NET Marten | PyMarten | PyMarten, remembered |
|---|---:|---:|---:|
| With 20 events | **345** | **345** | 344 |
| With 200 events | 180 | 244 | **344** |
| With 2,000 events | 89 | 49 | **355** |

This is the best case: the same ten trips again and again, and nobody else adds events to them.

## Events by stream

.NET Marten and PyMarten use the same tables here.

| In a second | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | **646** | 633 |
| Append 1 event, 10 at once | **4,280** | 2,490 |
| Append 20 events | **447** | 374 |
| Read a stream of 20 events | **3,650** | 2,590 |
| Read a stream of 20 events, 10 at once | **11,170** | 4,270 |
| Load, decide, append | **480** | 442 |
| Load, decide, append, 10 at once | **2,570** | 1,140 |
| Read all events (events) | **210,000** | 118,000 |

The processor time in microseconds for one operation, or for one event in the last row, as client + database:

| In µs | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | 426 + 445 | **442 + 219** |
| Append 1 event, 10 at once | **202 + 381** | 399 + 198 |
| Append 20 events | **520 + 1,102** | 960 + 815 |
| Read a stream of 20 events | 314 + 143 | **282 + 78** |
| Read a stream of 20 events, 10 at once | **140 + 149** | 234 + 76 |
| Load, decide, append | 849 + 833 | **978 + 399** |
| Load, decide, append, 10 at once | **391 + 711** | 873 + 413 |
| Read all events (events) | **6.8 + 0.7** | 8.1 + 1.2 |

## Several processes

One Python process uses one core. If many tasks run at once, start a second process, for example with `uvicorn --workers 2`. The same ten tasks, divided among the processes:

| In a second | PyMarten, 1 process | PyMarten, 2 processes | .NET Marten |
|---|---:|---:|---:|
| Append 1 event | 2,600 | 3,600 | **4,280** |
| Read a stream of 20 events | 4,230 | 7,570 | **11,170** |
| Load, decide, append | 1,160 | 1,880 | **2,570** |
| Append 1 event with a tag | 2,070 | 3,030 | **3,330** |
| Find 20 events by tag | 3,280 | 5,970 | **6,580** |
| Load, decide, append by tag | 936 | 1,450 | **1,760** |

More than two processes were no faster here, because the database shares the 4 cores.

## Rebuilding projections

How many events the [daemon](/events/projections/async-daemon) applies in a rebuild, in one process and with the database in memory:

| Events in a second | .NET Marten | PyMarten |
|---|---:|---:|
| One document for each stream | **104,000** | 84,000 |
| Documents from many streams | **90,000** | 84,000 |

## What the numbers say

- **By stream, .NET Marten is ahead of PyMarten in every row for speed**, by about 2% when one event is appended at a time.
- **By tag, both are within about a tenth of each other with one task at a time**, except for appending 20 events, where .NET Marten is ahead.
- **With ten tasks at once, .NET Marten is 1.6 to 2.6 times as fast.** One Python process uses one core, while .NET uses all of them. With [two processes](#several-processes), PyMarten gets to between 68% and 91% of .NET Marten.
- **By stream, PyMarten needs less time in the database** for each operation than .NET Marten, about half of it for most, except when it reads all events. Its limit is Python.
- **Long histories are where remembering pays off.** With 2,000 events, a decision by tags is about 7 times as fast as without it, and 4 times as fast as in .NET Marten, which loads the events each time. Without it, PyMarten is slower than .NET Marten there.
- **By stream, commands are faster than by tag** in both. Decide by stream where one stream is enough.
- **UmaDB needs the least processor time for appends.** For commands by tag, it and .NET Marten are the fastest if ten run at once. One at a time, it appends fewer events in a second than the others.
- **`eventsourcing` on PostgreSQL is the fastest at single commands by tag**, and at appending 20 events. Its appends hardly get faster with ten at once.

## How it was measured

- **Machine:** a virtual machine with 4 cores of an AMD Ryzen 7 255 and a virtual disk. The client and the database share it.
- **Versions:** Marten 10.8.0-alpha.3 on .NET 10, PyMarten 0.1.0a7 on Python 3.14, `eventsourcing` 10.0.0b5 (a beta) with `eventsourcing-umadb` 0.5.0b13 (also a beta), PostgreSQL 18.7, and the UmaDB image of 2026-12-12. Measured on 2026-12-31.
- **Data:** 1,000 trips with 20 small events each, in a new database on disk. PostgreSQL ran `vacuum analyze` before the measurements, which it otherwise does by itself after a while. Without it, PostgreSQL can take much longer to find events by tag.
- **Time:** two seconds for each number after a warm-up, in three rounds. The tables show the medians. The rounds were within about a tenth of each other, except for reading all events with .NET Marten, which varied by more than half and was measured seven times. Rebuilds were repeated three times in one run. Each program ran alone, with a new database and after a pause of 15 seconds.
- **Commands:** load 20 or more events, build the state, decide, and append one event, unless somebody else was faster.
- **Long histories:** ten trips of each length, and 200 commands for each number, divided among them.
- **Appends** create a new stream. With `eventsourcing`, they use a new tag, which must not exist yet.
- **At once:** ten tasks in one process, or ten threads with `eventsourcing`. PyMarten in several processes was measured twice, and the table shows the average. The numbers for .NET Marten next to it are those of the tables above.
- **Settings:** the defaults, except for a pool of ten connections for `eventsourcing` on PostgreSQL, where it ran with its event store for tags, `eventsourcing.postgres.dcb`.

## What cannot be compared

- UmaDB stores events only. Marten and PyMarten also write a stream, its version and the tags, and can store documents and projections in the same transaction.
- In the rows by tag, PyMarten and .NET Marten keep each event in a stream as well.
- The authors of the other libraries might set them up differently. If you know a better way, please [open an issue](https://github.com/mysticmind/pymarten/issues).

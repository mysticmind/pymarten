# Performance

How PyMarten compares with .NET Marten, and with the Python library [eventsourcing](https://github.com/pyeventsourcing/eventsourcing) on PostgreSQL and on [UmaDB](https://github.com/umadb-io/umadb). All of it was measured on one small machine, so compare the columns rather than expect these numbers elsewhere. The best of each row is bold.

## Events by tag

Each event is tagged with the id of its trip, and a decision depends on the events with that tag, as in [Dynamic Consistency Boundary](/events/dcb). *ES + PG* is `eventsourcing` on PostgreSQL, and *ES + UmaDB* is `eventsourcing` on UmaDB.

| In a second | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | **535** | 531 | 484 | 414 |
| Append 1 event, 10 at once | **2,870** | 1,870 | 538 | 2,100 |
| Append 20 events | 289 | 255 | **429** | 311 |
| Find 20 events by tag | 2,080 | **2,120** | 1,820 | 1,990 |
| Find 20 events by tag, 10 at once | **6,540** | 3,290 | 2,360 | 2,850 |
| Load, decide, append | 353 | 359 | **459** | 319 |
| Load, decide, append, 10 at once | 1,660 | 904 | 777 | **1,770** |

The processor time for one operation in microseconds, as client + database:

| In µs | .NET Marten | PyMarten | ES + PG | ES + UmaDB |
|---|---:|---:|---:|---:|
| Append 1 event | 628 + 687 | 599 + 347 | 185 + 813 | **181 + 233** |
| Append 1 event, 10 at once | 274 + 619 | 528 + 327 | 194 + 945 | **160 + 87** |
| Append 20 events | 797 + 2,120 | 1,230 + 1,702 | 431 + 851 | **307 + 298** |
| Find 20 events by tag | 348 + 333 | **336 + 109** | 280 + 203 | 259 + 284 |
| Find 20 events by tag, 10 at once | 166 + 354 | **304 + 110** | 520 + 210 | 500 + 279 |
| Load, decide, append | 1,130 + 1,443 | 1,197 + 740 | **528 + 541** | 591 + 631 |
| Load, decide, append, 10 at once | 504 + 1,263 | 1,104 + 725 | 562 + 594 | **618 + 422** |

## Events by stream

.NET Marten and PyMarten use the same tables here.

| In a second | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | **614** | 583 |
| Append 1 event, 10 at once | **3,580** | 2,220 |
| Append 20 events | **427** | 374 |
| Read a stream of 20 events | **3,630** | 2,570 |
| Read a stream of 20 events, 10 at once | **11,100** | 4,130 |
| Load, decide, append | **459** | 414 |
| Load, decide, append, 10 at once | **2,280** | 1,070 |
| Read all events (events) | **276,000** | 119,000 |

The processor time in microseconds for one operation, or for one event in the last row, as client + database:

| In µs | .NET Marten | PyMarten |
|---|---:|---:|
| Append 1 event | 586 + 467 | **512 + 229** |
| Append 1 event, 10 at once | 261 + 409 | **449 + 209** |
| Append 20 events | 710 + 1,109 | **896 + 789** |
| Read a stream of 20 events | 316 + 144 | **285 + 78** |
| Read a stream of 20 events, 10 at once | **138 + 150** | 242 + 77 |
| Load, decide, append | 1,023 + 850 | **1,045 + 423** |
| Load, decide, append, 10 at once | **443 + 740** | 924 + 431 |
| Read all events (events) | **4.5 + 0.7** | 8.1 + 1.2 |

## Several processes

One Python process uses one core. If many tasks run at once, start a second process, for example with `uvicorn --workers 2`. The same ten tasks, divided among the processes:

| In a second | PyMarten, 1 process | PyMarten, 2 processes | .NET Marten |
|---|---:|---:|---:|
| Append 1 event | 2,250 | 2,910 | **3,580** |
| Read a stream of 20 events | 4,150 | 7,400 | **11,100** |
| Load, decide, append | 1,100 | 1,770 | **2,280** |
| Append 1 event with a tag | 1,880 | 2,420 | **2,870** |
| Find 20 events by tag | 3,230 | 6,010 | **6,540** |
| Load, decide, append by tag | 917 | 1,370 | **1,660** |

More than two processes were no faster here, because the database shares the 4 cores.

## Rebuilding projections

How many events the [daemon](/events/projections/async-daemon) applies in a rebuild, in one process and with the database in memory:

| Events in a second | .NET Marten | PyMarten |
|---|---:|---:|
| One document for each stream | **108,000** | 85,000 |
| Documents from many streams | **94,000** | 84,000 |

## What the numbers say

- **By stream, .NET Marten is ahead of PyMarten in every row for speed**, by about 5% when one event is appended at a time.
- **By tag, both are level with one task at a time**, except for appending 20 events, where .NET Marten is ahead.
- **With ten tasks at once, .NET Marten is 1.5 to 2.7 times as fast.** One Python process uses one core, while .NET uses all of them. With [two processes](#several-processes), PyMarten gets to between 67% and 92% of .NET Marten.
- **By stream, PyMarten needs less time in the database** for each operation than .NET Marten, about half of it for most. Its limit is Python.
- **By stream, commands are faster than by tag** in both. Decide by stream where one stream is enough.
- **UmaDB needs the least processor time for appends**, and is the fastest for commands by tag if ten run at once. One at a time, it appends fewer events in a second than the others.
- **`eventsourcing` on PostgreSQL is the fastest at single commands by tag**, and at appending 20 events. Its appends hardly get faster with ten at once.

## How it was measured

- **Machine:** a virtual machine with 4 cores of an AMD Ryzen 7 255 and a virtual disk. The client and the database share it.
- **Versions:** Marten 10.7.0 on .NET 10, PyMarten after 0.1.0a4 on Python 3.14, `eventsourcing` 10.0.0b5 (a beta) with `eventsourcing-umadb` 0.5.0b13 (also a beta), PostgreSQL 18.7, and the UmaDB image of 2026-12-12. Measured on 2026-12-30.
- **Data:** 1,000 trips with 20 small events each, in a new database on disk. PostgreSQL ran `vacuum analyze` before the measurements, which it otherwise does by itself after a while. Without it, finding events by tag was several times slower.
- **Time:** two seconds for each number after a warm-up, in three rounds. The tables show the medians. The rounds were within about a tenth of each other, except for reading all events with .NET Marten, which varied by half. Rebuilds were repeated three times in one run.
- **Commands:** load 20 or more events, build the state, decide, and append one event, unless somebody else was faster.
- **Appends** create a new stream. With `eventsourcing`, they use a new tag, which must not exist yet.
- **At once:** ten tasks in one process, or ten threads with `eventsourcing`. The numbers for .NET Marten next to several processes are those of the tables above.
- **Settings:** the defaults, except for a pool of ten connections for `eventsourcing` on PostgreSQL, where it ran with its event store for tags, `eventsourcing.postgres.dcb`.

## What cannot be compared

- UmaDB stores events only. Marten and PyMarten also write a stream, its version and the tags, and can store documents and projections in the same transaction.
- In the rows by tag, PyMarten and .NET Marten keep each event in a stream as well.
- The authors of the other libraries might set them up differently. If you know a better way, please [open an issue](https://github.com/mysticmind/pymarten/issues).

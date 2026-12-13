# Load tests

`tests/load` runs the service's binary against real Postgres. Two apps share one relay connection, as the apps of one relay do. The quiet app writes a row every 50 ms that a page follows, and the suite measures how long each change takes from its commit to reaching the relay. Meanwhile the noisy app goes through honest mistakes and floods, one phase at a time.

## Running them

They run on Linux only, as they read the service's memory and CPU from `/proc`. They need a disposable Postgres 18 server with `wal_level=logical`, reached as a superuser, such as the image's `postgres`: the suite creates databases, and in each a publication of all tables, which only a superuser may create. Each app gets a database of its own, `load_quiet` and `load_noisy`, made afresh and dropped with its slot at the end:

```sh
docker run -d --name pcs-load -e POSTGRES_PASSWORD=test -p 127.0.0.1:5432:5432 postgres:18 -c wal_level=logical
PCS_TEST_DATABASE_URL=postgres://postgres:test@127.0.0.1:5432/postgres \
PCS_LOAD_REPORT=load-report.md \
go test -tags load -timeout 25m -v ./tests/load/
```

A run takes about two minutes. It logs one line for each phase, and `PCS_LOAD_REPORT` names a file for the markdown table of all of them. The service's log is shown when the test fails.

## What it checks

The test fails when the relay connection ends, when a change of the quiet app never reaches the relay, when one takes longer than a second, when a million-row transaction raises the service's memory by more than 64 MiB, or when a live query on columns the rows lack, or one that opens while the app's tail is full, ends with `gap`: the first as one does when matching falls behind, the second as one placed where the next transaction the tail drops leaves it. In that phase a transaction leaves the tail every few milliseconds, often enough to land between a page's placing and its first read, yet the tail takes most of a minute to turn over, so a correct service places each page long before the tail drops what its snapshot did not see. The test also fails when the noisy app's writers get an error or commit nothing, or when a page cannot take the snapshot to read again. For each phase it also reports the service's peak resident memory and CPU, and what the relay was sent, by app and kind.

| Phase | What the noisy app does |
|---|---|
| baseline | nothing |
| million-row transaction | no page is open; one transaction inserts 1,000,000 rows of 100 bytes, which passes `max_transaction_bytes`, so the service keeps a marker of its table |
| huge transaction | 1,000 pages, each of one user, then one transaction inserts 1,000,000 rows, 1,000 for each user |
| huge rows | 50 pages of every blob, then one transaction inserts 20 rows of 10 MB |
| unindexed live queries | 1,000 pages whose only condition is a range |
| live queries on absent columns | 100 pages of 999 equalities each, on 99,900 columns the table lacks, then 4 writers insert 10 rows at a time for 15 s |
| live queries of a whole table | 10,000 pages of every row of the table, then 4 writers insert 10 rows at a time for 15 s |
| thousands of live queries | 12,000 pages of one user each, then 4 writers insert 10 rows at a time for 15 s |
| write flood | the pages stay open, and 16 writers insert one row at a time for 15 s |
| pages opened while the tail is full | 12,000 one-row transactions fill the app's tail of 10,000; then 2 writers insert one row every 10 ms for 15 s, each transaction dropping the oldest, while 5,000 pages of the users they change open |
| register flood | 30,000 registers sent at once |

Pages whose registration gets `gap` read again after a second and register anew, as the relay's pages do.

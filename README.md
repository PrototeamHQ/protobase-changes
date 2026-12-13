# protobase-changes

Write-efficient Postgres change tracking for live queries, replicas, webhooks and push notifications, with an Iceberg archive for history and analytics.

## Architecture

Postgres writes every committed change to its write-ahead log (WAL) before anything else. Logical replication turns that log into row changes: which table, which key, and the old and new values. A reader follows it through a replication slot, which marks how far the reader got; Postgres keeps the WAL from that point on until the reader confirms it. Reading changes this way is called change data capture (CDC), and it needs no extra writes: no triggers, no outbox table.

protobase-changes is that reader. It runs next to the app and the relay:

```mermaid
flowchart LR
  App["Protobase app<br/>decides access, issues tokens"]
  PG[("Postgres")]
  Changes["protobase-changes<br/>reads, matches, keeps cursors"]
  Relay["protobase-realtime<br/>holds user sockets"]
  Users["Browsers and apps"]
  Pull["Replicas and ETL"]
  Push["Webhooks, functions, push sender"]
  Archive[("Iceberg archive<br/>object storage")]

  App -- writes --> PG
  PG -- logical replication --> Changes
  App -- live tokens --> Users
  Users -- one socket --> Relay
  Relay -- subscriptions --> Changes
  Changes -- matched changes --> Relay
  Changes -- pull by cursor --> Pull
  Changes -- batches --> Push
  Changes --> Archive
```

- **The app (Protobase)** serves data and issues every token, with its access rules inside. It holds no sockets and no delivery state, so it can sleep.
- **protobase-changes** holds one replication slot per app database, matches conditions against each changed row and keeps cursors. Access is decided in the app, never here.
- **[protobase-realtime](https://github.com/PrototeamHQ/protobase-realtime)**, the relay, holds one connection per user for live queries, notifications, events and presence.

Replicas connect to protobase-changes directly, not through the relay: a backfill would slow every user's live updates, and the relay keeps nothing to replay.

## Design choices

One service reads every change once and serves every way changes leave the database. Each choice below solves a problem that usually needs its own tool.

- **Read the WAL instead of triggers.** Postgres already logs every change, so one replication slot per database replaces outbox tables, triggers and a job row per destination. A write stays one write.
- **The app writes the actor into the WAL.** Who made a change travels as one small logical message per transaction, in the same round trip as the write. No extra table.
- **The app decides access, the service stays simple.** The app turns the user's filter plus the resource's access rule into plain conditions on one row. Subqueries such as "channels I belong to" are resolved when the token is issued, and the app refreshes the subscription when access changes. The service only matches conditions; it never evaluates access rules.
- **Live tokens come with the data.** A list request with `Prefer: live` returns an encrypted token in a header: the conditions, the user and session, and the cursor of the snapshot that was read. Nothing slips between the read and the subscription, and the client can read nothing in the token. Caching stays with the endpoint.
- **One socket per user.** Pages connect only to the relay, which carries live queries, notifications, events and presence. The relay registers each socket's conditions with this service over one connection and routes the matches.
- **Live queries and replication are the same thing.** A replica gets a token with `payload: raw` and no conditions, or a slice such as one tenant. Same matcher, same cursors, same resume.
- **Cursors instead of acknowledgements.** Every message carries a cursor; a consumer that reconnects sends the last one back. No acknowledgement on top of TCP, nothing lost.
- **Each destination has its own cursor.** Webhooks are batched and signed, and a failing receiver waits and retries without holding up the others or skipping anything. At the retry limit it pauses or dead-letters, chosen per destination.
- **Durable without a disk of its own.** The service confirms its place in the slot only after a segment is safely in object storage. Until then Postgres keeps the WAL, so a crash re-reads and loses nothing.
- **The archive is Iceberg.** Every change becomes a row in one Iceberg table per resource, readable by DuckDB, Spark, Trino and ClickHouse. With short retention it is cheap enough for every app, and the same files give record history, an audit log, replay and analytics.
- **Renames survive history.** Schema changes travel in the WAL in order with the rows, and columns keep stable field ids, so old versions read under today's names.
- **Erasure works on an archive.** Personal fields are encrypted per person when archived; deleting that person's key erases them in every copy.
- **Push uses the same stream.** A notification is a row naming its audience. The push sender expands the audience at delivery, skips people who are online, renders once per language, and retracts the push when the row is deleted. Without this service, the app calls the same sender directly.

## Protocols

- **Sockets:** Phoenix V2 frames, so stock Phoenix clients work. Pages use the relay's WebSocket, or SSE where proxies block WebSockets.
- **Pull:** WebSocket, SSE and HTTP long polling, each resuming from `?cursor=`.
- **Events:** CloudEvents in every transport. Webhooks get CloudEvents batches signed with Standard Webhooks.

## A live token

A list or record request opts in with the standard `Prefer` header (RFC 7240). Without that header, the app builds no token at all. The token arrives in a response header, so the body stays plain data and caches and ETags are undisturbed:

```http
GET /api/v1/messages?channel_id=xyz
Prefer: live

HTTP/1.1 200 OK
Preference-Applied: live
Protobase-Live: eyJhbGciOiJkaXIiLCJlbmMiOiJBMjU2R0NNIn0...
Vary: Prefer
```

The token is a JWE, encrypted with AES-256-GCM under a key that the app, the relay and protobase-changes share. The client can read none of it. Decrypted:

```json
{
  "iss": "https://shop.example", "sub": "u42", "sid": "s9", "exp": 1795480000,
  "payload": "thin",
  "cursor": "0/1A2B3C",
  "subs": [ { "resource": "messages",
              "where": { "and": [ { "eq": ["channel_id", "xyz"] },
                                  { "eq": ["tenant_id", "t1"] } ] } } ]
}
```

- `sub` and `sid` bind this token to one user and session. The relay checks them against the socket, along with expiry and revocation, so a copied token is useless.
- `payload` sets the shape of each change: `thin` for live queries, `raw` for the stored rows a replica needs.
- `cursor` marks the snapshot the list was read from, so no change slips between the read and the subscription. Each notice carries a fresh cursor to resume from.
- `where` combines the request's filter, `channel_id`, with the access rule, `tenant_id`. protobase-changes only ever sees plain conditions like these.
- `subs` lists each resource by table name, or as `schema.table` outside the public schema. A table whose schema or name holds a dot is never sent, since its resource could name another table too. There is no wildcard: a full replica lists every resource, so a table added later is never granted by accident.

### Conditions

A `where` is one condition on the changed row, an object of one operator:

| Condition | Meets the row when |
| --- | --- |
| `{"eq": [column, value]}`, `neq`, `lt`, `lte`, `gt`, `gte` | the column `=`, `<>`, `<`, `<=`, `>`, `>=` the value |
| `{"in": [column, [value, ...]]}` | the column equals one of the values |
| `{"between": [column, low, high]}` | `low <= column <= high` |
| `{"is_null": column}` | the column is null |
| `{"and": [...]}`, `{"or": [...]}`, `{"not": condition}` | as in SQL |

- A value is a string, a number or a boolean. A number compares numerically, so `12.5` meets `12.50`; a string compares with the column's text byte by byte, as under the C collation; a boolean compares with `t` or `f`.
- Null works as in a SQL `WHERE`: comparing with it is unknown, and only a condition that holds lets a row in. So `neq` never meets a null; add `{"is_null": column}` with `or` for that.
- A subscription that requires a column to equal a value, through `eq` or `in` joined by `and` at its top, is found by a hash lookup of the changed row's value. Only the others are tested against every change of their resource, so tokens should lead with such an equality, as the access rule's `tenant_id` gives. A live query on [the relay's connection](#the-relays-connection) with a `where` must have one, as [Efficient live queries](#efficient-live-queries) says.
- The relay's live queries of one app share one index. Each is looked up by the equality whose values the fewest live queries require when it registers, such as a page's person or channel rather than the workspace every page shares. A changed row then costs one lookup per indexed column, and a test of only the live queries filed under its values.

Each change goes out once, with every subscription of the token it concerns and what it did there: `enter` when the row meets the conditions now and did not before, `update` when it meets them now, and `leave` when it met them and no longer does or was deleted. A truncate leaves every subscription to its table. A row's values show only where a subscription has the row in: an `enter` carries no old row and a `leave` no new row.

The old row decides `enter` and `leave`, and under the default replica identity the WAL holds only its key. Without it, an update the conditions let in comes as `update`, and an update or delete that may have left is not sent at all, since telling would show a row the subscription may not read. <gap>Under the default replica identity, a subscription on columns outside the key cannot learn of an update that left it or of a delete because looking up the old row is not implemented.</gap>

Some rules need a subquery, such as "channels I belong to". The app turns the subquery's result into constants when it issues the token. Could that go stale? Yes. When a membership changes, the app calls `live.refresh({ user })`, and the token's expiry caps anything missed.

## Self-hosting

**Development:** `protobase dev` sets it up for you. It downloads protobase-changes, starts it next to your app and the relay, and keeps the archive in `.protobase/changes/` with a short retention.

**Production:** run it next to your app and the relay:

```sh
protobase-changes --config changes.json
```

- **Download:** each GitHub release carries a binary for Linux, macOS and Windows, as [Releases](#releases) says. <gap>A release cannot ship a container image because an image build is not implemented.</gap>
- **State:** destination cursors go in a `changes` schema in your app's database, or in a SQLite file.
- **Updates:** `protobase-changes --config changes.json --migrate` applies the schema of each app database, its [revocations](#revocation) table, and of each store, then exits. Run it at each update, before the new version starts; it applies what is missing in one transaction for each app database and one for each store, also when they share a database. A failure leaves what that transaction would have changed as it was, while what an earlier transaction applied stays. Startup never migrates: an app whose database or store is behind serves or delivers nothing until it is migrated, and the other apps run.
- **Archive:** any S3-compatible bucket or a local directory.

### Configuration

The config lists every app database to follow; unknown fields stop startup.

```json
{
  "listen": ":8080",
  "apps": [
    {
      "name": "shop",
      "database_url": "postgres://changes@db.internal/shop",
      "slot": "protobase_changes",
      "publication": "protobase_changes",
      "tail_transactions": 10000,
      "tail_bytes": 67108864,
      "max_row_bytes": 1048576,
      "max_transaction_bytes": 16777216,
      "issuer": "https://shop.example",
      "key_files": ["/run/secrets/shop_changes_key"],
      "relay_key_files": ["/run/secrets/shop_relay_key"],
      "store": { "kind": "postgres", "url": "postgres://changes@db.internal/shop" },
      "functions_url": "http://shop.internal/api/functions",
      "quotas": { "changes_per_second": 5000, "connections": 200 },
      "live": { "transaction_rows": 500, "transaction_tests": 1000000, "lag_seconds": 10, "queries": 10000, "query_terms": 1000, "terms": 200000 }
    }
  ]
}
```

- `listen`: the address the pull, destination and relay endpoints serve on.

- `slot`: the logical replication slot, created with the `pgoutput` plugin on first start and reused after. A slot of that name with another plugin or on another database stops startup; it is never dropped. A slot Postgres invalidated is dropped and created again, as [Running without it](#running-without-it) says.
- `publication`: must exist before startup, as [Postgres requirements](#postgres-requirements) says.
- Slot and publication names are lowercase letters, digits and underscores, up to 63 characters, not starting with a digit.
- `tail_transactions`: how many of the latest committed transactions stay in memory.
- `tail_bytes`, 64 MiB when left out: the memory, about, those transactions may take; past it the oldest leave first, as past `tail_transactions`. The newest one always stays.
- `max_row_bytes`, 1 MiB when left out, and `max_transaction_bytes`, 16 MiB when left out: the memory, about, one row change and one transaction may take before the service keeps only their keys, as [Size limits](#size-limits) says. Each bound is at least 65536, and `max_row_bytes` at most `max_transaction_bytes`.
- `issuer`: the `iss` of the app's tokens, and the `source` of its events.
- `key_files`: files that each hold one 32-byte key the app shares, base64url without padding. The first one encrypts cursors; every one opens tokens and cursors, so a new key goes first and the old one stays listed until what it sealed has expired.
- `relay_key_files`: optional, files that each hold one key, in the format of `key_files`, that the [relay's connection](#the-relays-connection) authenticates with for this app. Keep them apart from `key_files`: a relay key opens no token or cursor.
- `archive`: optional, the app's Iceberg archive below. Without it the service confirms the slot itself, up to where no consumer needs the WAL any longer.
- `store`: where [destinations](#destinations) and their cursors are kept, `{"kind": "postgres", "url": ...}` for a `changes` schema in that database, or `{"kind": "sqlite", "path": ...}` for a file. Without it the app has no destinations.
- `functions_url`: where the app serves its API functions, which [function destinations](#functions) call by name.
- `quotas`: bounds on the app's share of a process that serves many apps, each unlimited when left out:
  - `changes_per_second`: the row changes its stream takes in per second, a second's worth at once. An app writing faster falls behind on its own and the other apps keep their pace. Postgres keeps its WAL meanwhile, so nothing is lost while the lag stays under `max_slot_wal_keep_size`; past it, the slot is invalidated, as [Running without it](#running-without-it) says.
  - `connections`: the consumers pulling its changes at once, over every transport; one more gets `429`.
- `live`: bounds on the app's live queries on [the relay's connection](#the-relays-connection), each with a default. The first three bound the work a transaction makes for them and how long it may wait: a live query past one ends with `gap`, and its page reads again, which costs less than the work it stops or the backlog it skips. The others bound the app's live queries at once, counted over every connection of the relay: a register past one is `refused`, with a reason that names the bound:
  - `transaction_rows`, 500 when left out: the rows of one transaction one live query is sent. A live query that one transaction changes more of its rows of gets none of them.
  - `transaction_tests`, 1,000,000 when left out: the terms of live queries' conditions one transaction's changed rows are tested against, each test counting the terms of the conditions it tests, as `query_terms` counts them, or one for a live query with no `where`: a few hundredths of a second of work. Once matching a transaction reaches it, every live query of a table the rest of the transaction changes gets none of it. Only the live queries filed under a changed row's values are tested, besides those with no `where`, so this takes many live queries that share their most selective value and that the rows do not meet, such as thousands of pages that require only the workspace, or thousands of live queries of a whole table.
  - `lag_seconds`, 10 when left out and at most 86,400, a day: how long a transaction may wait for a live query that has not had it, from when the service took it in, or from when the live query registered, if later. A live query the service gets to later, such as while it matches a burst of the app's transactions, gets none of it. Once every live query behind has ended, the service skips the rest of the backlog rather than sending pages changes they would show late.
  - `queries`, 10,000 when left out: the app's live queries.
  - `query_terms`, 1,000 when left out: the terms of one live query. Each condition counts one, as does each value an `in` lists, each sub with no `where`, each `key` column and each field it reads.
  - `terms`, 200,000 when left out: the terms of the app's live queries together, which the memory they take follows, about 500 bytes for each term. It must be at least `query_terms`.
- `sleeping`, `false` when left out: the app's database sleeps, so nothing connects to it, as [Sleeping databases](#sleeping-databases) says.

### Many apps

One process follows every app its config lists, each with its own replication connection, slot, feed and destination workers, and nothing on one app's path is shared with another. An app whose database or store fails holds back only itself: it reads or delivers again after a wait of a second, doubling up to a minute, and back to a second once it ran a minute, while the other apps go on. Whatever ended the connection, such as a crash, a restart or a database stopped under load, the app's consumers stay: its streams and the relay's connection stay open, its live queries stay registered and hear nothing meanwhile, and once the database is back each goes on after the last change it got, since the slot kept the WAL. Startup still stops on an invalid config or an unreadable key file. An app whose store is behind or cannot be reached at startup delivers nothing until it is migrated or reachable, while the other apps run; until its destinations have loaded, puts and resumes of them get `503`.

**Reloading:** on `SIGHUP` the process reads its config file again and switches to its apps without a restart. The endpoints serve the new set of apps at once:

- A new app starts, as at startup.
- A removed app stops, as at shutdown: its slot stays, never dropped. Its open streams end, a long poll gets `404` and a WebSocket closes with `1001`, and new requests get `404`.
- A changed app, one whose entry differs other than in `sleeping` or whose key files hold other keys, restarts on its own, as on a restart of the process: its open streams end, a long poll gets `503` and a WebSocket closes with `1012`, and its consumers resume from their cursors.
- Every other app goes on untouched, its open streams included. One whose `sleeping` changed only stops or starts reading its database, as [Sleeping databases](#sleeping-databases) says.
- `listen` cannot change on reload: that takes a restart.

A config that is invalid, changes `listen`, names a key file that cannot be read or a catalog that cannot be opened changes nothing: the running config keeps running and the error is logged. The relay's connections whose key covers other apps after a reload close, and the relay connects again to the apps it covers now.

### Sleeping databases

A platform that stops an idle app's database and starts it again on demand tells the service with the app's `sleeping`, and a reload: `true` before it stops the database, and `false` once the database takes connections again.

- While the database sleeps, nothing of the app connects to it: its stream, the confirmer of its slot and its destinations stop, with no retry and nothing logged. A retry of a destination that falls due meanwhile goes after the wake, and a try cut off by the sleep counts as no try and goes again after the wake under the same `webhook-id`. A put of its destinations or a resume answers `503` until the wake, as its store may be that database; the sleep ends a put under way. Its archive goes on, as it reads only what the stream took in.
- Everything the app serves stays as it is: its streams and the relay's connection stay open, its live queries stay registered, and none of them hears anything. A register meanwhile is served as at any time.
- On the wake the app reads again at once, without the wait after a failure, from after the last change it took in: the slot kept the WAL, so every change written since, such as by the login that woke the database, reaches its consumers. A database that does not take connections yet is tried again after a wait, as after any failure.
- An app that starts sleeping, at startup or as a new app on a reload, connects to nothing until its wake, and its consumers wait for its stream as when it starts.

### Archive

Every change becomes one row of an Iceberg table per Postgres table, committed through the app's own Iceberg catalog:

```json
"archive": {
  "catalog": {
    "type": "rest",
    "url": "https://catalog.example/catalog",
    "warehouse": "shop",
    "credential": "client_id:client_secret",
    "properties": { "s3.endpoint": "https://s3.example", "s3.region": "eu-1" }
  },
  "namespace": "shop",
  "segment_bytes": 67108864,
  "segment_seconds": 900,
  "retention_hours": 168
}
```

- `catalog`: an Iceberg REST catalog at `url`, with its `warehouse`, and an OAuth2 client `credential` or a bearer `token` when it needs one. `properties` pass on to the catalog client and its file IO as they are, such as `s3.access-key-id` and `s3.secret-access-key` when the catalog vends no storage credentials. For development, `"type": "sql"` keeps the catalog in a SQLite file at `path` and new tables at `warehouse`, a `file://` folder or an `s3://` bucket path.
- `namespace`: the app's Iceberg namespace. It holds a namespace per Postgres schema, each with a table per Postgres table, such as `shop.public.messages`.
- `segment_bytes`, `segment_seconds`: changes collect in memory until about `segment_bytes` of values or `segment_seconds` have passed since the first, at most 900, then go out as one Parquet file per table.
- `retention_hours`: how long changes and table snapshots are kept, at most 2562047 (about 292 years).

Each row holds `commit_lsn`, `xid`, `commit_time`, `seq` (the change's position in its transaction), `operation` (`insert`, `update`, `delete`, `truncate`, or `too_large` for a change past the [size limits](#size-limits)), `actor` (the transaction's last `protobase_actor` message before the change), `unchanged` (the columns whose large values an update left unchanged and the WAL did not repeat), and three structs with a field per column: `key`, `old` and `new`, each null when the WAL sent no such row. A struct joins the table once a change has columns for it, as Parquet stores no empty struct. Booleans, integers, floats, bytea, dates and timestamps keep their types; every other type, such as numeric, uuid, json or time, is stored in its Postgres text format. A time stays text because Postgres allows `24:00:00`, which an Iceberg time cannot hold. <gap>A timestamp after the year 294246 stops the archive because Iceberg counts microseconds from 1970 and storing such a timestamp in another form is not implemented.</gap>

Tables are partitioned by the hour of `commit_time`. Once an hour, every table of the app drops the hours that ended before its retention began, expires the snapshots older than the retention, and merges each finished hour's segment files.

**Schema changes** follow the WAL in order with the rows, and fields keep their Iceberg field ids:

- A new column adds a field. A dropped column keeps its field, null from then on.
- A widening from int to bigint or from real to double precision promotes the field.
- Any other type change moves the old field aside as `<column>__1` (or the next free number), where its values stay readable, and adds a new field. A field moved aside carries a doc that marks it retired, and no column writes to it again: when a new column takes its name, it moves aside once more.
- A rename keeps the field id when the app announces it in the same transaction as the `ALTER TABLE`, as the WAL alone cannot tell a rename from a drop and an add:

  ```sql
  SELECT pg_logical_emit_message(true, 'protobase_schema',
    '{"rename":{"schema":"public","table":"messages","from":"text","to":"body"}}');
  ```

  Without it, the new name becomes a new field. The renamed field's doc names the rename and its WAL position, and any other field of the new name, in any of the three structs, moves aside.

**Durability:** a segment commits table by table, each in one catalog commit together with the position it reached, and the slot is confirmed only after every table of the segment committed. A schema change splits a table's commit: the rows before it commit first, then each of its schema updates in a catalog commit of its own, then the rows after it, so the rows of every commit name the fields of the schema they commit with. After a crash the service reads the unconfirmed changes again, and each table skips what it already holds, so nothing is lost or archived twice. The archive must keep up with the tail: when the tail drops a transaction the archive has not read, the service stops, and the next start reads it again from the slot. A slot Postgres invalidated leaves the archive without the WAL it lost, and archiving goes on from the new slot. While nothing waits to be archived, the archive confirms the position the server's keepalives report, taken while no transaction was open, at most a segment's time late, so an idle app database does not hold the WAL other databases on the server write. <gap>Personal fields cannot be erased from the archive because per-person encryption is not implemented.</gap>

### Postgres requirements

- `wal_level = logical`, which takes a server restart.
- A role with `REPLICATION` that may connect to the app database.
- A publication of every change of the tables the app serves and of `changes.revocations`, created once by a superuser:

  ```sql
  CREATE PUBLICATION protobase_changes FOR TABLES IN SCHEMA public, TABLE changes.revocations;
  ```

  Add each other schema the app serves, such as `ALTER PUBLICATION protobase_changes ADD TABLES IN SCHEMA billing`; a schema's tables created later join on their own. Postgres 14 publishes no schema, so there list each table instead, such as `CREATE PUBLICATION protobase_changes FOR TABLE public.messages, public.channels, changes.revocations`, and add each new one with `ALTER PUBLICATION protobase_changes ADD TABLE`, since no change of it reaches anyone until then. Postgres sends the service every change of a published table whole, so leave out tables no consumer needs: Protobase's internal schemas `jobs` and `limits`, and the rest of `changes`, hold rows such as a job's payload that can run to megabytes. `FOR ALL TABLES` works too, and publishes them all. Startup stops when the publication is missing, skips inserts, updates, deletes or truncates, or leaves out `changes.revocations` or publishes it with a row filter or a column list without `sid` or `exp`. Once it exists, Postgres refuses UPDATE and DELETE on a published table without a primary key or another replica identity.
- A role that may create the `changes` schema in each app database for `--migrate`. The service's role needs `USAGE` on the schema and `SELECT` on `changes.revocations` and `changes.app_migrations`, and the app's role `USAGE`, `INSERT` and `DELETE` on `changes.revocations` and `SELECT` on its `exp` column, which its expired-row delete reads. Grant them once after the first `--migrate` when they are other roles.
- With a Postgres `store`, a role that may create the `changes` schema for `--migrate`, and read and write its tables after.

### Row changes

Each committed transaction arrives once, in commit order, with its id, commit LSN, end LSN, commit time and row changes. A change names its table, operation (insert, update, delete or truncate), key, and the old and new rows as the WAL states them:

- Values keep Postgres' text format, and a null stays distinct from a large value an update left unchanged, which the WAL does not repeat.
- The old row is only the key, and only on a delete or an update that changes the key, unless the table has `REPLICA IDENTITY FULL`; then it is the whole row.
- The key is the primary key or replica identity index. <gap>Tables with REPLICA IDENTITY FULL get no key because a primary key lookup is not implemented.</gap>

### Size limits

The service counts what each row change and transaction takes in memory, about: its column names and values, and half a kilobyte for each change. Past a bound it keeps only keys, so a migration that rewrites a million rows costs it a few megabytes rather than gigabytes:

- A row change past `max_row_bytes` keeps its key, its old row where that is only the key, and the key columns of its new row, so an update of the key still states both. It is marked too large.
- A transaction past `max_transaction_bytes` keeps only a marker of the tables it changed, without rows. Its changes of `changes.revocations` and its `protobase_schema` messages stay whole; its other messages, broadcasts included, are dropped.

Postgres still sends all of it: the service reads each change and lets go of what it does not keep, so it holds at most one change's message at a time beyond the bounds. Under `REPLICA IDENTITY FULL` a table has no key, so a row change of it cut to its keys keeps none.

What each consumer gets of a row change or a table cut to keys:

- **Live queries** of its table end with `gap`, and their pages read again.
- **Pulling** with a token that reads its table gets `410`, and the consumer resyncs from a snapshot.
- **Destinations** subscribed to its table get it with `"too_large": true`, whatever their conditions, which cannot be tested without the row: a row change with its operation and keys, to read the row by its key, and a table of an oversized transaction with only its `resource`, to read that table again. Named events of its resource are raised the same way, for every rule its operation meets. A relay destination gets none of an oversized transaction's broadcasts.
- **The archive** keeps a row with operation `too_large`: for a row change with only its keys, and for an oversized transaction one row per table it changed with null `key`, `old` and `new`. That row marks a hole in the table's history.

Each cut is logged as one warning that names the app, the table or the transaction, its size, the bound it passed and what each consumer gets. An app logs at most one such warning every 10 seconds; the next one counts those left out.

A new slot exports a snapshot of the database exactly where its stream starts; when taking it fails, the new slot is dropped so the next start takes it again. <gap>The initial state cannot reach anyone because no consumer of the exported snapshot is implemented.</gap>

The service never confirms its place in the slot by reading alone: Postgres keeps the WAL until the archive has committed it or, for an app without an archive, until no consumer can resume from it.

### Logical messages

The app writes transactional logical messages into the WAL, in the same transaction as its rows. Every message whose prefix starts with `protobase_` is attached to its transaction, in order, with its position among the row changes:

```sql
SELECT pg_logical_emit_message(true, 'protobase_actor', '{"sub":"u42","sid":"s9"}');
SELECT pg_logical_emit_message(true, 'protobase_schema', '{"rename":{"schema":"public","table":"messages","from":"text","to":"body"}}');
```

- `protobase_actor`: who made the changes that follow it.
- `protobase_schema`: a schema change, in order with the rows around it, such as the column rename the archive reads.
- `protobase_broadcast`: one [database broadcast](#database-broadcasts), `{"topic": "room:1", "event": "new", "payload": {...}, "private": true}`, as `realtime.send(payload, event, topic, private)` emits it.

The content of `protobase_actor` and `protobase_schema` passes on unchanged as bytes; the payloads above are examples. Messages with other prefixes are skipped. A non-transactional `protobase_` message is skipped with a warning, since it arrives even when its transaction rolls back.

## Pulling changes

A replica or integration reads an app's changes from one address, in one of three transports, each with a bearer token:

```http
GET /apps/shop/changes?cursor=Ab3x...
Authorization: Bearer eyJhbGciOiJkaXIiLCJlbmMiOiJBMjU2R0NNIn0...
```

- **WebSocket:** an upgrade request, with subprotocol `cloudevents.json`: one event per text message.
- **Server-sent events:** `Accept: text/event-stream`. Each event's `id` is its cursor, so a reconnecting event source resumes through `Last-Event-ID` by itself.
- **Long polling:** any other request. It answers with a JSON array of events (`application/cloudevents-batch+json`) as soon as there is one, up to 500, or with a position event after 25 seconds.

The token is the live token above, with `payload: raw` for a replica. Without `?cursor=` the consumer starts at the token's `cursor`, or live from now. It gets the transactions held after that position, then live ones as they commit.

### Events

Every message is a CloudEvent in the structured JSON format, one per committed transaction, with the changes the token may read:

```json
{
  "specversion": "1.0", "id": "kR2vB8...", "source": "https://shop.example",
  "type": "protobase.changes.transaction", "time": "2026-11-24T10:00:00.123456Z",
  "datacontenttype": "application/json", "cursor": "Ab3x...",
  "data": { "changes": [
    { "resource": "messages", "operation": "update", "key": { "id": "42" },
      "new": { "id": "42", "body": "hey", "edited_at": null }, "actor": { "sub": "u42" },
      "subscriptions": [ { "id": 0, "effect": "update" } ] } ] }
}
```

- A `thin` payload holds the resource, operation and key; `raw` adds the old and new rows as the WAL states them, a truncate's `cascade` and `restart_identity`, and the actor of the last `protobase_actor` message before the change. A large value an update left unchanged is left out of `new`, never sent as null.
- `subscriptions` names each subscription the change concerns by its position in the token's `subs`, with its effect, as [Conditions](#conditions) says.
- The `id` stays the same on every replay of a transaction, so a consumer can drop a duplicate. It derives from the last key in `key_files`, so adding a new key first keeps it; retiring that last key changes every id.
- A change the service held only the keys of, as [Size limits](#size-limits) says, ends a stream whose token reads its table with `410`.
- A transaction the token may read nothing of sends nothing. When nothing was sent for 25 seconds, a `protobase.changes.position` event without data carries the cursor past what was skipped, which keeps the connection alive and the consumer's cursor current.

### Cursors

Every event carries a `cursor`: the transaction's commit position and the database's epoch, its system identifier and timeline, encrypted with AES-256-GCM under a key derived from the app's key. A consumer keeps the cursor of the last event it handled and sends it back on its next connection; nothing is acknowledged. Cursors cannot be read or forged, and every cursor of one position resumes the same way.

The service holds the last `tail_transactions` transactions in memory, up to `tail_bytes`, from where its stream started. A cursor it can no longer resume from gets `410`, and the consumer resyncs from a snapshot; a WebSocket or event stream that falls that far behind is closed, and its reconnect gets the `410`.

- <gap>A cursor older than the in-memory tail cannot resume because replay from the archive is not implemented.</gap>
- <gap>Cursors cannot survive a failover or a restore because a mapping between timelines is not implemented.</gap>

### Revocation

The app revokes a session with a row in `changes.revocations`, in the transaction that ends it, with `exp` the Unix time the session's last token expires:

```sql
DELETE FROM changes.revocations WHERE exp <= extract(epoch FROM now());
INSERT INTO changes.revocations (sid, exp) VALUES ('s9', 1795480000);
```

A stream of that session stops before any change committed after the revocation, and new requests get `401`. A stream also ends when its token expires, and the consumer reconnects with a fresh token and its cursor. The service remembers a revoked session until its `exp`. Only an insert revokes: updating or deleting a row lifts nothing. The app deletes the rows whose `exp` has passed, such as in the same transaction as above, so the table holds only revocations in force. Before a stream serves, it reads every revocation still in force from the table, inside a new slot's exported snapshot or, for a slot it reuses, as the table stands then, and the WAL brings the ones after. So a restart, or a slot that lost its WAL, still knows every revocation, and the slot never keeps WAL for one. An app database without the table answers `503` until `--migrate` has run.

A row whose `sid` is `access:` and an access, such as `access:7f3a`, revokes every live query on [the relay's connection](#the-relays-connection) whose register names that `access`, a visitor's as well as a person's, while their sessions go on. So when the app's access rules change, it revokes the access its earlier live tokens were granted under, with `exp` when the last of them expires, and each page reads again under the new rules. Keep session ids from starting with `access:`.

### Answers

- `400`: an invalid cursor, or invalid subscription conditions.
- `401`: no valid token for the app, an expired one, or a revoked session. Every invalid token gets the same answer.
- `404`: no app of that name.
- `410`: the cursor can no longer resume.
- `429`: the app has as many open connections as its `connections` quota allows.
- `503`: the app's stream has not yet read its revocations and all the WAL there was when it connected, so revocations may still be unknown.

## The relay's connection

The relay carries every page's live queries over one WebSocket per relay instance, for every app it serves, instead of one connection per page:

```http
GET /relay
Authorization: Bearer <relay key, base64url>
Sec-WebSocket-Protocol: protobase-relay.json
```

The key covers each app that lists it in `relay_key_files`. A missing key, or one no app lists, gets `401` before the handshake. The connection counts as one of each covered app's `connections`, and gets `429` when one of them has none left. The relay checked each live token before it registers it, so the service opens no token here. Every message is one JSON text message that names its `app`.

From the relay:

```json
{ "type": "register", "app": "shop", "id": "r1", "sid": "s9",
  "subs": [ { "resource": "messages", "where": { "eq": ["channel_id", "xyz"] } } ],
  "fields": ["body", "edited_at"], "snapshot": "894:896:894" }
{ "type": "unregister", "app": "shop", "id": "r1" }
```

- `id` is the relay's own id of the registration, unique within the app.
- `subs` are the live token's subscriptions, as [Conditions](#conditions) says.
- `sid` is the session that [revokes](#revocation) the registration, or `"anonymous": true` for a visitor's token without one.
- `access`, optional, names what the live token was granted under, such as a version of the app's access rules, as a non-empty string the service does not read. A revocation of `access:` followed by that string ends the registration too, a visitor's included, as [Revocation](#revocation) says.
- `fields` are the columns each change carries in `old` and `new`, besides its `key`; without them a change holds only the key, as a `thin` payload does.
- `snapshot` is the `pg_current_snapshot()` text, `xmin:xmax:xip`, of the transaction the page read in. The registration gets each transaction the snapshot did not see: one whose xid is at or past `xmax`, or in `xip`. Unlike a WAL position read in the same transaction, this is exact: Postgres can make a transaction visible before one that committed earlier in the WAL.
- `cursor` instead resumes after the cursor of an event, as a pull does.
- A sub's `every`, 0 to 60,000 milliseconds, bundles the registration's changes, and its `key` lists its resource's key columns. The first change after a quiet `every` goes at once. What follows goes together at the next tick at least `every` after that send, as one entry: the latest change of each row its `key` columns name, in the order the rows first changed, with the latest transaction's cursor. An update in it keeps a large value an earlier change of the row sent and the update left unchanged. A change that names no one row by its `key` columns, such as a truncate, a row without them or an update that changed them, goes as it came, and no later change of its resource merges into one before it. A row's change that concerns other subscriptions than its held change, such as a move to another channel, goes after it rather than into it. Ticks fall on whole multiples of `every` on the clock, so the bundles of one interval go in one event. A live query that only shows that something changed, such as a sidebar, then hears at most once between two ticks however busy its rows are. With several subs, the longest `every` counts.

From the service:

- An event, one per transaction, in the CloudEvent shape of a pull, with an `app` attribute and an entry for each registration the transaction concerns. An entry holds the registration's `id`, the transaction's `cursor`, and its changes with their `subscriptions`. The relay passes the cursor on to the page unread. Bundles that go at a tick go together in one event of the latest transaction among them. An event is at most 16 MiB, half of what the relay reads of one message: entries that would make it larger go in further events of the same transaction.

  ```json
  { "specversion": "1.0", "id": "kR2vB8...", "source": "https://shop.example",
    "type": "protobase.changes.transaction", "time": "2026-11-24T10:00:00.123456Z",
    "datacontenttype": "application/json", "app": "shop",
    "data": { "registrations": [
      { "id": "r1", "cursor": "Ab3x...", "changes": [
        { "resource": "messages", "operation": "update", "key": { "id": "42" },
          "new": { "body": "hey", "edited_at": null },
          "subscriptions": [ { "id": 0, "effect": "update" } ] } ] } ] } }
  ```

- `{"type": "gap", "app", "id"}`: the service no longer holds every transaction after the registration's start, or it fell that far behind, or a transaction would take more work for it than the app's [`live` bounds](#configuration) or waited longer for it than their `lag_seconds`, or its entry alone would make an event larger than 16 MiB, or the service held only the keys of a change of its tables, as [Size limits](#size-limits) says. The registration ends, and the page reads again.
- `{"type": "revoked", "app", "id"}`: the app revoked the registration's session or its `access`, before any change committed after the revocation. The registration ends.
- `{"type": "refused", "app", "id", "reason"}`: the register is not served, such as for an app the key does not cover, a taken id, invalid conditions, a sub whose `where` has nothing to look it up by, as [Efficient live queries](#efficient-live-queries) says, a live query past the app's [`live` bounds](#configuration), a snapshot or cursor that does not open, or a start that is not exactly one of `snapshot` and `cursor`. A register is also refused at once while earlier registers of its app wait to be applied that the relay sent in 8 MiB, tens of thousands of a page's, such as while the service matches a large transaction of the app, so one app's backlog holds up none of the other apps on the connection; it may register again after a moment. An unregister is never refused: unregisters may wait in 8 MiB more, and one past that closes the connection with `1013`, which ends all its registrations, rather than leave its registration in place.

A message that is not one of the relay's closes the connection with `1008`. Registrations wait while the app's stream has not caught up, as a pull gets `503`. A snapshot is checked against the snapshot the stream took when it started and the transactions the in-memory tail dropped since: it must have seen every one. The service keeps the xids of as many dropped transactions as the tail holds; of older ones it keeps only the newest, so a snapshot that lists a transaction up to that one as in progress gets `gap` too. <gap>A snapshot taken while a transaction runs that began before the dropped transactions whose xids are kept gets gap, because keeping every dropped xid is not implemented.</gap>

The recorded sessions in [`tests/relay-sessions/`](tests/relay-sessions) hold every frame of real sessions in both directions, one JSON file each: a register from a snapshot, a register from a cursor, `gap`, `revoked`, `revoked` by `access`, `refused` and unregister, each with its matched changes. The integration tests write them against real Postgres, so the relay's tests replay them as they are.

### Efficient live queries

Every sub of a register that has a `where` must require a column to equal a value: an `eq` or `in` joined by `and` at its top. The service finds the live queries a changed row concerns by looking up the row's values, so each live query costs a change only when the change has its value. A live query without such a term would be tested against every change of its table, so a register with one is refused, with a reason that names the table:

```json
{ "type": "refused", "app": "shop", "id": "r1",
  "reason": "the live query of messages requires no column to equal a value, so every change of messages would be tested against it: start its where with eq or in, joined by and at the top, such as on the tenant, the person or the record the page shows" }
```

A sub with no `where` follows every row of its table, such as an API key's feed of a whole resource. It has no condition to test a change against, so it is served, and counts against the [`live` bounds](#configuration) as any other.

To make a live query efficient:

- Lead with what the page is about: the tenant, the person or the record it shows. An access rule's `tenant_id` already gives one, so `{"and": [{"eq": ["tenant_id", "t1"]}, {"gt": ["priority", 3]}]}` is looked up by its tenant.
- Write several values of one column as `in`, not as `or`: `{"in": ["channel_id", [1, 2, 3]]}` is looked up by each value, while an `or` of equalities is tested against every change.
- A range, a null test or a `not` alone has nothing to look up: add the equality that scopes it, such as the owner of the rows the page lists.
- A page that lists a whole table with no scope at all, such as an admin list, leaves out `where` and hears of every change of the table. Scope it to its tenant when it shows one tenant's rows, and read a busy table again on a timer instead of live, since a transaction of more of its rows than `transaction_rows` ends the live query with `gap`.

Keep each live query small, and their number low: an app's live queries count against its [`live` bounds](#configuration) until they end. Give a page one live query, with an `in` over the rows it shows, rather than one for each row; subscribe to what many rows share, such as their parent's id, rather than an `in` of every one of them; and read only the fields the page shows.

When a query has several such terms, the service looks it up by the one whose values the fewest of the app's live queries require, such as a page's channel rather than the workspace every page shares, so the most selective term costs least. The [`live` bounds](#configuration) cap what a transaction may cost beyond that.

## Destinations

Webhooks and the app's own functions get changes in signed batches. Each destination reads the same stream from a cursor of its own, so a change is still one write, and a failing receiver holds back only itself and skips nothing.

### Defining them

The app holds its destinations, such as in its config, and puts all of them at once whenever they change, such as at each deploy:

```http
PUT /apps/shop/destinations
Content-Type: application/jose

eyJhbGciOiJkaXIiLCJlbmMiOiJBMjU2R0NNIn0...
```

The body is a token encrypted like a live token, so its secrets stay sealed in transit and in the store, which keeps the token as it came. Decrypted:

```json
{
  "iss": "https://shop.example", "iat": 1795480000,
  "destinations": [
    { "name": "orders-hook", "url": "https://erp.example/hooks/orders",
      "secret": "whsec_...",
      "payload": "raw", "batch_size": 100,
      "subs": [ { "resource": "orders", "where": { "eq": ["tenant_id", "t1"] } } ],
      "retry": { "tries": 10, "at_limit": "pause" } },
    { "name": "paid", "function": "route-paid", "url": "https://mail.example/hooks",
      "secret": "whsec_...", "payload": "thin",
      "events": [ { "type": "orders.paid", "resource": "orders", "operations": ["insert", "update"],
                    "old": { "neq": ["status", "paid"] }, "new": { "eq": ["status", "paid"] } } ],
      "retry": { "at_limit": "dead_letter" } }
  ]
}
```

- `iat` orders the sets: one issued before the kept set is refused with `409`, and putting the kept token again changes nothing. The token has no `exp`, since it stays until a later set replaces it.
- `name`: letters, digits, `_` and `-`, starting with a letter. A destination keeps its cursor while its name stays; one the set leaves out loses it, and a new one starts at the newest change.
- `url` gets each batch, and `function` names an API function that gets it first. A destination has one or both.
- `secret` signs every request, as Standard Webhooks describes: `whsec_` and base64.
- `payload`: `thin` or `raw`, as for a live token.
- `subs`: subscriptions as a live token lists them; each transaction with changes they concern becomes one `protobase.changes.transaction` event.
- `events`: [named events](#named-events).
- `batch_size`: at most this many events per batch, 1 to 500, 100 by default. A batch holds whole transactions, so one large transaction can pass it.
- `retry.tries`: how often a batch is sent before `at_limit` applies, 1 to 10, 10 by default. `retry.at_limit` is `pause` or `dead_letter`.
- `relay`: makes it a [relay destination](#database-broadcasts), which publishes the database's broadcasts instead of sending events.

Unknown fields refuse the set with `400`; a token that does not open, or a live token, gets `401`; an app without a `store` gets `404`.

### Named events

A named event, such as `orders.paid`, is raised by one change of `resource` that is one of `operations` (all of `insert`, `update` and `delete` when left out) and meets two [conditions](#conditions): `old` on the row before the change, where there is one, and `new` on the row after it, where there is one. Each is its own CloudEvent of that type, with the one change as its data. `orders.paid` above is a new order that is paid, or an order whose status turned paid.

Under the default replica identity the WAL states only the key of the old row, so an `old` condition on any other column fails and the event is not raised. Give such a table `REPLICA IDENTITY FULL`. <gap>A named event's old condition cannot read a column outside the key under the default replica identity because looking up the old row is not implemented.</gap>

### What a receiver gets

Each batch is a `POST` of a JSON array of CloudEvents, `Content-Type: application/cloudevents-batch+json`, in commit order, as [Events](#events) shows them. It carries the Standard Webhooks headers:

- `webhook-id`: the batch's id, the same on every try of it, so a receiver can drop a repeat. Each event keeps its own stable `id` too.
- `webhook-timestamp`: the try's time in seconds.
- `webhook-signature`: `v1,` and the base64 HMAC-SHA256 of `id.timestamp.body` under the secret.

Any `2xx` delivers the batch, and the destination's cursor moves past it with one write to the store. A transaction the destination takes nothing from moves its cursor in memory, which is written only once it has passed half of `tail_transactions`, so a quiet destination writes seldom and a restart still finds its cursor among the transactions held.

### Functions

A destination with a `function` posts each batch, signed the same way, to `functions_url` and the function's name, such as `/api/functions/route-paid`. A public function checks the signature with `verifyStandardWebhook`. Its answer decides what happens:

- An empty body, `null` or `[]`: the batch is dropped, and the cursor moves past it.
- A JSON array of events: they go to the destination's `url` as the batch, under the same `webhook-id`. A destination without a `url` counts this as a failed try.

Anything else, and a function that fails, is a failed try, and the next try calls the function again.

### Database broadcasts

A database broadcast is a transactional logical message with the prefix `protobase_broadcast`, sent in the transaction it belongs to, such as by `realtime.send()` or by `realtime.broadcast_changes()` from a trigger:

```sql
CREATE FUNCTION realtime.send(payload jsonb, event text, topic text, private boolean DEFAULT true) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_logical_emit_message(true, 'protobase_broadcast',
    jsonb_build_object('topic', topic, 'event', event, 'payload', payload, 'private', private)::text);
END $$;
```

Its content is a JSON object: `topic` and `event`, non-empty strings, `payload`, any JSON but null, and `private`, a boolean. Only a committed transaction's messages reach the stream, in commit order, and nothing is written to a table, so there is nothing to clean up. A relay destination publishes each one to the [relay](https://github.com/PrototeamHQ/protobase-realtime), which sends it to the sockets joined to its channel, so it reaches pages while the app sleeps:

```json
{ "name": "broadcasts",
  "relay": { "url": "https://relay.internal/apps/shop/publish", "key": "<the app's API key at the relay>",
             "prefixes": { "public": "public:", "private": "private:" } },
  "retry": { "tries": 3, "at_limit": "dead_letter" } }
```

- `url` is the relay's publish command for the app, and `key` the API key it takes.
- `prefixes` start the channel of a message, before its `topic`: `private` when it is private, `public` when it is not. A private message on topic `room:1` goes to `private:room:1`. Only the sockets the app let join that channel get it, so the app decides access once, when it lets a socket join; the service checks nothing per message. Both prefixes are set and neither starts the other, so no public topic's channel is ever a private topic's.
- A relay destination takes no `url`, `function`, `secret`, `payload`, `subs` or `events` of its own. `batch_size` counts messages, and `retry` applies as below.

Each message is one publish, in commit order, as the relay's command takes it: `channel`, `event` and `payload`. Its `id` derives from its transaction's, its place there and its channel, so a retried batch publishes each message under the same `id` again, and the relay sends none twice within its 10-minute window; a retry after that window can send a message again. A message whose content is not such an object is skipped. A message the relay refuses with `400` or `413`, such as one with a reserved event name, a payload that is not an object or one over the relay's `request_bytes`, is skipped too, since no retry could change it. Any other answer outside `2xx` fails the try.

### Retries

A failed try is any answer outside `2xx`, or none within 30 seconds. The same batch is tried again after 5 seconds, 5 minutes, 30 minutes, 2, 5, 10, 14, 20 and 24 hours, or after the receiver's `Retry-After` when that is longer, up to a day. Retries wait in the store, so a restart picks them up with the same batch and id. A failing destination never holds back another.

After its last try, a destination with `at_limit: pause` stops at the batch. One with `dead_letter` keeps the batch in the store's `dead_letters` table and goes on after it. The app resumes a paused destination with a token that names it:

```http
POST /apps/shop/destinations/orders-hook/resume
Authorization: Bearer eyJhbGciOiJkaXIiLCJlbmMiOiJBMjU2R0NNIn0...
```

The token holds `iss`, `exp` and `"resume": "orders-hook"`. The destination tries the same batch again, with every try back. Resuming a destination that is waiting for a retry tries it now.

A destination whose cursor falls behind what the service holds in memory is `gone`: resuming it starts it again at the newest change. <gap>A destination that falls behind the in-memory tail cannot catch up because replay from the archive is not implemented.</gap>

### The store

The store keeps the set token in `definitions`, each destination's cursor, status (`active`, `paused` or `gone`) and failed batch in `states`, and dead letters in `dead_letters`. In the app's own database, the app reads them with SQL. <gap>The app cannot read a destination's status or dead letters through the service because a status endpoint is not implemented.</gap> <gap>Dead letters cannot be sent again because a redrive is not implemented.</gap>

The store's writes are changes like any other, so they reach the stream too; a destination that does not subscribe to them passes each without a write of its own, so they never feed themselves.

## Running without it

A small app that needs no webhooks, replication or history can skip protobase-changes.

- **Offline for a while:** nothing is lost. The slot holds the WAL up to `max_slot_wal_keep_size`. Webhooks, subscriptions and push catch up when the service returns, and live pages poll meanwhile.
- **Not configured:** reads, writes and the API work as normal, and live pages poll. Push still works: the app calls the push sender directly once the notification row commits.
- **Unavailable without it:** webhooks, event subscriptions, replication and history. `protobase doctor` names what to run. An app that declares them gets a startup warning, not a crash.

An outage that outlasts that WAL limit invalidates the slot. The service then drops it and creates it again with a new exported snapshot, while the other apps go on. The changes in the WAL the slot lost are gone, but its revocations are not: the new stream reads them from the [revocations](#revocation) table before it serves.

Once a slot is created again, its stream starts there: every older cursor gets `410` and resyncs, and every destination becomes `gone`. A stream open at the time ends at once, and its reconnect gets the `410`. The new slot starts past every position the old one gave, so its start alone tells old cursors from new ones.

With an archive, the service confirms its place once the archive holds the WAL. Without one, consumers resume only from the in-memory tail and destinations keep their cursors in the store, so the service confirms where the tail starts. Once the stream has passed a step of WAL beyond the last such move, it moves its head there, such as past the WAL other databases on the server write while the app is idle, and confirms it once every destination that delivers has stored it as its cursor. The step is a WAL segment or half of `max_slot_wal_keep_size`, whichever is smaller, read when the service starts following the app, so a slot that keeps up stays valid under a finite limit. A destination that is paused, retrying a batch or behind holds back no confirm; after a restart it is `gone` once the slot passed its stored cursor. <gap>A consumer's cursor from before the head moved cannot resume after a restart because replay from older than the in-memory tail is not implemented.</gap> <gap>A lowered max_slot_wal_keep_size cannot take effect before the service starts again because reading the setting while it runs is not implemented.</gap>

## Releases

Each release `vX.Y.Z` carries `protobase-changes-<GOOS>-<GOARCH>` (`.exe` on Windows) for linux/amd64, linux/arm64, darwin/amd64, darwin/arm64 and windows/amd64, built without CGO, plus `SHA256SUMS` in `sha256sum` format:

```sh
base=https://github.com/PrototeamHQ/protobase-changes/releases/download/v0.1.0
curl -fL -O "$base/protobase-changes-linux-amd64" -O "$base/SHA256SUMS" &&
  sha256sum -c --ignore-missing SHA256SUMS &&
  chmod +x protobase-changes-linux-amd64 && ./protobase-changes-linux-amd64 --version   # 0.1.0
```

Pull request titles follow [Conventional Commits](https://www.conventionalcommits.org), such as `fix: ...`, `feat: ...` or `feat!: ...` for a breaking change, as `.github/workflows/pr-title.yml` checks: a pull request lands squash-merged under its title with each commit's message as a `* ` item of the body, or, with a single commit, under that commit's message, which then follows Conventional Commits too. Every push to `main` that holds a fix, feature or breaking change since the last release is released by `.github/workflows/release.yml`. Once the checks pass, it computes the next version from those commits with `scripts/release/main.mjs` (the first release is `v0.1.0`; below 1.0 a breaking change bumps the minor and anything else the patch), tags the pushed commit and creates the release. Run by hand on `main` without a tag, it releases `main`'s head the same way; with an existing tag, such as `gh workflow run release.yml --ref main -f tag=v0.2.0`, it publishes that tag's release again, refusing one already published. Pushing a tag `vX.Y.Z` from `main` releases it too, and a prerelease part such as `v0.2.0-rc.1` makes a prerelease. Pull requests run the same build and checks with `scripts/build-release.sh`, publishing nothing.

```sh
npm ci --prefix scripts/release
node scripts/release/main.mjs && node --test scripts/release/*.test.mjs   # the next version, and the script's tests
```

## License

Apache-2.0. See [LICENSE](LICENSE).

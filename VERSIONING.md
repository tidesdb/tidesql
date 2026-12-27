# Versioning

TideSQL is the MariaDB storage engine that embeds the TidesDB library. It
follows [SemVer](https://semver.org/) (MAJOR.MINOR.PATCH). Two contracts version
here and they move independently. One is the SQL surface the plugin presents to
MariaDB. The other is the on-disk format, which TideSQL does not define itself
but inherits whole from the TidesDB release it links.

**Public surface** is what a SQL user or an operator can depend on - the
`TIDESDB` engine name, the `CREATE TABLE` options, the system and status
variables, and the observable SQL behavior of the engine. Anything reachable
only by editing plugin source carries no compatibility guarantee.

## TideSQL 5.x pairs with TidesDB v10.x.x

Each TideSQL release links exactly one TidesDB release and stores data in that
library's on-disk format. TideSQL 5.x links TidesDB v10.x.x and writes the v10
format line; 5.3.1 is pinned to TidesDB v10.3.1. The plugin version and the library version keep their own
cadence, so the pairing is recorded here and surfaced at runtime through the
`tidesdb_version` status variable for the plugin and `tidesdb_library_version`
for the linked library.

## Major
- The linked TidesDB major changes, which opens a new on-disk format line.
- A `CREATE TABLE` option, system variable, or status variable is removed or
  changes meaning.
- Observable SQL behavior changes in a way that can affect results or query
  plans.
- A database created by the prior major needs a dump and reload rather than an
  in-place upgrade.

## Minor
- Backward-compatible additions to the SQL surface, such as a new table option,
  a new system or status variable, or a new engine capability.
- Reads every database written by prior minors of the same major.
- Any new on-disk behavior from the linked library is opt-in and default-off, so
  a downgrade stays possible.

## Patch
- Bug and security fixes in the plugin.
- A patch bump of the linked TidesDB library that does not change the on-disk
  format or observable behavior.
- Must not change the SQL surface or the on-disk format, so it is safe to apply
  without reading release notes.

## Compatibility matrix

<!-- Records the durability guarantees operators check before touching production. -->

The on-disk format belongs to the linked TidesDB library. TidesDB stamps one
format number into every file it writes and checks it for **exact equality** on
read, rejecting any other version outright. The rollback boundary for a TideSQL
release is therefore the set of releases that link a library writing the same
format line.

| TideSQL | TidesDB library | On-disk format | Rollback boundary            |
|---------|-----------------|----------------|------------------------------|
| 5.0.0   | 10.x.x          | 10             | any TideSQL linking format 10 |
| 5.1.0   | 10.1.0          | 10             | any TideSQL linking format 10 |
| 5.1.1   | 10.1.1          | 10             | any TideSQL linking format 10 |
| 5.2.0   | 10.2.1          | 10             | any TideSQL linking format 10 |
| 5.2.1   | 10.2.1          | 10             | any TideSQL linking format 10 |
| 5.3.0   | 10.3.0          | 10             | any TideSQL linking format 10 |
| 5.3.1   | 10.3.1          | 10             | any TideSQL linking format 10 |

- **TideSQL 5.0.0 opens the v10 format line** by linking TidesDB v10.x.x. It
  reads only the v10 format, so a database created by an earlier release line
  does not open in place and no in-place migration ships for that step. A
  database from an earlier release moves across by dumping with `mysqldump` and
  reloading through SQL.
- **Rollback across TideSQL 5.x is unrestricted** while every 5.x minor links a
  TidesDB release that writes format 10. A minor that moves to a new format must
  make it opt-in and default-off, which is what keeps that column true, and the
  release that changes it updates this table in the same commit.
- **TideSQL 5.1.0 requires TidesDB v10.1.0.** It keeps format 10, so a
  database moves between 5.0.0 and 5.1.0 in either direction without a dump.
  It needs v10.1.0 at build time, since it relies on 10.1.0's contract that
  resetting or freeing a transaction detaches the iterators still open under
  it.
- **TideSQL 5.1.1 requires TidesDB v10.1.1.** It keeps format 10, so a
  database moves between any 5.x release in either direction without a dump.
  It needs v10.1.1, which serializes concurrent creation of one column family
  so a store whose first table opens raced still reopens, and which lets
  compaction drop a single-delete together with its put.
- **TideSQL 5.2.0 is pinned to TidesDB v10.2.1.** It keeps format 10, so a
  database moves between any 5.x release in either direction without a dump.
  It builds against v10.2.0 or later for the transaction and iterator expiry
  reads, which let a table copy and an inplace index build keep each row's
  expiry, and pins v10.2.1, which keeps the library mapped when a Windows
  server unloads the plugin at shutdown.
- **TideSQL 5.2.1 keeps TidesDB v10.2.1 and format 10.** It fixes Galera
  consistency under concurrent writes and the concurrency of foreign keys and
  auto increment, with no change to the format, the options or the library.
- **TideSQL 5.3.0 is pinned to TidesDB v10.3.0.** It keeps format 10, so a
  database moves between any 5.x release in either direction without a dump.
  It still builds against v10.2.0 or later, and pins v10.3.0 for that
  release's fixes to the manifest, compaction and the value log and for its
  faster scans.
- **TideSQL 5.3.1 is pinned to TidesDB v10.3.1.** It keeps format 10 and
  the options, and pins v10.3.1, which applies each commit into the memtable
  its log record went to so a commit that meets a memtable rotation is
  recovered after a restart.

Add a row per release. A release that moves none of the columns still gets a
row, because "unchanged" is the answer an operator is looking for.

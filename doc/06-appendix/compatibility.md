---
title: MariaDB Compatibility
description: Which MariaDB versions TideSQL is tested against, and the current release.
---

# MariaDB Compatibility

TideSQL is built against a MariaDB server and tracks the server's storage-engine interface, so a
given TideSQL release targets specific MariaDB versions. The table records which have been tested
and confirmed working. Full support means the engine is tested against all known functionality on
that server version.

| MariaDB version | Minimum TideSQL version | Full support |
|-----------------|-------------------------|:------------:|
| 10.x.x  | -        | No  |
| 11.4.10 | 3.4.0    | Yes |
| 11.8.6  | 4.0.0    | Yes |
| 12.2.2  | 1.0.0    | Yes |
| 12.3.1  | 4.2.6    | Yes |
| 13.0.2  | 4.5.4    | Yes |

As versions are tested and confirmed working this table is updated.

TideSQL 5.x targets the MariaDB 13 line. When `install.sh` runs without `--mariadb-version` it
builds the latest MariaDB release, falling back to `mariadb-13.0.1` when it cannot look that up.
Without `--tidesdb-version` it builds the latest TidesDB release, falling back to `v10.3.1`, the
release TideSQL 5.3.1 pins.

## TideSQL and TidesDB versions

A TideSQL major pairs with a single TidesDB library major.

| TideSQL version | TidesDB library | Status |
|-----------------|-----------------|--------|
| 5.x | v10.x | Current |
| Earlier releases | Pre-v10 TidesDB | Archived |

This is the TideSQL 5.x manual and it pairs with TidesDB v10. The current pinned release is 5.3.1
(hex `0x50301`), linking TidesDB v10.3.1. It builds against TidesDB v10.2.0 or later, which added
the transaction and iterator expiry reads it uses. TideSQL 5.3.0 paired with TidesDB v10.3.0, 5.2.x
with v10.2.1, 5.1.1 with v10.1.1, and 5.1.0 with v10.1.0. TideSQL 5.3.1 still writes on-disk format 10, the same as 5.0.0, which opened
the v10 line, so a database moves between any 5.x releases in either direction without a dump. A
5.x minor or patch links a TidesDB v10 release and extends this same manual, so only a new major
opens a new manual. See [Versioning](https://github.com/tidesdb/tidesql/blob/master/VERSIONING.md)
for how the plugin and the library versions relate.

Beyond standalone and replicated servers, TideSQL participates in Galera clustering through the
server's wsrep interface, with engine-level write-set certification and cross-node conflict
resolution. See [Replication and High Availability](/administration/replication-ha) for what the
engine does in a cluster.

# Report quota pools across clusters

## Context

[Managed storage](0026-managed-storage-on-each-cluster.md) can share a quota pool across clusters. Only the default cluster has Storage index scans.

## Decision

Report one quota entry per configured pool and include all its cluster names. Use the Storage index quota history where configured on the default cluster. For other pools, keep one successful placement reading per cluster and pool in the existing local Storage index database. Reuse a recorded reading only for the same quota anchor. This retains a reading across restarts and manual login closures without creating another index.

Refresh an absent or older reading with the same bounded quota probe that admission uses, from a cluster with access to the pool. Skip a manual login when the local control socket is closed. Status never launches a scan. The quota timestamp applies to total and used space and the measured available space. The report subtracts current campaign reservations from that available space.

Run quota refreshes concurrently with one deadline for the report. Reuse in-progress refreshes across requests and pause retries after a failure. Admission skips the cache write if the database is busy.

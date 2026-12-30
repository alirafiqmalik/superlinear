# Check Drive login before reading result files

Amends [ADR 0023](0023-one-lane-for-each-cluster.md).

Drive delivery must confirm a verified Route B receipt through the cluster that sent it. For those records, check access before reading the local files. Check the manual login at most once per host in a pass and check again on the next pass. A command that loses the login during delivery still marks it closed for the rest of the pass. A campaign without a lane needs no SSH check.

The pass still walks the journal in queue order and works on up to 32 records. A login refusal leaves the archive and its retry time intact and consumes no place in that batch. An unverified Route B receipt still allows fallback through the controller. Delivery makes this decision from the current manifest when the record's turn arrives.

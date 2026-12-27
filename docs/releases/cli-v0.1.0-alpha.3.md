# Tetral CLI cli-v0.1.0-alpha.3

The Linux machine client records how it lost a connection to Engine and
how it recovered. When a computer goes offline, start with `connection.lost`
and match its connection ID to `connection.lost_id` on `connection.recovered`.

- `connection.late_answer` records a heartbeat reply received after the loss.
- `connection.reconnect_started` compares scheduled and elapsed waits on
  attempts 1, 2, 4, 8 and subsequent powers of two.
- `connection.recovered` reports the new ready acknowledgment.
  `connection.recovery_renewed` records the first successful renewal.

A missed deadline alone cannot tell you whether the machine was suspended
or Engine received a heartbeat. See the [connection records](../../cli/crates/connection/README.md#the-records-of-a-lost-connection)
for the timing fields. Lease durations, reconnect policy and protocol
versions are unchanged from alpha.2.

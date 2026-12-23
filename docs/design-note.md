# Serving reads under a leader lease

**Problem.** Appending every read to the Raft log is trivially linearizable, but each read then costs a disk flush on a majority and a round trip. Reads change nothing, so that work only establishes one fact: the node answering is still the leader.

**Options.**

| | Cost per read | Depends on clocks |
|---|---|---|
| Through the log | fsync on a majority + round trip | no |
| ReadIndex (confirm leadership with a heartbeat) | round trip, shared by a batch | no |
| Leader lease | local lookup | yes: bounded drift |

**Design.** Each append carries the leader's local send time `s`, and the follower echoes it. The leader takes the majority-th latest echoed `s`, counting itself as "now", and holds a lease until `s + L`. A follower that accepts an append refuses every vote and pre-vote for one election timeout `E` on its own clock. Any new leader needs a majority, which overlaps the majority that answered, so none can be elected while the lease holds.

Measuring from the send time matters: it is never later than the time the follower's `E` starts, so network delay only shortens the lease.

**Clock assumption.** Every clock runs at a rate within `1 ± d` of real time. Offsets are irrelevant, since no timestamp is compared across machines. The lease is safe if `L / (1 - d) < E / (1 + d)`, that is `L < E(1 - d)/(1 + d)`. With `L = 0.8E` this allows `d` up to about 11%; the server assumes 10%.

**Conditions that are easy to miss.**

- A new leader serves no lease read until it has committed an entry of its own term; before that its commit index can be behind.
- A restarted node has forgotten whom it promised, so it refuses votes for `E` after starting.
- The vote refusal must apply even if the voter has already learned a newer term from someone else.
- A paused process must not trust a stale timestamp. The lease is checked against the current monotonic clock when each read is handled.
- A read is answered only after the state machine has applied everything committed when the lease was checked. The read waits for that apply.

**Failure mode.** If drift exceeds the bound, or a machine is suspended in a way its monotonic clock does not count (laptop sleep, some VM migrations), a deposed leader can return stale data. Nothing detects this at run time. For that reason lease reads are off by default.

**Measured.** Three nodes on one laptop, read-only, 16 to 256 clients: 11x to 122x the throughput of log reads with fsync on, and 2.8x to 4.8x with fsync off (full table in the README). The first range mostly measures how slow a durable flush is on this machine; the second is the protocol and network saving alone.

**Testing.** The simulator gives each node a clock with up to 9% drift and random offset, pauses processes while their clocks run, and checks each history for linearizability. It reports stale reads when `L` is set to `2E` or `5E`, but not at `1.05E` or `1.3E`: hitting a narrow window needs a very fast election. So the tests would catch a badly wrong lease, and the bound above rests on the argument, not on them.

**Would I turn it on?** Where reads dominate and the machines have well-behaved clocks, yes. Otherwise ReadIndex, not implemented here, gets most of the saving with no clock assumption and is what I would build next.

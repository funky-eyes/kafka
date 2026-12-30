# Parallel block WAL: experimental status

The optional `shared.storage.wal.engine=parallel-block` uses a recoverable block
ring with concurrent writes and an ordered commit frontier. It is experimental,
and `ring` remains the default. It does not include an online migration or fence
older binaries that ignore the ownership lock. Data and checkpoint persistence
also rely on the underlying storage's force and failure-unit guarantees.

The encoder calculates append locations while constructing each block. Admission
and allocation use encoded lengths without recalculating record CRCs, and the
write path does not decode the freshly encoded block before dispatch. Each
record and block still carries its checksum; reads and recovery validate both.
This removes a pre-write self-check of encoder output. Format and location tests
are regression checks, not a per-write check against memory corruption.

Data write workers queue finished blocks for a shared force. A force covers
a snapshot of the finished queue. Blocks that finish writing after the snapshot
wait for the next force. The checkpoint thread can publish the full contiguous
forced prefix with a single checkpoint transition. Entries
for reservations and reads are looked up by logical position so that preceding
committed blocks do not lengthen those searches.

New files created by the Broker factory use checkpoint version 2. Data and
checkpoint have separate forces. The checkpoint alternates between banks of
three aligned copies, leaving the complete preceding bank untouched. Recovery
checks the newest valid generation against the complete committed window and
repairs only missing copies in that bank before admitting writes. A crash that
tears the entire bank being written leaves the preceding committed bank
available. Once a bank has been forced, any two independent slot losses leave
at least one valid copy of that generation. This fault model assumes failure
unit isolation, effective force, and intact data blocks. Existing version 1
files reopen in place and continue using their original checkpoint protocol.

## Default append and acknowledgement settings

The built-in local and S3 shared storage extensions enable both flags when
`shared.storage.wal.engine=parallel-block`. This changes the failure window
for existing parallel-block deployments that omit the early ACK setting.
To keep waiting for WAL confirmation, explicitly set
`shared.storage.wal.experimental.early.acks.one=false` before upgrading.
The default engine remains `ring`. Neither `ring` nor `rotating-file`
supports the asynchronous partition pipeline.

| Async partition append | Early ACK for acks=1 | Effective behavior under parallel-block |
|---|---|---|
| omitted or true | omitted or true | Eligible client appends can return after admission at any replication factor |
| omitted or true | false | Keep the pipeline available and wait for WAL confirmation |
| false | omitted or false | Disable both flags |
| false | true | Reject the contradictory configuration at startup |

The async switch is `shared.storage.wal.async.partition.append`. The broker
reads both flags from the immutable storage extension startup snapshot.
Custom extensions that reuse the shared log factory must set the two keys
explicitly for the broker hooks.

For eligible client `acks=1` appends the leader validates the records, assigns
offsets, reserves physical WAL space and publishes the admission. Before
responding, it rechecks leadership and the leader epoch. The WAL write can
still be queued in process memory at this point. **A broker process crash
can lose acknowledged records even if the operating system survives.**
Increasing the replica count does not remove this window. Replica reads
remain bounded by the leader's confirmed prefix.

Producer IDs, transactional batches and control batches are ineligible for
early ACK. A request with `acks=all` retains the WAL confirmation and ISR
requirements. Eligible multi-partition requests submit each shared partition
before waiting and send one combined response. Mixed or ineligible requests
can fall back during preflight. If eligibility changes after preflight, the
affected partition takes the synchronous path once. Role changes drain the
admitted prefix before updating partition state.
The implementation caps log-end visibility, fetches, offset snapshots
and high-watermark updates at the confirmed prefix, and drains before truncation,
remote recovery, close and synchronous fallback. Segment rolls wait for prior
writes before taking producer snapshots. An async failure fences the tracked
path; recovery may require restarting the Broker.

`shared.storage.wal.block.linger.ms` controls the maximum assembly wait for
the parallel-block engine (default 1 ms, allowed range 0–1000 ms). A longer
window can increase batching but adds latency; its effect must be measured for
the actual workload. It does not alter the synchronous ring engine.

## Confirmation and verification

The tracker rejects gaps and confirms only a contiguous prefix whose WAL and
Kafka-state signals have both completed. NIO/AIO experiments through the real
Broker factory observed six concurrent requests in four blocks, with controlled
force gates and test-only logging. Selected ACK/visibility, transaction,
idempotent retry, malformed-neighbor, capacity, restart and reassignment cases
passed. The block occupancy gauges report completed blocks and groups separately
from checkpoint cohorts. `WalNonBlockingRequestCount` counts per-partition
submissions using the callback path. `WalEarlyAckAdmissionCount` counts
early admissions per partition. One network request can contribute several
admissions, and a later leadership check can still reject the response.
The earlier experiments used explicit settings. The new defaults still need
multi-host failover, crash recovery and sustained-load verification.

The multi-partition request path has targeted mocked ReplicaManager coverage for independent completion failures, leadership change at completion, single response and preflight fallback. A Kafka request-handler test exercises callback scheduling and post-admission failure reporting. A real SharedUnifiedLog test exercises two partitions sharing one WAL block with NIO and AIO, force held and confirmed visibility fenced.

The local single-Broker test in `tests/wal/multi_partition_broker/run.sh` sends one protocol-level Produce request containing two ready partitions. It verifies NIO and AIO with early acknowledgement both enabled and disabled: the enabled response precedes the held data force, whereas the disabled response waits; both high watermarks remain behind until force is released. The test compiles a temporary instrumented copy of the WAL writer with a force gate and captures artifact hashes; it does not ship that hook. Initial attempts without waiting for both partitions to become ready took the synchronous fallback and timed out at the gate. The preflight now defers unavailable-partition errors to the individual submission pass; the force-gate test waits for both leaders because its purpose is to verify two successful appends. These checks do not establish multi-node failover, power-loss durability, or throughput for this path.

The RF2 counterpart, `tests/wal/multi_partition_broker/run-rf2.sh`, omits
both pipeline flags to exercise the defaults. It runs an isolated controller
and two brokers with independent WAL files on one host. It checks that a
two-partition `acks=1` request completes while the leader data force is held.
In one scenario it releases the force, waits for full ISR and replica catch-up,
then checks the records after leader loss and follower restart. The other
scenario kills the leader and removes its WAL before releasing the force.
The acknowledged records can be lost and their offsets reused. Both cases
cover NIO and AIO. They cannot establish multi-host or power-loss guarantees.

# Raft snapshots that stream from disk

Status: implemented on `fix/snap1` (see `docs/snap1.md` for proofs).
Scope: Raft snapshot transport only (`full_snapshot` / `install_snapshot`).
The manual leader/follower snapshot path in `src/repl/net.rs`
(`MSG_SNAPSHOT_MANIFEST/FILE/DONE`) already sends one frame per file; it
keeps its per-file bound (a single file over `MAX_FRAME` still fails there)
and is unchanged except for the protocol-version bump below.

## Problem (roadmap rows, 2026-12-16)

1. (H) `package_snapshot`/`full_snapshot` packed the whole data directory
   into one frame, capped at 256 MiB (`MAX_FRAME`). Past that, `add-node`
   and follower recovery after WAL purge cannot work at all.
2. (H) `build_snapshot` held the whole package in a `Vec`, cloned it, and
   cached a copy indefinitely: RAM proportional to the data set.
3. (M) `install_snapshot_timeout` was unset (Openraft default 200 ms), so
   any install taking longer than 200 ms looked failed to the leader.

## Design

### Snapshot data is a file, not a `Vec`

Openraft's `SnapshotData` associated type (generic-snapshot-data feature,
already enabled) becomes `FileSnapshotData { path, len }` behind an `Arc`
whose `Drop` unlinks the package file. Cloning a snapshot is an `Arc`
clone. The snapshot cache, `get_current_snapshot`, and the replication
task all share the same on-disk package; nothing copies its bytes.

* Leader: `build_snapshot` runs `create_snapshot` into
  `<root>/.snapshots/raft-<pid>-<nonce>/` as before (the capture/settle
  machinery is untouched: pipeline barrier + repl write lock + snapshot
  gate for phase 1, seal-publish guard + catalog read guard through the
  phase-2 prefix copy), then streams that directory into one package file
  in bounded chunks (`package_snapshot_file`). Phase 2 of
  `create_snapshot` itself now streams capped files to their destination
  instead of buffering each file in RAM.
* Follower: `begin_receiving_snapshot` creates an empty package file
  under `<root>/.snapshots/recv-<nonce>.pkg`; chunks are appended to it;
  `install_snapshot` streams it back out file-by-file into the existing
  `SnapshotReceiver` incoming tree (new streaming
  `receive_file_streaming`), then the unchanged
  `snapshot::install_snapshot` root swap runs.
* Package files are deleted by RAII when the last snapshot handle drops
  (cache replaced, replication task finished, install finished). A crash
  can orphan `<root>/.snapshots/*.pkg`; node startup sweeps that
  directory before Raft starts (single-process ownership of the root is
  already assumed by the `.lock` file discipline).

Memory bound: at most two snapshot chunks in flight per transfer (one
send buffer on the leader, one frame buffer on the follower), each at
most `snapshot_chunk_size` (default 4 MiB, clamped 64 KiB..32 MiB via
`ESUYO_SNAPSHOT_CHUNK_BYTES` / Openraft config), plus 256 KiB streaming
buffers in the copy/package/receive paths and the manifest text (already
capped at 16 MiB). No buffer is proportional to a data file or to the
data set.

### Package format v2 (on disk and on the wire, same bytes)

```
magic "ESYOSNP2" | version u32 = 2 | total_len u64 | manifest_len u32
manifest_crc u32 | manifest text | file_count u32
per file: path_len u32 | path | len u64 | crc u32 | bytes
```

`total_len` is the exact package length; the parser refuses truncation,
trailing bytes, bad magic/version, manifest CRC mismatch, and any
per-file length/CRC mismatch against the manifest. Per-file CRCs are the
manifest's own (computed by `create_snapshot` during the phase-2 copy),
so a byte flipped anywhere in a file body is detected at install, and a
byte flipped in a chunk is detected earlier by the chunk CRC (below).
The manifest text format is unchanged, so `visible`, `open_tx`, `tables`
(including empty tables), `base_crc`, tombstone (`.del-*.bm`) and UPDATE
patch (`.upd-*.bin`) payloads, `.checksums` sidecars, roles/constraints
catalog files, and any future catalog file all travel as ordinary
snapshot files: the walk in `create_snapshot` already includes every
non-skipped file, and only `wal/`, `.repl_state`, `.snapshots/`, `.lock`
and transient staging are excluded. DELETE/UPDATE staging inclusion
rules (referenced-bitmaps/patches only) are phase-1 decisions and are
unaffected by transport chunking.

Consistency: the package is exactly the tree `create_snapshot` staged at
`manifest.seq` (a blocked-durable seq: files still being appended by
concurrent INSERTs are copied capped at their captured visible prefixes;
their post-`seq` records replay from the log after install). Streaming
starts only after that staging completes, so the package never races
live appends, generation flips, or DDL. No new settle machinery is
introduced; the wedge3/compress1 phase-1 changes compose because this
design touches only transport, packaging, and phase-2 buffering.

### Wire protocol: chunked RPCs over the existing secure session

New frame types `MSG_RAFT_SNAPSHOT_CHUNK_REQ` (26) /
`..._RESP` (27) on the same Challenge/Hello/Welcome + per-frame
HMAC/sequence session. Each request is binary (no JSON for bulk data):

```
ver u8=1 | flags u8 (1=first, 2=done) | vote_len u32 | vote JSON
meta_len u32 | meta JSON | tl_len u32 | term_leaders JSON (first chunk only)
offset u64 | total_len u64 | data_len u32 | chunk_crc u32 | data
```

`chunk_crc` is CRC32C over `offset || total_len || flags || data`,
computed by the sender before sending; the existing per-frame HMAC
already covers the bytes on the wire, so the chunk CRC exists to catch
pre-MAC corruption (fault hooks, sender bugs) and to make each chunk
self-verifying. The response is the existing JSON
`Result<SnapshotResponse, Fatal>` form.

Sender (`full_snapshot`): reads the package file sequentially in
`snapshot_chunk_size` pieces, one request/response per chunk, checking
the `cancel` future between chunks. A failed chunk (error reply, CRC
fault hook, dropped session) restarts the whole transfer at offset 0 on
a fresh session, up to 3 attempts inside `full_snapshot`; Openraft's
replication layer additionally retries `full_snapshot` itself. Restart
(white-list) semantics: the receiver accepts offset 0 with the same or a
new `snapshot_id` at any time, truncating its receive file; any other
offset that does not equal the bytes received so far is refused.
Resumability beyond that (resume mid-package after a follower crash) is
deliberately not attempted: the receive file is deleted on restart of
the transfer, and a full re-send is bounded and simple. Correctness
never depends on resume.

Receiver (`raft_rpc` chunk handler): a single `SnapshotRecvState` per
runtime (only one leader transfers at a time; a second `first` chunk
aborts the previous receive file). On the `done` chunk it syncs the
receive file, streams a full package validation (every per-file CRC,
manifest CRC, exact length) *before* calling `install_full_snapshot`:
a corrupt package is refused with a plain error reply (connection
closed, leader retries the transfer) instead of a Fatal storage error
that would stop the follower's Raft core. Only a validated package
reaches the state machine. `term_leaders` is merged before install,
exactly as the single-frame path did.

Leader change mid-transfer: the vote check in `install_full_snapshot`
still governs (a stale leader's finished snapshot is rejected with its
higher vote in the response); intermediate chunks carry the vote for
logging/future checks. Follower death mid-transfer: the receive file
and the `SnapshotReceiver` incoming tree are siblings of the live root,
never the root itself; the root swap only happens inside
`install_snapshot` after full validation. A killed follower therefore
recovers its pre-snapshot tree and log; orphaned receive files are swept
at startup and after aborted receives. No half-installed state is ever
served: the engine keeps serving the old root until the swap, and the
swap itself is the existing crash-tested rename sequence.

### Timeouts

`install_snapshot_timeout` is set explicitly (default 120 s, env
`ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS`, clamped 1 s..600 s). Justification:
the RPC timeout covers one chunk plus, for the `done` chunk, package
validation + follower install (the root swap of a multi-GiB tree on a
slow disk). Intermediates are milliseconds; the done chunk is the long
pole, and 200 ms (the old default) is shorter than the install of even a
small snapshot on a loaded host, which produced drop/resend loops
(measured in `docs/snap1.md`). 120 s is far above a healthy install and
far below any operational timescale on which an operator would rather
the leader give up; Openraft's attempt/retry machinery still bounds the
total. `snapshot_max_chunk_size` is likewise set from
`ESUYO_SNAPSHOT_CHUNK_BYTES` (default 4 MiB).

### Versioning / fail-closed

Three versioned layers, all refusing rather than guessing:

1. Replication `PROTO_VERSION` 5 -> 6: a v5 peer is refused at the
   handshake with the existing clear
   `unsupported replication protocol version` message, in both
   directions, before any frame is trusted. Stop-all upgrade, per
   `docs/UPGRADING.md` (updated).
2. Chunk header version byte (1): a future chunk format is refused by
   the receiver with an explicit version error.
3. Package magic + version (2): `install_snapshot` refuses unknown
   versions; the old single-frame package format is no longer produced
   or accepted (no rolling compatibility, consistent with v1->v5
   history).

### Interactions

* `verify-data` / `.checksums`: sidecars are ordinary snapshot files,
  copied byte-identical; `verify_dir_against_manifest` now CRCs
 streamed instead of reading whole files, same verdicts.
* Power-loss `.healproof` marker (`docs/powerloss3.md`): lives under
  `wal/`, which snapshots exclude by design. Install resets the WAL to
  `manifest.seq` and records the snapshot base
  (`set_snapshot_base`), so a healed leader's marker neither needs to
  travel nor can a stale follower marker survive an install (the whole
  `wal/` tree is replaced). `verify-data` on the installed tree uses
  the travelled sidecars, not the marker.
* Roles/constraints catalogs: any catalog file under the root that
  `create_snapshot` does not skip travels automatically; a catalog file
  the constraints branch adds under a skipped name would need a
  `create_snapshot` change on that branch — noted for the merge.
* INSERT paths: untouched. Phase 1 still stalls writers exactly as
  before (metadata-sized); phase 2/transport stream without holding
  the repl write lock, the pipeline barrier, or the snapshot gate
  beyond the holds `create_snapshot` already takes (`seal_publish`,
  catalog read). Lock order vs `RAFT-COMMIT-GUARDS.md` is unchanged:
  no new lock is taken inside any commit guard.

## Merge expectations (fix/wedge3, fix/compress1)

* `fix/wedge3` rewrites SM `install_snapshot` to run on a blocking
  thread. This branch makes the same spawn_blocking move and changes
  the closure body (stream from file instead of `Vec`): expect a
  conflict in `install_snapshot` (lines ~1715-1782 on main); the merged
  form is wedge3's `spawn_blocking` wrapper around this branch's
  streaming receive. Wedge3's phase-1 settle/watchdog changes in
  `snapshot.rs` are ~25 lines above the phase-2 hunk here and should
  merge cleanly.
* `fix/compress1` touches COMPRESS capture/settle in phase 1; this
  branch touches phase-2 buffering below it: expect clean merge.
* `PROTO_VERSION` 6: if another branch (e.g. constraints, WAL kind 37)
  also bumps it, resolve to the higher single value and keep the
  chunk-format guard.

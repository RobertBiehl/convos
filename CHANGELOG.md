# Changelog

## Unreleased

- `convos search` and `convos query` rank whole session families. A subagent's hit appears under the session that spawned it, with up to three conversations per family, and the parent history that a forked Codex subagent copies no longer competes with the original. The next sync marks the forks already in the archive. `--flat` restores one row per conversation, and `--role system` or `--role developer` finds injected prompts, which default ranking now leaves out.
- Resuming an old Codex session adds only its new messages. Codex renumbers the lines of old transcripts, and convos found messages without a provider id by line number, so it stored some messages twice and gave others the text of a different message. It now recognizes them by role, time, and text.
- `convos sync` reads the Codex transcripts that Codex now compresses to `.jsonl.zst`. Before this it did not see them: a session compressed before its first import was never imported, and every imported one was reported as missing. An imported transcript is not read again once compressed.
- Search stays ranked. Every captured message used to make the BM25 index stale, and only `convos fts` rebuilt it, so `search` and `query` almost always fell back to an unranked literal scan. Hook drains and `convos sync` now add changed messages to the index in short transactions, with exactly the scores a rebuild would give. An index that is already behind catches up in the background; run `convos fts` only if it is missing.
- `convos doctor` and `convos install-hooks --status` say when the capture hook is switched off in Codex. Codex keeps its own switch for each hook, so the hook looked installed while no new session was captured.
- Orchestrate offers the permission modes the installed Claude Code takes, read from its `--help`, so Claude Code sessions can run in `auto` (and `dontAsk`). A new session starts in `auto`, as a terminal session does, when the installed Claude Code offers it; a started one switches into it in place, and a terminal session in auto keeps it when moved into orchestrate, also when auto came from its settings or Shift+Tab. The board shows the mode the agent reports at each turn, so a fallback (auto unavailable for the plan or model) or a refused switch no longer leaves it showing a mode the agent does not run in.
- Orchestrate on your phone: a **Localhost · LAN** switch in the top bar opens the IDE to your home network over HTTPS, with a self-signed certificate whose fingerprint the IDE shows. A QR code pairs a device, and each device gets its own key. The IDE lists connected devices and disconnects one or all at once. Only this computer can change the setting.
- Orchestrate is usable on a phone. A narrow screen shows one pane at a time (sessions, board, then a row or the session chat), and back steps out. It has full-width answer buttons, a send button and full-screen dialogs.

## 0.12.2

- Writing to the archive no longer reads whole tables. Looking up existing rows by id used `IN (SELECT UNNEST(?))`, which DuckDB runs as a scan of every column, including multi-KB tool inputs and outputs. Each hook and sync commit paid for it twice per batch. It now passes an IN list of parameters, which uses the primary-key index. A 200-row `tool_calls` lookup went from 2.4 s and +4.9 GB to 0.12 s and +0.16 GB. On a 16,000-conversation archive, a local sync went from 134 s and 8.1 GB peak to 5.4 s and 2.0 GB, and the test suite runs three times faster. (#196)

## 0.12.1

- `convos sync` no longer re-reads whole Claude Code transcripts. It sends changed transcripts through the capture hook's queue, so it skips what a hook already saved and reads only new lines. A full read happens only after a parser change, a session rebinding, or `sync --full`. On a 16,000-conversation archive, a local sync went from 21 minutes and 8.4 GB peak memory to under 10 seconds and 2 GB. A Claude Code session that is still being written no longer makes sync report "Sync incomplete".

## 0.12.0

The first stable release: no package is a beta anymore, and Orchestrate now comes with Convos.

- Convos now installs Orchestrate: `uv tool install convos` brings `convos orchestrate`, with no `--with` and no `--prerelease allow`. (#194)
- Antigravity: Convos imports and syncs Antigravity CLI (`agy`) conversations, captures its turns with a Stop hook, installs its skills, and checks it in `doctor`. Orchestrate starts, joins and moves Antigravity agents. (#194)
- Orchestrate starts Codex and Muse agents as well as Claude Code ones. Each agent comes with the models it reads from the tool itself, and a long list shows four models and a menu. (#194)
- Orchestrate: change a started session's model, effort and permission, restart it on its conversation, or move a joined terminal session into orchestrate. Children inherit their parent's permission, and switching into `bypassPermissions` asks first. (#194)
- Orchestrate shows usage-limit interruptions and holds your words until the reset. It also uses a Codex reset from the session's limit box, continues the sessions a limit stopped, and lets you say a Claude limit is lifted. (#194)
- Orchestrate: you see when an agent has taken your words, and comments to a Codex thread show as queued until the thread takes them. Deliveries keep flowing when one agent or the archive stalls, and a restart no longer rescans gigabytes of transcripts. (#194)
- Orchestrate boards (#194):
  - blocked rows say why;
  - `need` asks the user to do something;
  - results sit on one line, newest first, and `attach --replaces` puts a newer version in place;
  - `attach --open` and `--run` start an app or command with one click;
  - JSON, patches and scripts show as text with Copy;
  - an agent hears once when its ETA lapses.
- Orchestrate permissions: a `bypassPermissions` session's calls that stay inside a worktree of its repo, including where its shell already is, no longer ask you. Worktrees live in `.claude/worktrees`. (#194)
- Claude Code: the subagent transcript is captured on SubagentStop. (#194)

## 0.11.6b38

- Orchestrate: headless agents survive a server restart, and a session never runs two agents: an agent's stdin is a named pipe it also holds open and its output goes to a file, so a restarted server picks it up again, even mid-turn. The IDE keeps serving while another process holds the archive; a refused write says which process holds it. (#191)
- Orchestrate: HTML results render in Quick Look with their scripts, in a sandbox without access to the IDE. Questions stack with the results they rest on, can be dismissed, and agents `withdraw` the ones a comment settled. Rows take ETAs (`--eta 45m`), and every agent command ends with a Board check of what to tidy. (#191)
- Orchestrate: a Convos chip next to *live* (`i` for details) shows whether the archive holds every local session file, the last sync and hook batch, the relay, and the disk, and starts `convos sync`. (#191)
- Orchestrate skill: the board is the report (no status recaps in chat), replies stay short, HTML pages are attached as pages, and subagents running as their own agent join as child sessions. Reinstall with `convos orchestrate install`. (#191)

## 0.11.6b37

- New product, in beta: **Orchestrate** (`convos-orchestrate`, on PyPI). It is a local, keyboard-first IDE in your browser for your Claude Code and Codex sessions, installed with `uv tool install convos --with convos-orchestrate --prerelease allow` (only pre-releases exist yet). Each session publishes a board of items with statuses, a live activity line, results (images, videos, PDFs, markdown, files, links), threads and questions. You comment on any row, with images; your comments reach the running session. You also answer questions, archive finished work, and start, stop or resume headless sessions. Every board change is a versioned event written through the core writer, so boards are searchable and survive restarts. `convos orchestrate install` adds the `/orchestrate` and `$orchestrate` skills. See `docs/orchestrate.md` (#187).

## 0.11.6b36

- Two devices of one account no longer re-sign each other's `file.version` and `git.checkpoint` facts on every pass when each recorded a different `observed_at`: within one account the earliest observation wins, so both devices settle after one exchange (on a real archive 56 facts per pass, ~9 s of each pass's relay pull) (#184).
- A settled `convos remote sync` skips the retained-row retry query until one of its inputs changes (0.54 → 0.11 s per pass on a real archive) (#182).
- `convos remote sync --background` runs one scheduled pass like `remote watch`: no `state.db` integrity check (3.7 s on a 2 M-receipt state) and it steps aside when another sync runs; plain `remote sync`, `--repair` and `remote doctor` still check (#183).

## 0.11.6b35

- `convos remote sync` no longer re-applies the same ~1,000 retained rows of this account on every pass (~17 s per pass on a real archive): a retried row waits until its local base, its proofs or the row itself change (#178).
- An idle sync pass skips Git (repository lookups cached in `state.db`, keyed on the files Git reads), skips relay streams already at their tail (30 calls → 2–5) and opens fewer archive connections; `sync.lock` names each step while it runs (#179).
- A process waiting for the archive no longer crashes with `FileNotFoundError` (or waits unseen) when another process checks for waiters while its waiter notice is being created: the notice becomes visible only once its owner holds the lock (#181).

## 0.11.6b34

- Claude Code hook drains read only the bytes appended since the last drain (byte offset kept in the tail record; any doubt about the skipped part means a full parse) and look up session bindings for the session's own conversation only: a normal turn's drain went from 25.6 s on b33 to 0.97 s at load ~90 on 10 cores, parsing 0.02 MB instead of 42.8 MB per turn.
- Hook drains no longer rewrite hundreds of MB at every checkpoint: archive connections use DuckDB row groups of 4,096 rows, and schema 20 copies the archive once into a new compact file, swaps it in and keeps the old file as the backup (needs ~1x the archive in free disk, checked up front). Builds before schema 20 refuse to write a migrated archive.
- Hook drains that stop at their 10 s time budget put unprocessed events back in the queue instead of treating them as a crashed drain's work, which dropped their tail records and re-ingested whole transcripts.
- Claude Code sessions continued in Claude Desktop (repeated message `uuid`s, a second file copying the first) import as one conversation; schema 17 merges the per-line rows older parsers stored for them, and schema 18 imports turns a partially imported session lacks (#173, reported by Johannes Martini).
- Schema 19 drops each index before rebuilding its table, so Python 3.15 with a source-built DuckDB 1.5.6 no longer stops at schema 18 (found by Michael Leigsnering).
- `bench/hooks.py` measures hook ingest on an APFS clone of the local archive; `tests/test_hook_throughput.py` checks the drain's structural costs.

## 0.11.6b33

- Let sync settle: the own-row retry reports an archive change only for rows whose stored content changed, so retained fork bodies no longer keep `remote watch` running full passes (archive generation +0 per pass on a copy of a real archive, was +6).
- Claude Code hooks commit only the transcript rows after the last point whose parsed rows are unchanged (digest of the skipped rows; any difference means a full ingest), instead of re-committing a whole 900 MB session on every Stop hook.
- Sync Perplexity threads, read Firefox cookies and Linux Chrome/Chromium cookies (XDG, snap, Flatpak) with verified decryption, and send web requests through `curl-cffi` impersonating the source browser (new dependency). Contributed by Johannes Martini; see `docs/perplexity-integration.md`.

## 0.11.6b32

- Handle the relay's HTTP 400 missing-event response during guarded recovery while preserving other errors.

## 0.11.6b31

- Repair the local sequence left by a parked abandoned membership event while retaining its signed envelope and verified relay history.

## 0.11.6b30

- Sync goes as far as it can: an outbox event authored by another identity of this device (e.g. an abandoned enrollment) is parked instead of failing every sync with `event author rejected` before the pull, and a batch the relay rejects is retried event by event, holding only the rejected event's workspace; the sync exits non-zero naming them at the end.

## 0.11.6b29

- Pin DuckDB 1.5.6 (the version the devices ran; installs had picked up 2.0.0) and rebuild every indexed table once (schema 19): a stored DuckDB index that missed rows of `remote.edit_dependencies` made every sync touching them fail at COMMIT.

## 0.11.6b28

- Scan the archive on one read connection with fixed 1,000-row pages. `scan_archive` reopened the archive for every page and shrank the next page from the last page's time, so the agent's full scan ran at 100-row pages, 11 to 14 rows/s, 14.6 h; it now reopens only when a writer is waiting (`archive_waiting`), runs at about 1,500 rows/s on a copy of that archive with the same writer wait, and holds its read connection to the migration memory limit

## 0.11.6b27

- Commit ingest parts turn by turn, so the signer never sees a message without the edits and evidence of its turn. A part holds whole turns (a message with its tool calls, attachments, edits and their evidence), stored evidence is no longer overwritten with the `unclassified_input` default, a changed edit link re-signs both the old and the new parent, and the signer reads only up to the generation where no multi-part ingest is open (`open_ingests`). Each device re-signs its own rows whose content differs from their latest proof, so torn A, B, A heads converge

## 0.11.6b26

- Stop blocking a whole relay batch on a same-author inconsistency. A received `unclassified_input` claim no longer displaces the same author's classified edit, an edit moving between that author's parents updates its binding instead of failing with `Derived edit ownership conflict`, and a row that still cannot be projected is parked in `remote.parked_rows` while the rest of the batch applies; `remote sync` exits non-zero only for cross-author parks
- `remote audit` and `repull` count a proof head per workspace, as b25 does elsewhere: a successor in another workspace no longer hides a missing body, so a repull no longer reports complete while one is missing

## 0.11.6b25

- Decide a row's current proof within one workspace. A revision id does not include its workspace, so a root revision held by both Personal and a team workspace counted as superseded in the team as soon as Personal moved past it. A row whose content returned to that root (A, B, A) then had no team proof, and every team sync failed with `current row proof unavailable`; `attest_rows`, `row_replicas`, `blob_replicas` and the retained-proof pages now only count a newer proof from the same workspace. No data repair: the existing team proof becomes current again.

## 0.11.6b24

- `convos remote setup` on an archive synchronized under an earlier identity now retires that identity's local sync metadata. It backs up the archive, deletes the old signatures, ownership claims and retained variants, and pins the archive to the new identity. Before this, the stale signatures made `convos remote audit` report hundreds of thousands of unavailable rows and `convos remote repull` fail. It refuses when the archive holds rows received from the old identity's other devices. `docs/remote.md` describes rotating a leaked identity.
- CLI tracebacks no longer print local variables. A crashing `convos remote` command printed the loaded config, including private keys and the relay token.
- Core line budget 1735 -> 1745 for the identity retirement.

## 0.11.6b23

- Upload an attachment's file before the row that references it, and commit the upload queue before rows go out. A sync interrupted in between (e.g. right after its first row upload) left other devices with attachment rows whose file never arrived, and b22's schema 18 backup then refused to migrate them.
- Migration and `convos backup` list bodies this device does not hold (never arrived, wrong size or hash) under the manifest's new `absent` map instead of refusing; symlinked bodies still refuse. `remote doctor` reports them as `missing_files`, repaired by `convos remote sync --repair` on the capturing device.

## 0.11.6b22

- Stop parsing Claude Code `api-request-blob` transcript events as conversation turns. These request-history copies carry the same tool-use and edit ids as the real assistant turn, so each ingest moved those rows between the two messages and signed a new revision every time. On the relay this churn was about two thirds of all stored replicas.
- Schema 18 backs up the archive, re-points the affected tool calls and edits to their real turns, deletes the blob messages and the history copies the switching left behind, and signs deletions so receivers drop them too.
- Core line budget 1725 -> 1735 for the one-time cleanup migration.

## 0.11.6b21

- Take a repository-relative edit path from git's spelling. On a case-insensitive filesystem, one edit written as `.../Zim/...` inside the checkout `.../zim` made `relative_to` raise `ValueError` and aborted `convos sync`. Directory names now take the on-disk spelling; the file name keeps the case it was written with.

## 0.11.6b20

- Count a recorded checkout in the v3 migration only while it is still a checkout. A deleted worktree under a traverse-only directory made git exit 128 and `init_schema` abort on every run; a deleted or emptied worktree inside another checkout counted that checkout's repository as evidence; on Python 3.12/3.13 an unsearchable parent raised `PermissionError`.
- Reuse a verified content-addressed migration backup on retry, including the `.<sha12>.<ns>` copies earlier retries left, instead of writing another archive-sized copy each time.

## 0.11.6b19

- Keep the archive locked while a migration or `convos backup` copies it: hashing the live file in-process released DuckDB's lock, and a concurrent hook could write beside the migration and corrupt the archive (`field id mismatch`).
- Stop the git identity migration from writing an archive backup on every hook when a proxy remote stays unresolved: plan a rekey only when a repository's remotes change, as the rekey itself does.

## 0.11.6b18

- Keep proxy credentials out of repository identity; canonical remotes win over stale bindings, with explicit host/port/path mappings.
- Back up and canonicalize this device's observations when rules change; signed deletes retire obsolete facts without receiver-side migration.
- Correct the pinned EmbeddingGemma GGUF filename for first-time semantic downloads.

## 0.11.6b17

- Muse harness support: parse local Muse session transcripts, sync them
  alongside Claude Code and Codex, capture Stop/SubagentStop hooks by
  session ID, and extract confirmed write_file/edit_file evidence.
- Core line budget 1650 -> 1665 for the new local-session integration.

## 0.11.6b16

- Verify every single-column primary-key index and read every VARCHAR/JSON column
  in an isolated process before the one-time sync reset. A damaged index or storage
  segment now stops before backup or mutation and names the active table/column;
  SIGBUS cannot take down the migration process.
- Summarize deferred provenance facts once per received batch instead of printing
  one expected dependency message per fact.

## 0.11.6b15

- Retain locally captured attachments, attachment bodies, and artifacts when old
  relay markers overlap a provider-bound conversation during the b11/b12 cutover.
  This completes the source-device ownership rule for every conversation child.

## 0.11.6b14

- Complete the b11/b12 source-device cutover for archives where a locally captured
  provider session also carries an old received-row marker. Keep the locally bound
  conversation and its children, and report exact counts for unresolved legacy
  parent ownership without deleting either side.
- Converge identical provider rows imported on two devices onto one deterministic
  source device, including simultaneous first publication. Preserve divergent local
  rows and reject revisions or new children from a device that does not own them.

## 0.11.6b13

- Make the source device the sole writer of a conversation and its children.
  Use provider IDs when available, and retain assigned IDs for legacy rows.
- Back up owned local archives and attachment bytes before the identity migration.
  Remove received copies, reset the previous relay format once, and automatically
  reenroll existing users and devices with their current keys. Old clients must
  upgrade; unknown future storage versions are rejected without resetting them.
- Carry edits as tool or message metadata, preserving their original turn and
  signed history. Remove ongoing parser-alias reconciliation. Existing unresolved
  archive references are preserved and reported; upgrades reject newly broken links.
- Buffer hooks durably, import in bounded transactions, and retry Git provenance
  independently. Preserve completed tool output when an incomplete snapshot arrives.
- Keep unchanged peer imports cheap, and avoid attachment history duplicates when
  cached bytes move. Validate complete archive equality and account isolation using
  real transcript copies, interrupted imports, concurrent hooks, and large appends.

All eight products are aligned to b13. Core schema 17 and parser epoch 12 apply
the one-time source-device boundary. The existing release gate tests installed
packages on Linux and macOS, including upgrades from b12.

## 0.11.6b12

- Require DuckDB 1.4.5 or newer to avoid a known column-update assertion in
  earlier 1.4 releases; validate the locked minimum in CI.
- Reconcile exact provider identities and signed parser history across devices,
  including source-backed repair of older timestamps. Store provider timestamps
  in UTC so machines in different timezones converge on the same rows.
- Preserve signed bodies, native edits, tool evidence, and parent relationships
  during replay. Publish retained signed corrections when parser rows retire.
  Reject ambiguous replacement chains and retain unresolved
  history. Avoid creating edit history when only a portable file path changes.
- Keep conversation capture working after worktree deletion or Git ownership
  failures; retry provenance separately without starving other repositories.
- Reuse alias dependency inventories and skip settled groups. Avoid blocking
  relay startup on reverse DNS and return a failing exit status for SQL errors.
- Gate publication on installed-package lifecycle tests on Linux and macOS:
  same-account sync across timezones, account isolation, deleted worktrees,
  offline recovery, repeated imports, and retained-archive upgrades from b11.
  Extend the existing testbed with private, local-only transcript snapshots.

All eight products are aligned to b12. Core schema 15 uses a validated backup
before migration; parser epoch 8 reprocesses local sources. Released signed
encodings remain readable. Historical gaps still require original source or
signed evidence, and large archive replay can take time.

## 0.11.6b11

- Preserve author-scoped native parent bindings during signed replay, and repair
  proven mixed-archive parent gaps through a backed-up core migration.
- Retain thinking-only Claude Code parent turns. Reconstruct supported historical
  Claude Code/Codex message and tool identities from source events, including
  changed session bindings, and replicate exact replacement evidence in signed
  metadata.
- Delete verified obsolete active copies when their complete replacements exist
  and no unique dependent needs them. Retain required historical bodies
  separately, prevent resurrection through replay or backup merge, and restore
  exact parents for late unique children. Physical retirement does not publish
  a permanent logical deletion.
- Make parser evolution and archive cleanliness explicit product invariants.
  Unknown historical gaps remain visible; a missing parent alone never justifies
  deletion.

All eight products are aligned to b11. Core schema 14 and parser epoch 6 use the
existing validated migration backup process; released signed encodings and the
relay protocol stay unchanged. See [parser evolution](docs/parser-evolution.md).

## 0.11.6b10

- Preserve metadata-only signed attachment history without requiring nonexistent
  files during backup or recovery. Resolve claimed attachment bytes through all
  indexed paths for the same hash; keep missing/corrupt blobs fatal and identify
  the blocked reference, expected hash/size, and candidate paths in the error.

## 0.11.6b9

- Repair proven legacy edit-scope placeholders without changing signed history or evidence status; provide backup-first simulation and targeted recovery tools.
- Preserve origin-referenced historical bodies when signing successors, and reconstruct exact failed-edit bodies from backup without treating failed edits as successful.
- Coordinate capture with full import, audit, and alias reconciliation; preserve queued input on interruption. Continue only verified recorded edit branches.
- Report missing physical parent references separately from signed-body availability, including unsigned messages and explicitly marked history.
- Include exact orphan-reference counts and distinct missing-parent IDs in `convos doctor`, even without Remote installed.
- Keep offline diagnosis and explicit repair in `scripts/archive_recovery`; use canonical audit results, exact protected-row comparison, and archive-bound donor proofs. Remove the obsolete direct-write orphan-stub script.

- Publish restored history with its original proof and author on the next ordinary sync, without generating native deletion records.
- Flush verified repair snapshots durably before mutation; stage exact attachment bytes before restoring references, including isolated simulations.

Core stays at schema 12; no new signed encoding, identity recipe, or relay migration.
Already-migrated archives need explicit evidence-backed repair. See the
[recovery procedure](docs/archive-recovery.md) and [release report](docs/archive-release-readiness.md).

## 0.11.6b8

- Store bulk relay ciphertext as binary with accurate storage quotas. Add a
  verified, copy-only migration that preserves the source database and checks
  exact wire reconstruction before publishing the converted copy.
- Compress retained replicas before encryption with Zstd level 1 by default
  on supporting relays; keep incompressible payloads in the legacy envelope.
  Authenticate codec metadata and bound decompression size and framing.
- Compact owned retained replicas across authorized workspaces by default.
  Skip compressed bodies at the relay, reuse byte-verified local payloads, and
  download only missing historical payloads. Preserve signed logical rows,
  cursors, and concurrent replacements through conditional updates.

Upgrade all receiving clients before enabling compression on the relay. Stop
the relay before taking the final migration snapshot and switching databases.
See [compression and measurements](docs/remote-compression.md) and
[verified storage migration](docs/relay-storage-validation.md).

## 0.11.6b7

- Preserve exact signed archive rows, repository variants, and joined edit facts
  across native capture, attachment indexing, foreign projection, reparenting,
  deletion, timestamp repair, and backup recovery.
  Receiving a replica no longer establishes independent local provenance.
  Attestation retains a scanned snapshot atomically if source capture changes
  its typed row before the signature is stored, and retires the direct
  predecessor body only after its replacement is durable.
- Keep durable reverse references when a child arrives before its parent; audit
  and retained publication share core's released logical-row encoders.
- Resume missing edit dependencies in bounded, durable pages after restart,
  including shared files observed by another author. Preserve unresolved forks.
- Keep failed provenance enrichment queued separately from committed ingestion;
  fix hook handoff races and checkpoint only successfully parsed source files.
- Keep relay authorization and writes in the same transaction; avoid schema
  initialization in requests, bound HTTP framing and reads, and refuse redirects
  that could forward client credentials. Backups require an existing read-only
  source and publish a verified snapshot atomically.
- Reject device approvals that alter existing devices and removals that add
  unapproved replacements, in both the relay and client validators.
- Remove quadratic ingestion validation and archive-sized team scope/receipt
  inventories. Bound proof preservation through an indexed source-history lookup.
- Align all products and dependency minimums so the Remote client receives the
  core API it requires. Require DuckDB 1.4.3 because the former 1.2 minimum cannot
  initialize the existing schema. Schema v12 adds recovery metadata after a verified backup;
  released signed v1 encodings and physical identity recipes stay unchanged.

Existing ambiguous native markers and historical bodies already absent from
both the archive and relay still require evidence-based reconciliation.
Automatic live database compaction is deferred until concurrent replacement is
safe. See [b7 validation](docs/b7-validation.md) for measured scope and limits.

## 0.11.6b6

- Throttle intermediate hook capture to at most once per minute per transcript;
  turn/session completion bypasses that throttle. Unchanged captures skip workers.
- Fix batch-dependent edit paths and reconstruct historical timestamp/path
  encodings only when they exactly match the existing signed proof.
- Keep same-user replay identity stable, preserve native differences without
  duplicate conversations, and distinguish local publication from remote variants.
- Retain verified provenance when dependencies are missing or facts conflict;
  retry affected dependencies without blocking healthy rows.
- Replace destructive repull with resumable reconciliation and optional additive
  recovery from a same-archive backup. Preserve existing rows, legacy body donors,
  and concurrent local captures; report unavailable bodies and retained variants.
- Do not treat stored proof headers as proof that repair bodies are present;
  audit current proof heads independently of surviving origin mappings.
- Stop unchanged blocked aliases from forcing repeated full syncs.

This beta does not automatically resolve ambiguous existing duplicates or
conflicting native/remote versions. Keep recovery donors until those differences
have been accounted for. Production repair counts remain unverified.

## 0.8.1

- Publish Convos, Redact, Remote, and Remote Server through isolated trusted
  publisher environments with independently staged wheel and source artifacts.
- Make partial PyPI release retries safe and keep unreleased workspace products
  out of the public upload set and core package extras.
- Remove Remote's incidental Changegraph dependency and diagnostic command;
  encrypted synchronization and local recall remain independent product pillars.

## 0.8.0

- Rename the public product, repository, primary distribution, companion
  distributions, and bundled skill to the `Convos` / `convos` family while
  retaining stable internal Python import namespaces.
- Make PyPI the primary installation path, include semantic retrieval in the
  default distribution, and verify a clean wheel through an installed hybrid
  query smoke test.
- Lead the README with an agent-copyable setup prompt and the daily
  Capture -> Recall -> Continue workflow.

- Add explicit fresh-relay rehoming and team re-founding with retained signing
  identities, one shared encrypted origin-control bundle, portable row proofs,
  fresh membership and keys, and excluded-member denial.
- Add flat opaque row-replica reconciliation so state loss uploads only missing
  proofs and any authorized holder can repair an imported row without the
  original author's private key.
- Keep repair replicas at their original delivery epoch so rotations preserve
  future-only history boundaries.
- Make retained personal attachment bodies bounded, signed-hash-associated blob
  replicas that any authorized holder can repair without duplicating bytes in
  DuckDB or settled `state.db`.
- Checkpoint and validate a private one-time backup before automatically
  migrating an existing core DuckDB.
- Make provenance canonical core facts with logical-row proofs, so Remote is a
  read-only consumer and another authorized holder can repair the facts with
  their original authorship after relay loss.
- Add a content-free core change-generation index and per-workspace cursor so
  normal personal and team replication reads only changed rows, including
  signed tombstones and complete expansion when a conversation enters scope.
- Bound proof transactions, replica sealing, reconciliation, verification, and
  projection; retries inventory deterministic replica IDs before encryption,
  acknowledged local copies are not reprocessed, and relay quota accounting is
  constant-time.
- Simplify team history to future-only or complete-history access, remove
  per-row grants and carrier events, and define the first client/server
  protocol, signed workspace state, rebuildable state schema, optional-app
  bridge, and fresh relay schema as v1.

## 0.7.0

- Replace relay-authored memory purge markers with deterministic author-signed
  per-event certificates that bind exact envelope history to a retained signed
  deletion event; clients verify proofs before sequence or receipt mutation,
  selected history remains permanently protected, fresh state recovery closes
  purged sequence slots without ciphertext, and normal forget/sync usage is
  unchanged.
- Avoid downloading legacy ChatGPT conversations already covered by a completed
  account-scoped sync frontier; normal sync now fetches their details only after
  new activity moves them above that frontier.
- Capture direct Codex `apply_patch` custom-tool events as raw patches instead
  of scanning their diff text as JavaScript. Custom edits are recorded only
  after definite tool success; failed attempts remain auditable tool calls with
  failed status, without fabricated file edits or repeated parse noise.
- Stop treating dead lifecycle commands as healthy hooks: capture installation
  now pins the `convos` executable beside the running interpreter and the
  resolved custom archive root, while status requires that exact command once
  in every required event. Old executable paths, duplicates, and misplaced
  Claude `Stop`/`SessionEnd` handlers report `convos install-hooks` and are
  repaired idempotently.
- Detect agent-policy drift directly in `convos doctor`: Codex and Claude skill
  copies are compared byte-for-byte with the bundled distribution, unsafe file
  symlinks remain unhealthy, shared declared parent destinations still work,
  and missing or stale copies report `convos install-skills` as the exact
  repair without modifying user state.
- Make first-run setup actually complete: `convos init` now installs core
  capture hooks, imports existing local Codex and Claude Code sessions, and
  invokes strictly local, idempotent initializers from installed products; the
  Memory extra becomes ready in the same command without repeating skill
  installation. The reusable `sync --local-only` path honors configured agent
  roots and configured exports while skipping every web probe; downloads,
  remotes, credentials, network enrollment, and destructive actions remain
  explicit.
- Make conflict review readable without exposing the resolution engine: `memory review` now shows friendly providers and before/new/current text, labels unavailable origins explicitly, gives the conversational next step, and omits source IDs, locators, canonical IDs, hashes, and protocol action names while the JSON plan remains unchanged.
- Make the normal Memory surface speak in memories, projects, delivery, changes, decisions, and backups: bare health now gives plain readiness and exact next actions, human status omits engine counts, current hides source IDs and locators behind JSON, public commands use `--project` while hidden protocol keeps `--scope`, routine help drops ledger and canonical language, and doctor retains complete forensic diagnostics.
- Let people address memories by displayed first-line title or unique literal text for revision, history, and preview-first deletion, with deterministic ID precedence, project scoping, fail-closed ambiguity, readable `current` headings, and stable IDs retained for automation.
- Add content-free `convos memory audit` for current or all scopes, covering current and historical revision evidence with verified/changed/missing/unavailable counts, exact read pivots, unique-prefix reverse lookup from an archive message to its supported memories, and corrected archive-level unavailability semantics.
- Add revision-scoped memory evidence with repeatable `remember --from MESSAGE_ID`, exact local archive pivots, live verified/changed/missing status, scope checks, content-free ledger records, backup and deletion coverage, schema-v5 migration, and a hard boundary that excludes conversation provenance from remote sync.
- Add direct `--cwd` and `--conversation` filters to literal and hybrid retrieval, replacing the deferred custom query language, plus a development-only offline JSONL exact-ID evaluation harness for literal/hybrid comparison, hit@k, MRR, content-free exact read pivots, and threshold-based CI failure.
- Add the optional `ai-convos-resume` product: deterministic project handoff combines live Git branch, HEAD, and bounded status with path-isolated recent sessions, exact last-turn IDs, touched files, tool statuses, secret-scrubbed bounded excerpts, explicit untrusted-evidence labeling, JSON output, and exact `read --around` pivots; `convos replay` exposes bounded exact messages, tool inputs/outputs, statuses, durations, and before/after file edits without generation, network access, or inferred completion claims.
- Add the standalone `ai-convos-redact` product and make it a mandatory remote-client dependency: local scans report only secret type and exact record location, every team event is scrubbed inside the pre-encryption publish boundary, personal sync stays lossless, redaction markers contain no secret-derived fingerprint, binary attachments are omitted without being read, and a private value-free audit ledger records automatic removals.
- Add the optional read-only `ai-convos-explore` product with local semantic `convos related` pivots and bounded cycle-free multi-hop `convos trail` graphs from exact conversation or message IDs, with conversation fingerprints, strongest-turn evidence, text/JSON/JSONL/DOT output, injected-scaffolding exclusion, and exact-duplicate collapse; hybrid indexing and health counts now skip that scaffolding too.
- Synchronize canonical memory automatically across configured personal devices through the existing signed end-to-end encrypted remote, with versioned optional package discovery, watcher-safe root resolution, path-free repository scope, bounded non-lazy encrypted parts for large records, out-of-order and replay convergence, tombstones, and conflict-preserving three-way resolution instead of last-write-wins.
- Propagate user-owned memory deletion through personal sync with safe remote-only canonical and decrypted-event purging, author-bound relay ciphertext removal, permanent signed replay-denial proofs, conflict preservation for local/provider/projected state, recreation support, and explicit historical-backup retention boundaries.
- Restore supported older private memory snapshots through a validated in-memory migration without modifying the source snapshot, while continuing to reject malformed tables, triggers, cross-scope links, failed integrity checks, and unknown newer schemas.
- Deliver synchronized memory automatically through Claude Code and Codex `SessionStart` hooks, with nullable Codex transcript handling, bounded live Codex trust diagnostics, one-time trust guidance, dual health reporting, and preflighted atomic-per-file configuration that prevents partial installs or removals.
- Make bare `convos memory` a delivery-aware project health surface, keep the default command list human-sized while retaining callable agent protocol commands, and render irregular memory plurals correctly.
- Render `memory current` as readable canonical content and exact provenance by default, including missing and pending source state, with explicit `--json` for agents and automation.
- Give `remember`, `forget`, and `history` readable defaults with exact IDs, scope, source, revision counts, confirmation guidance, and chronological content while preserving structured `--json` modes.
- Add atomic private full-ledger snapshots plus preview-first, schema-validated restore with an automatic pre-restore rescue snapshot.
- Carry memory scopes across clones, worktrees, restored machines, and SSH/HTTPS origin forms through private Git evidence while preserving fork isolation, migrating v1 ledgers without rewriting identities, and failing closed with preview-first explicit adoption for ambiguous legacy splits.
- Preflight both agent hook configurations before `disable --remove-projection` can delete its owned Claude artifact, preventing partial destructive failure on malformed settings.
- Add the independently versioned, one-spec-installable `ai-convos-memory` product with a bounded core `memory` extra, complete wheel metadata and public command help, fail-closed one-time global enable with optional counts-only all-project warm-up, idempotent disable with preflighted alias-aware atomic skill delivery, live provider-aware doctor diagnostics, private symlink-safe versioned ledger creation, custom Codex/Claude home support, permission-preserving fail-closed agent settings updates, Git-root-normalized multi-scope provider refresh and migration-safe metadata-derived Claude scopes, direct revisioned user-owned `remember`, `current --owned` auditing and counts, plus dry-run and provider/projection-safe `forget`, project-safe semantic defaults and concise projection previews, human-first scoped and global-safe `sync`, per-project status, and three-way review, readable precedence-safe exact-ID-addressable explicit and automatic bounded indexes plus full small-scope first-session context with explicit misses, traceback-free shape-validated agent injection, exact Codex/Claude revision tracking with live structured source provenance and self-describing history, race-tolerant automatic read/delivery-time lone-source bootstrapping and exact-match linking, versioned transactionally previewable scope-isolated semantic reconciliation, engine-owned identities, stale-aware context, and reversible session-derived Claude projection with drift and symlink protection.

## 0.6.0

- Add signed workspace-state chains for client-verifiable membership, roles, devices, removals, history entitlements, and epoch keys.
- Let an authorized device approve another device for the same user with matching access, including selected-history inheritance.
- Add strict-majority team recovery and separate history activation with one vote per represented user.
- Enforce proposal timing with the server clock and harden relay metadata, proposal, vote, rejection, and history-envelope validation.

## 0.5.0

- Add optional self-hosted end-to-end encrypted personal and team synchronization.
- Add immutable signed events, device enrollment, recovery, epoch rotation, history grants, and opaque server storage.
- Add path-independent Git provenance, cross-repository changesets, checkpoint gaps, and typed local graph views.

## 0.4.0
- Add bundled Codex and Claude Code skills plus just-in-time lifecycle hooks with crash-safe, idempotent queue draining.
- Make literal and hybrid retrieval conversation-first, bound structured output, expose exact message IDs, and add `convos read` for recent or hit-centered context.
- Simplify hybrid ranking to BM25 + embedding Reciprocal Rank Fusion, removing the second local reranker model and reducing cold query latency.
- Add `convos doctor` archive, schema, FTS, embedding, hook, queue, and browser-cookie health checks with concrete repair commands.
- Capture current Codex custom tool calls, outputs, and exact `apply_patch` hunks for local code provenance.
- Add the optional changegraph commands: `blame`, `timeline`, `at`, `graph`, and `browse`.
- Keep DuckDB locks short, wait for active writers, defer FTS rebuilding until retrieval, and preserve superseded message/tool/edit payloads as history.
- Add full sync reconciliation, ChatGPT thread-parent metadata, and incremental local/web import improvements.

## 0.2.0
- Add hybrid semantic search with `convos query`: BM25 + local embeddings + Qwen3 reranking.
- Add `convos embed` to backfill embeddings without fetching new web conversations.
- Preserve existing embeddings during sync unless message content changes.
- Document hybrid search setup and database schema.

## 0.1.3
- Auto-discover Chrome profiles for ChatGPT sync.

## 0.1.2
- Fix ChatGPT web sync for workspace accounts.
- Add optional parse error logging and Chrome profile selection.

## 0.1.1
- Sync output: per-service updated/new convo counts, totals, and timings with -v.
- Fix Claude no-op sync to avoid full re-fetch when unchanged.
- Improve local sync to only reparse changed Codex/Claude Code sessions.
- Add repo-local UV cache wrapper and install script cache default.
- README install command and headings cleanup.

---
summary: "Orchestrate: a keyboard-first agentic IDE where every agent session reports items, results, and questions, and people steer them."
read_when:
  - Starting, steering, or reviewing agent sessions from the orchestrate IDE
  - Giving an agent the orchestrate tools
  - Changing how sessions receive the user's comments
---

# Orchestrate

Orchestrate is a durable home for agent sessions. Each session publishes a board:
**items** (units of work) with statuses, a live activity line, **results** attached to
items (images, videos, PDFs, HTML pages, markdown, files, links), **threads** on the session and on every
item, and **questions** the user answers. People read the board instead of terminals,
comment on any row, and the agent decides how to act on it.

```sh
uv tool install convos         # orchestrate comes with convos
convos orchestrate install     # the /orchestrate and $orchestrate skills
convos orchestrate open        # open the IDE (starts its local server)
```

Any Antigravity, Claude Code, or Muse session joins with `/orchestrate`, any Codex session with
`$orchestrate`; the skill tells the agent to join before anything else. Join binds the board to the
agent's own session id (`ANTIGRAVITY_CONVERSATION_ID`, `CLAUDE_CODE_SESSION_ID`, `CODEX_THREAD_ID`,
or `MUSE_SESSION_ID`, which wins when a Muse runs inside a Claude Code shell). A joined Antigravity
or Muse session has no push channel yet: your words wait for its `inbox`, which every command's board
check points it to. Sessions started from the IDE (`n`) run headless and are
owned by it. The dialog offers every agent installed on this Mac: Claude Code, Codex, Muse, and
Antigravity. Each comes with its current models, the newest of each class, read from the tool itself:
the model ids the installed Claude Code binary knows, Codex's `models_cache.json`, Muse's model
catalog, and Antigravity's `agy models` (grouped by base model and effort, cached per binary version).
A list longer than five (Antigravity offers a dozen) shows four as buttons: the model chosen, the agent's
default, the ones you last ran with that agent, then the agent's next in its own order. The rest wait
behind *+N more*, a menu grouped by family (gemini, claude, gpt); `←`/`→` still step through all of them.
The session pane's model row works the same way.
Efforts follow the chosen model, and permissions the agent (the permission modes the installed Claude Code
lists in its `--help`, led by `auto` when it offers it, so a new session starts in auto as a terminal one does; Codex's
sandbox, Muse sandboxed or `--yolo`, Antigravity `accept-edits`, `plan`, or `always-proceed`). The
session pane changes a started session's permission in place: a live Claude Code agent switches at
once (it is launched with `--allow-dangerously-skip-permissions`, so even into `bypassPermissions`),
a live Antigravity agent restarts on its conversation once its current turn ends (or immediately when
idle), and Codex and Muse take it with their next turn. An agent launched before that needs a restart
on its conversation for `bypassPermissions`;
the pane asks you to confirm it, and the agent then restarts at once if it waits on a permission
prompt (the prompt goes away and the agent is told to go on), otherwise once its turn ends.

The pane also switches a started session's model and effort. Codex and Muse take them with their next
turn; a live Claude Code or Antigravity agent restarts on its conversation for them (`--resume` /
`--conversation`), at once when idle, otherwise once its current turn ends. The model a session runs
stays selectable after a newer one of its class replaces it in the list. **Restart** (`⇧R`) starts a
live Claude Code or Antigravity agent again on its conversation the same way, with the CLI installed
now: the pane shows the version the agent runs, and once an update installs a newer one, the button
reads *Restart into VERSION*. Codex and Muse start a fresh process every turn, so an update reaches
them by itself.

A joined Claude Code, Codex, or Antigravity session can **Move into orchestrate**. The pane first
shows what that does: the terminal agent it ends (Claude Code names each running session in its
`sessions` folder, and the agent's own orchestrate calls also record its pid; Antigravity holds its
`conversations/<id>.db` open), and the model, effort and permission the conversation continues with
(Claude Code: the transcript's model, the session's effort, the terminal's permission flags; Codex:
the thread's last turn context; Antigravity: the latest `PLANNER_RESPONSE` model/effort and CLI
flags). Once confirmed, the terminal agent gets
SIGTERM and the same conversation resumes headless here, in the folder it was started in; one stopped
mid-turn is told to continue. From then on it is a session started here. A session another program runs
headless, a Codex thread collab manages, or one Codex still holds open is refused with what to do.

## Statuses

Items are `planned`, `working`, `blocked`, `done`, `failed`, or `skipped`. An item with
an open question, or an open need (an action only the user can take), shows **needs you**. A session's status is derived from its items with
this precedence: needs you, working, blocked, failed, planned, done (idle when empty,
closed when closed).

A row's status can carry a one-line reason (`--why`). An agent's blocked row must have one, saying
what it waits for; failed and skipped rows may. A row that waits on the user to do something is not
blocked: the agent puts the action to the user with `need`, which shows the row as needs you. The board row shows the reason in place
of the description's first line, the item view shows it under the status, its history keeps it with
the status change, and a blocked session shows its newest reason in the session list. A new status
drops the old reason. Rows the user blocks need none.

## Agent tools

Agents talk to orchestrate only through the CLI. The skill (`convos orchestrate
install`) documents the tools; how an agent uses them is left to the agent.

| Command | Effect |
|---|---|
| `join --title T` | Register the session (idempotent per provider session). |
| `add`, `set` | Create and update items; `--why REASON` says why a row is blocked, failed, or skipped; `--eta 45m`, `2h`, `18:30`, or an ISO time sets when the agent expects the row done (`none` clears). Both are safe to repeat: re-adding a title under the same parent returns that row (`--again` adds another), and a `set` that changes nothing writes nothing, so it cannot bring an archived row back. |
| `now TEXT` | Live activity line. |
| `attach FILE_OR_URL --on ITEM`, `attach --text MD --on ITEM` | Append a result. `--replaces aN` puts a newer version in place of a result on the same row; the old id then leads to the new one. Past 8 results on a row, `attach` suggests child rows. |
| `attach --open PATH --on ITEM`, `attach --run "COMMAND" --on ITEM` | A result the user starts with one click: an app (or any file or folder) opens with macOS `open`; a command runs in a new Terminal window, in the folder it was attached from, under the user's login shell (a `.command` file, so orchestrate needs no permission to control Terminal). Nothing is copied, and the board starts only results recorded on the session. Named in a `need`, its button sits on the request. |
| `say TEXT [--on ITEM] [--reply C]` | Write in a thread: answers to the user, not status recaps (changed rows already show as unread). A `say` that is not a reply ends with that reminder. With `-s` another session (a child, or the parent), its agent receives the words like the user's, marked with who wrote them and how to answer in the writer's session; the board shows them "from" that session. |
| `-s CHILD tune --model M [--effort E]` | Switch a child session's (or a deeper one's, or your own) model or effort, as the session panel does: a Claude Code child restarts on its own conversation, keeping its context, right away when idle or once its turn ends; Codex and Muse take it with their next turn. Other sessions' children are refused. |
| `ask Q [-o A -o B] [--multi] [--on ITEM] [--detail MD] [--wait S]` | Ask the user. The card shows the results the question names, the results on its item, and the agent's messages in its thread since the user last wrote there. |
| `need ACTION [--on ITEM] [--detail MD] [--wait S]` | Ask the user to do something only they can (run a test on their hardware, sign in). The card reads **Your action** and offers Done and Can't with an optional note; the reply reaches the agent like an answer (`Action: ... -> Done`). |
| `need-secret NAME... [--why W] [--on ITEM] [--wait S]` | Ask the user for credentials. The card reads **Credentials** and has one field per name; its values go to the keychain (see *Credentials*), and the agent hears only `Credentials: ... -> NAMES` with where tools read them. |
| `secret-run --env VAR=NAME... -- COMMAND` | Run a command with credentials from the keychain in its environment (`--env NAME` alone names the variable `NAME` in capitals, `_` for `-` and `.`). Each exact occurrence of a value in its stdout or stderr reads `[secret NAME]`; stdin, the exit status, and a closed reader (`\| head`) behave as without it. A missing credential is refused with the `need-secret` that asks for it. |
| `withdraw Q...` | Take back open questions or needs that no longer apply. |
| `inbox [--wait S]` | Pull undelivered comments, answers, and notices. |
| `spawn PROMPT --on ITEM [--provider claude-code\|codex\|muse\|antigravity] [--model M] [--permission P]` | Start a child session working for this item. On the same agent, it runs with this session's permission unless `--permission` says otherwise. |
| `archive ITEM...` | Archive finished top-level rows the user has read (see below). |
| `show`, `ls`, `close`, `reopen` | Inspect and close. `show` marks rows `· unseen by the user`, `· archivable`, `(archived)`. |

**Board check.** Every agent command ends with what needs tidying, when anything does: a lapsed ETA,
a row the agent blocked without a reason, a row left *working* with no news for half an hour (and no ETA), an open question on a row the user
commented on after it was asked, user messages that have not reached the agent, and rows finished an
hour ago that the user has read (which the agent may archive). `--json` carries them as `reminders`.

**References.** Any text (comments, descriptions, questions, markdown results) can point at
rows `i3`, results `a2`, questions `q1`, comments `c5`, sessions `o5619965e7ab`, and things in
other sessions (`o5619965e7ab:i3`). Ids that exist render as small pills (the id, or another
session's short name) with what they point at as the tooltip; `[the LAN test](i3)` links the
writer's own words instead. Either selects the row, opens the result, focuses the question, or
highlights the comment. In the IDE composer, `#` opens a
picker that inserts them. `show` lists every id, including each row's results.

**Images in comments.** A comment can carry images: paste, drop, or pick them in the composer. They are stored as archive attachments of
the comment's event, shown in the thread, and open in Quick Look. The agent receives each as an `image: PATH` line with a local
path it can open.

**Subagents** share their parent's session. The parent hands them a prefix,
`convos orchestrate --scope ITEM --as NAME`, and every write is then confined to that
item's subtree. Writes outside the subtree are refused.

**Worktrees live in one place per project.** The skill tells agents to make every git worktree at
`.claude/worktrees/NAME` in the repo's main checkout, where Claude Code puts its own, and never beside
the repo in `~/Workspace`. Git ignores that folder once `**/.claude/worktrees/` is in the global
excludes file (`~/.config/git/ignore`); Claude Code also adds it to a repo's `.git/info/exclude`
when it first makes one there.

**Sessions are hierarchical.** A session records its parent `SESSION[:ITEM]`. The IDE
nests children under their parent and shows them on the parent's row. Agents make children
with `spawn --on ITEM`; a session the user starts stands alone unless its dialog's *Part of*
field names the current session or its selected row. When a child
reaches *needs you*, *done*, *failed*, or *closed*, the parent receives a notice in that
item's thread, so one session can orchestrate everything below it.

## One follow-up on an item

A planned row can wait for an external change without keeping a turn busy.
Its title and description tell the next turn what to check.

```sh
convos orchestrate set i3 --wake 45m
convos orchestrate set i3 --wake 2030-05-01T10:00:00+02:00
convos orchestrate set i3 --wake none
```

Each request replaces the previous one. The ETA remains independent. The IDE
server notices due rows, including after a restart. To wait for a trusted local
producer such as a build watcher, arm the row with
`convos orchestrate set i3 --wake event --json`. Pass the returned
`changes.wake.key` to that producer. It runs
`convos orchestrate -s SESSION signal i3 KEY` when the condition is met.
The key identifies this arm only. It confers no additional permissions.
A repeated or superseded signal reports queued=false. No payload, network
listener, polling command or executable is stored. The producer owns detection.

Finishing the row or archiving its tree cancels untriggered requests. Closing the
session suspends them, and its output (a toast on the board) names them, with the owner
actions it leaves open. Reopening never fires one late: a follow-up whose time passed
while the session was closed is reported *missed*, on its row and in the agent's board
check, until the agent sets a new one or clears it (`--wake none`). Those still ahead
stay suspended until restored: **Restore** on the row, or `set i3 --wake restore`.
Stopping a process alone leaves its board open. Once triggered, a
regular Orchestrate notice is in the archive and follows existing delivery rules.
The IDE must be running to push it. Unreachable sessions can read their inbox.
A notice is a reason to check again and carries no user authorization.

An owner action can carry a deadline: `need "Cancel the trial" --on i3 --expires 18:00`
(45m, 2h, a clock time, or an ISO time with offset). If it is still open then, the IDE
server closes it as *expired*, in a closed session too and without a turn of the agent,
and leaves the agent a notice on the row. An expired action cannot be marked Done, and
neither closing nor reopening brings it back; its card shows the deadline until then.

## Delivery to sessions

The user's comments and answers, and child notices, reach the session through the best
available channel. Whatever cannot be pushed stays pending for `inbox`.

| Session | Channel |
|---|---|
| Started in the IDE, Claude Code | `stream-json` on the process's stdin; resumed with `--resume` after a restart |
| Started in the IDE, Antigravity | persistent `agy --input-format stream-json --output-format stream-json` on stdin; resumed with `--conversation` after a restart. Sandboxed sessions allow writing to the Convos root and running `convos orchestrate` |
| Started in the IDE, Codex or Muse | one process per turn (`codex exec`, then `codex exec resume THREAD`; `muse exec --session-id`), the prompt from a file. Words that arrive during a turn wait and start the next one, so the session shows *ready* between turns. A Codex agent's sandbox may write to the Convos root, where its board lives |
| Joined Claude Code | the session's inbox socket (`CLAUDE_CODE_MESSAGING_SOCKET`), recorded by the agent's own CLI calls |
| Joined Codex | `codex queue --thread ID --message TEXT`; the thread takes it at its next turn, and the comment shows *queued in Codex* until then. Orchestrate also gets the thread that turn: a thread collab runs as a managed worker gets a collab wake (one turn with collab's own model and sandbox), and an interactive thread (started by the Codex TUI) is resumed by Codex's local daemon (`codex queue --resume`, after `codex app-server daemon start`). A thread another program drives with `codex exec` is not resumed, because the daemon keeps a resumed thread's write lock and would lock that program out; its messages wait for its next turn |

**Starting agents.** The IDE server starts agents with the tools your shell finds. A server that
launchd or a bare environment started gets only `/usr/bin:/bin`, so at startup the server takes your
interactive login shell's `PATH` (Homebrew, nvm, `~/.local/bin`), then its own, then `/opt/homebrew/bin`,
`/usr/local/bin` and `~/.local/bin`. An agent that still cannot start (its CLI not found, its folder
gone) shows the reason on its session, in the list and the session panel (`cannot start: No such file or
directory: agy`). Your words stay queued, and orchestrate starts the agent again once the tool and the
folder are there.

**Antigravity mid-turn.** Antigravity reads its stdin only between turns, even with `queuedMessages`
set to `send-immediately`, and one turn can chain `schedule` waits for hours. So orchestrate holds your
words for a busy Antigravity agent and cuts its turn short instead: at once while it waits in `schedule`,
otherwise as soon as the tool call it runs ends. It interrupts the agent (`SIGINT`: Antigravity saves the
turn as interrupted and exits), starts it again on its conversation, and gives it your words. Words that
were waiting in the old agent's queue are given again, and the agent is told what was cut: a cut `schedule`
wait (its length, its prompt, how long it had run) does not fire again, so the agent schedules the rest
itself. Orchestrate's own notices do not cut a turn; they go out when it ends.

**Received.** Your comment shows *✓ sent* once its channel has it, and *✓✓ received* once the agent
has it in its context: the session's own provider transcript shows it (a message Claude Code queues
mid-turn counts only when the agent takes it, a queued Codex message when a turn takes it). Agents
spend nothing on this, so they reply to questions and just act on instructions. The transcript is
read incrementally, and words count only under their own session's header.

**Not taking messages.** Claude Code logs each message it reads from its stdin entering its queue
within a second, even in the middle of a long tool call. When a live agent started here has logged
neither that nor the words two minutes after orchestrate wrote them, the session shows *not taking
your messages* (in the list, on the model chip, and on the comments it never took), with **Restart
and resend**: the agent starts again on its conversation at once and gets those words again. This
caught Claude Code 2.1.327 agents that, after a skill reload, read their input and dropped it.

Each agent's stdin has its own writer thread, every session has its own lock, and the server's
delivery loop runs each session's delivery, and the pickup of agents, in the background, one run
at a time each. An agent that stops reading, or a long wait for the archive, therefore holds up only
its own session. The server log records each delivery (`gave c12 via stdin`), why words wait, agents
not taking words, and every thread's stack when a background run takes over two minutes;
`kill -USR1 PID` prints the stacks on demand.

A headless agent outlives the server that started it: its stdin is a named pipe in the session's
folder, which the agent itself also holds open, and its output goes to a file there. A restarted
server picks it up again, in or between turns; a Codex or Muse turn is followed to its end the same way. A session never runs two agents: while any agent
of a session is alive (found by the session id in its command line), orchestrate starts no other,
and words for an agent it cannot reach wait until that agent ends; `x` stops it.
An agent that ends without a server (a reboot) shows as stopped. **Resume** (`r`) starts it again on its
conversation: one that ended between turns comes back idle and gets no words, and one cut off in the middle
of a turn is told to continue. A Codex or Muse session runs only for words, so resuming one always starts a turn.

**Context window.** Each Claude Code or Codex session shows how full its context window is: a bar in
the session panel with the numbers (and, if you turn it on in Settings, under its name in the list), filled to the tokens the agent's next request sends
(its last reply's input, cache and output) against the model's window. A tick marks where the agent
auto-compacts, and the bar turns amber within 15% of it. Claude Code compacts 33k below its auto-compact
window, which orchestrate reads the way Claude Code chooses it: `CLAUDE_CODE_AUTO_COMPACT_WINDOW`, then
`modelSettings.MODEL.autoCompactWindow` and `autoCompactWindow` in the project's and your settings, then
its per-model default; a window set with `/autocompact` inside a running session is not visible from
outside it. Codex compacts at `model_auto_compact_token_limit` in its `config.toml`; without one the bar
has no tick. A dotted tick (off until you turn it on in Settings) marks where Claude Code's idle compaction starts (200k, or
`CLAUDE_CODE_IDLE_COMPACT_MIN_TOKENS`; none with `"idleCompaction": false`): a conversation that large, left
idle about 54 minutes, is compacted before its one-hour prompt cache expires, and the panel says when that
happens. Claude Code does this only in its own terminal (and its VS Code and desktop chats), never in a
session started here (`claude -p`), so for those orchestrate sends `/compact` itself (**Idle compaction for
sessions started here** in Settings, on): once per idle spell, between minute 54 after the last reply and the
hour its prompt cache lasts, when the last request wrote the one-hour cache, the context reached the
threshold, auto-compaction is on, no turn runs, no usage limit holds, and the 5-hour limit is below 90 %
(**No idle compaction near the 5-hour limit**, on; it needs the usage limits on to know). Later than that the cache is gone and
compacting would cost what the next message costs, so it does not happen; a refused compaction is not retried.
With the setting off, or after a five-minute cache write, the panel shows no idle compaction for such a session. Both this and
**Compact now** send `/compact` with a focus line that names the board's open rows and open questions, so the
summary Claude writes keeps the work still to do with its ids (**Compaction keeps the open rows in view**, on;
off sends a bare `/compact`). Right after a compaction the size is unknown until the next reply. The panel names the
provider's own session id (click to copy; `claude --resume ID` opens a Claude Code session in a terminal), and
a Claude Code session started here has **Compact now**: it sends Claude Code's own `/compact` to the agent
between turns, resuming a stopped agent for it.

**Usage.** The top bar shows how full each of your Claude account's usage limits is (the 5-hour window, the
week, and any per-model limit Anthropic reports), asked once a minute from the endpoint Claude Code's own
`/usage` uses, with Claude Code's sign-in on this computer (its credentials file, or the macOS keychain).
`u` opens them. With **Each session's estimated share** turned on in Settings, it shows the split too: each limit
as a bar cut into the Claude Code sessions on this computer that spent it in its window, and a list of them with
their estimated part of the limit and their share of this computer's use; the session panel names its own. Anthropic reports only how full a limit is, so the split is an
estimate: every request in the transcripts (subagents count to their session, each request once) is weighed
at API price ratios (output 5x, cache reads 0.1x, cache writes 1.25x or 2x for the one-hour cache; Opus and
newer families 5x, Sonnet 3x, Haiku 1x), and a per-model limit counts that model's requests only. Use on
claude.ai or other computers is in a limit's total but in no session.

**Settings** (`,` or the palette) choose what the board shows: the context bar in the session list (off)
and in the session panel (on, with Compact now; the palette has it either way), the auto-compact tick (on),
the idle-compaction tick (off), idle compaction for sessions started here (on), no idle compaction near the 5-hour limit (on), compaction keeping
the open rows in view (on), usage limits in the top bar (on; while off, Anthropic is not asked and the
keychain is not read), and each session's estimated share (off; while off, no transcript is read for it).
They are a setting of this server (`~/.convos/orchestrate/settings.json`, which keeps only what you
changed), so every tab and paired device shows the same.

**Usage limits.** When the provider's usage limit stops a session's turn, the IDE shows it on the
session (in the list, the header, and the session panel, with the provider's own notice) until the
session replies again. Orchestrate reads this from the provider's transcript of the session (Claude
Code's `projects/*/SESSION.jsonl`, Codex's `rollout-*-THREAD.jsonl`) and stores nothing. Your
comments and answers to a stopped session wait and go out a minute after the limit resets, so they
reach an agent that can act on them; a notice without a reset time (out of credits) holds nothing.
A Codex session's panel also offers **Use a reset** while you have Codex usage-limit resets (Codex
0.170 or later): after you confirm, orchestrate redeems the one that expires first through Codex's
app server, and what every Codex session held for the limit goes out at once, since a reset covers
the account, and each Codex session started here whose turn the limit stopped continues. When Codex
says usage is allowed again (a reset used elsewhere), held words go out too and the panel offers
**Continue**; the time is kept in `resets.json` beside the sessions. Claude Code and Muse offer no
reset orchestrate can redeem, so when you reset or extend that usage yourself, **Usage is back**
tells orchestrate: on the note above the composer (**send now** when words wait), on the header's
usage-limit badge, and in the session panel. Held words go out to every session of that provider,
and each one started here whose turn the limit stopped continues. Without a press, a Claude Code
session's held words also go out as soon as Anthropic's usage report, asked after the stop (once a
minute while words wait, and only while usage limits are on in Settings), shows every limit of the
account below 100%; this release only sends held words, as a reset at the notice's time would. A
stop within ten minutes of an earlier release waits for its notice's time, since the report did not
foresee it. An agent that hits the limit again shows it again.

**Questions.** Several open questions read as one stack under **Needs you**: the one in focus
(else the oldest) is open, the rest are one line each, and `a` steps through them. A card shows
the pictures and files the question rests on (the results it names by id, then the rest of its
item's results); `Space` opens them in Quick Look. It also shows what the agent wrote in the
question's thread (its item's, or the session's) since you last wrote or answered there, up to the
question: its last three messages, newest first, each a link to the thread. An explanation posted just
before asking is on the card. When you comment on the question's item after it
was asked, the card says so: the comment may have settled it. The agent receives that comment with
the questions still open there and withdraws the ones it settled; you can also dismiss one (`⌫`
or `×`), and the agent is told it was dismissed unanswered.

Headless permission prompts arrive on the board as questions (*Allow*, *Allow always*,
*Deny*) through a small MCP tool passed as `--permission-prompt-tool`. A prompt can wait six hours
for your answer; the tool is configured with that timeout, since Claude Code otherwise gives up on it
after 30 minutes.

Claude Code still asks for some calls in a session set to *bypassPermissions*. Orchestrate allows
those itself when they stay inside one git worktree of the session's repo, as `git worktree list`
names them, the main checkout included. An `Edit` or `Write` qualifies when its file lies there. A
`Bash` command qualifies when it starts by `cd`-ing into the worktree, or when the agent's shell is
already in one (Claude Code keeps the last `cd` and records that folder in its transcript on the
call, before it asks), and names no other place on disk, no `~/`, `$HOME` or `$OLDPWD`, no bare
`cd`, `cd -` or `popd`, and no `..`. Either way, it must name no `.git`, `hooks` or `.claude` path
inside the worktree. Everything else still comes to you. Each call allowed this way is logged in `allowed.jsonl` in the session's folder.
The rule applies to agents started after the change.

## Storage

Each orchestrate session is one archive conversation (`source='orchestrate'`). Every
change is one versioned event message written through the core writer, so the board is
searchable with `convos search`, survives reboots, and stays available after a session
closes. Attachments are content-addressed archive attachments. Projections under
`~/.convos/orchestrate/sessions/*/view.json` are disposable caches rebuilt from the
archive when missing or dirty. Provider socket endpoints are local working state, never
archive data.
`~/.convos/orchestrate/heard.json` records how far each provider transcript has been read for
the user's words (✓✓ received). After a restart the server resumes from there, as long as the file
is still the same one, instead of reading transcripts of a gigabyte or more from the start.

## The IDE

Keyboard first; every shortcut is shown on screen as a key chip. The board lists items
oldest to newest under **Current**. Rows stay there until you archive them: `e` or the archive
button on a row moves it, with everything under it, to the scrollback above (a row with open work
asks for a second `e`), and **Archive N finished** (`Shift+E`) clears every finished row at once.
Anything new on an archived row (a status change, comment, result, question) brings it back.
Agents archive too, but only a finished tree (done or skipped, no open questions) whose rows
you have all read since they last changed; such rows show *archived by* the agent, and only you
bring rows back.

**ETAs.** A row with an ETA shows it in its tail and in the item pane while it is planned, working, or
blocked; once it passes, the row shows how far past it is, in red. The agent is also sent one notice
on that row, like your comments: a joined session gets it through its channel, and a headless one
is started for it. Each ETA is announced once; ETAs that lapsed over an hour before the server
noticed are left to the Board check.

**Convos on this computer.** The chip at the bottom right, next to *live*, says whether the archive
holds what the agents wrote: *Archive current*, *N files behind*, or *Syncing...*, with the relay's last
pass and the disk once it is over 90% full. `i` opens the sheet behind it. Each local session file
counts as current when a hook captured that exact size and time or a sync read it after its last
change; the rest are listed newest first as being written now, changed after their last capture, or
never captured (Claude Code subagent transcripts wait for a sync, since hooks capture a session's
main file). The sheet also lists files that fail to import, the last sync and hook batch, the
newest conversation each web sync captured, the relay watcher, and disk use with the migration
backups. It reads core's state files and stats the session files, never the archive or the
network, so it refreshes every few seconds while open. Its one action is core's own `convos sync`
in the background: `s` for local sessions, `Shift+S` for everything (web too, which reads browser
cookies); its output goes to `~/.convos/orchestrate/sync.log`.

**Read state.** A row that changed since you last looked (its status, title, description, a
result, a question, or an agent's comment) has a bright title and an accent dot; read rows are
dimmed. A row counts as read once it stays selected for a second while the page is visible, or
as soon as you preview it in Quick Look, open one of its results, comment on it, or answer its
question. Rows that existed before read tracking began count as read. Read state is local
working state (`sessions/<id>/seen.json`), not archive data.

**Following.** The board stays pinned to the newest rows as they arrive. Scroll up and it stays
put; a **Latest** button (with the count of new rows) brings you back, as do `⌘↓` and `Esc`.
Selection never moves the board. With no row selected, the right pane is the session: its
info, results, and chat, plus **Works with**: the collab rooms the session belongs to and
its teammates, each linking to their board when they are on orchestrate. Selecting a row switches it to that item and its thread.
The pane scrolls as one: the session opens at its newest chat, a row at its header. Chat is
conversation, not record (what lasts belongs in rows and results), so a thread shows its newest
10 messages; **Show earlier** pages back, and following a link to an older comment reveals it.

**Session names.** A session is named by its agent (`join --title`) or its first prompt. Double-click the name in the session panel, press `F2`, or use **Rename** (also on a phone) to give it your own: Enter or leaving the field saves, Esc keeps the old one. A name you gave stays when the agent joins again with another title.

**Session order.** The list starts oldest first, with each child session under its parent. Drag a
session to another place among its siblings, or move the open one with `⌥⇧↑` `⌥⇧↓`; `1`-`9` follow
the list. Sessions you never moved come after the ones you did, oldest first. The order is a setting
of this server (`~/.convos/orchestrate/order.json`), so every open tab follows it at once.

**Session groups.** Groups are only for you: named sections of the session list. Nesting makes sessions parent and child and lets
their agents talk; a group does neither. No agent sees it, and it sends nothing between its sessions. `m` (also
**Group** in the session panel, or the palette) puts the open session in a group, a new one you name there, or
none; dragging a session onto a group's header or beside a session in another group does the same. A child
session stays with its top-level session, so moving it moves that whole tree. Sessions outside any group come
first, then your groups: drag a header onto another to move the group before it (top half) or after it
(lower half), or use **Move the group up/down** in the palette. Click a header to fold it (this device
only): a folded group hides all its sessions, the open one included (its header then carries the
selection bar), its badge counts what needs you inside, and a dot marks anything unread; `1`-`9` follow
what is visible. Rename a group with the pencil on its header (shown on hover; always on a phone) or a
double-click; its `×` (or the palette) deletes the group and puts its sessions back outside any group. Groups are a setting of this server (`~/.convos/orchestrate/groups.json`).

A row shows its results on one line, newest first: as many as fit, the selected one always among
them, and `+N` for the rest. The right pane and Quick Look list them in the same order.

| Keys | Action |
|---|---|
| `1`-`9`, `[` `]` | Switch session |
| `⌥⇧↑` / `⌥⇧↓` | Move the session up / down the list (or drag it) |
| `m` | Put the session in one of your groups, a new one, or none |
| `j` `k`, `↑` `↓` | Select a row (from the session: the most relevant one) |
| `⌘↑` / `⌘↓` | First current row (press again for the archive) / last row, following new rows |
| `Esc` | Leave the row: back to the session, following new rows |
| `←` `→` | Select a result in the row (the newest by default; each row remembers its pick) |
| `Space` | Quick Look: preview the result or row; `←` `→` results, `↑` `↓` rows |
| `+` `−` `0` (in Quick Look) | Zoom an image (also pinch, ⌘-scroll), fit it again; a click toggles fit and 100%; drag, scroll, or `Shift+arrows` pan; the minimap shows and moves the visible part. Zoomed views always draw from the full-resolution original |
| `p` `m` `⇧←` `⇧→` (in Quick Look) | Video: play/pause, mute, seek 5 s (videos start playing when they open) |
| `c` (in Quick Look) | Copy a text result whole: markdown, or text under a type browsers only download (JSON, a patch, a script), which the board shows in place, JSON indented. `⌘C` copies a selection, or everything when nothing is selected; the result's tile has a Copy button too |
| CSV and TSV results | Read as tables, on the row (the first 5 rows) and in Quick Look (the first 1,000, with the header kept in view). Quoting follows RFC 4180: doubled quotes, separators and newlines inside quotes, CRLF, a BOM; the separator is whichever of `,` `;` tab splits the opening rows into the most columns consistently (`.tsv` is always tab). Cells stay literal text, so leading zeros, `=2+2` and `<b>` show as written; columns of numbers are right-aligned. Copy gives the original text and Download the file; past 2 MB only the start is read and shown, and the file is a download. |
| `↵` / `o` | Open the selected result |
| `c` | Comment on the selected row, or on the session when none is selected |
| `⌘↵` / `Ctrl+↵` (while writing) | Send the comment; the composer lets go of focus so the board keys work again. `↵`, `⌥↵`, `⇧↵` start a new line |
| `#` (while writing) | Reference a row, result, question, or session |
| `⌘V` (while writing) | Attach the copied image to the comment (also drop images on the pane, or the paperclip); `⌫` in an empty composer removes the last one |
| `Shift+C` | Comment on the whole session |
| `a`, then `1`-`9` / `↵` | Answer a question; `a` again goes to the next one |
| `Space`, `⌫` (on a question) | Look at the results it rests on; dismiss it unanswered |
| `s` | Set the row's status |
| `n` | New session (*Part of* in the dialog nests it) |
| `r` `x` `Shift+X` | Resume, stop, close / reopen |
| `e`, `Shift+E` | Archive the row with everything under it, or bring it back (open work asks for a second `e`); archive every finished row |
| `a` | Go to the question that needs you (also the needs-you badges) |
| `i` | Convos on this computer; in it `s` / `Shift+S` sync local sessions / everything, `r` check again |
| `u` | Usage limits (and each session's share, if turned on) |
| `,` | Settings: notifications, theme, what the board shows, connection |
| `⌘K`, `?` | Command palette, all shortcuts |

The server binds `127.0.0.1`. API calls need the per-server token (set as a
`SameSite=Strict` cookie by the launch URL), a loopback `Host`, and, for writes, an
`X-Orchestrate` header. Attachments are served sandboxed. An HTML result renders in Quick Look
with its scripts (tooltips, sortable tables) in an opaque origin, so it cannot read the token,
call the API, or load other results.

### On your phone

The **Localhost · LAN** switch in the top bar also opens the IDE to your home network, so a phone
or tablet on the same Wi-Fi can answer questions and send instructions. Switched on, the server
adds a second listener on this computer's IPv4 address toward its router, but only if that address
is a private one. The address is shown next to the switch, with the number of devices connected.
Clicking it opens **Phones and tablets**: a QR code with the pairing link, the certificate
fingerprint, and the connected devices.

- **HTTPS.** The LAN listener speaks only HTTPS, with a certificate this computer makes for its
  address. It is ECDSA P-256 with SHA-256, `serverAuth`, and valid for 397 days, so iOS accepts it. The
  certificate is renewed a month before it ends, and replaced when the address changes. This computer's
  own small CA signs it (10 years, name-constrained to the private ranges 10/8, 172.16/12 and
  192.168/16, and to no domain name at all, so it can never vouch for a real website). A phone warns about it once: check the SHA-256
  fingerprint shown in the dialog, then continue. Or install the CA on the phone once (see
  notifications below), and the warning is gone for good. The keys are kept in
  `~/.convos/orchestrate/tls/` (mode 600).
- **Pairing.** The link only pairs, and only one device within 15 minutes. That device gets a key of
  its own as a `Secure; HttpOnly; SameSite=Strict` cookie, valid for a year, and the server keeps only
  its hash. The link is then used up and the dialog shows the next; a link shown has a minute left at
  least, and turning the LAN on makes a new one. A used or stale link answers with a page that says to
  scan the code again. A paired device that opens any link, even a used one, just opens the IDE.
  **New link** retires the QR code but keeps paired devices.
- **Devices.** The dialog lists this computer's open tabs and every paired device: its name from the
  browser, its address, and whether it is connected now or when it was last seen. **Disconnect** signs
  one device out at once: its open page stops and shows how to pair again. **Disconnect all** does that
  for every device and also makes a new link.
- The LAN answers only private peer addresses and only its own address as `Host`. The network setting
  and the device list can be changed, and the link seen, only from this computer.
- The setting and the paired devices are kept in `~/.convos/orchestrate/network.json` (mode 600) and
  survive restarts. The listener follows the address within 15 seconds when it changes; a phone then
  needs the new link.
- **Starting things from a phone.** An app or command an agent attached (`attach --open`, `attach --run`)
  still starts on the computer. On a phone or tablet its tile and preview name the computer, and a tap
  asks first: the command and its folder, then **Run on COMPUTER** or Cancel. This computer's own tabs
  start it at once, as before.
- Switch back to Localhost when you are done.
- **Notifications.** **Settings** (in the phone's menu, or the command palette) switches Web Push on for
  that browser. The server then sends a push whenever a new
  question or request appears in any open session, and none for one that is already open. **Send a test** sends
  one to this device after 6 seconds. A push carries only the word `needs`, encrypted for the subscribing
  browser (RFC 8291, aes128gcm), so the browser's push service (Google FCM for Chrome, Mozilla for
  Firefox) learns only that a push happened. It can't be empty: Firefox for Android drops a push without
  an encrypted body. The service worker (`/sw.js`) shows "Something needs you" for every push it gets
  (Safari revokes the permission of a site whose push shows nothing), and lets a newer one replace an older
  one; the server sends none to a device that shows orchestrate on screen (below). Tapping it brings an open tab
  forward, or opens `/#needs`. Either way it goes to the open question of the session that most recently
  needed you. The worker reports what became of each push to the server log (`push on DEVICE: shown`,
  or why not). Pushes are signed with this server's VAPID key (RFC 8292), kept with the subscriptions in
  `~/.convos/orchestrate/push.json` (mode 600). A subscription belongs to the device that made it and
  is dropped when that device is disconnected, or when the push service reports it gone. Chrome and Firefox run a
  service worker only behind a certificate they trust, so there the phone first installs the CA once (`/ca.crt`,
  paired devices only); Safari on an iPhone also runs it after the user accepted the certificate warning, and
  then needs no CA. Settings detects the system and lists only the steps still missing (the certificate steps
  only once the worker failed to register):
  - **Android:** download the certificate, then Settings → Security → Encryption & credentials → Install a
    certificate → CA certificate.
  - **iPhone / iPad (iOS 16.4+):** the CA is optional (it only drops Safari's warning), so Settings offers it
    under Connection → **Certificate**, and lists it among the required steps only if the worker fails: download
    the certificate in Safari and allow the profile, install it (Settings → Profile Downloaded, or General → VPN
    & Device Management), and turn on full trust under Settings → General → About → Certificate Trust
    Settings. Then Safari's Share → **Add to Home Screen**: iOS offers web push only to a Home Screen web
    app (`/manifest.webmanifest`, standalone, with icons), and since iOS 17.2 that app keeps the pairing cookie.
    The Home Screen icon is embedded in the page as a data URI: iOS fetches a linked icon apart from Safari,
    without the accepted certificate warning, and would fall back to a letter.
    Switching on calls `subscribe` first thing in the tap, as Safari requires.

  The server reuses its VAPID token for up to an hour per push service, as Apple asks. Tested with Firefox on
  Android, Safari on an iPhone (Home Screen app, certificate warning accepted, no CA installed) and Chrome on a computer. A device that
  shows orchestrate on screen gets no push: each tab reports whether it is visible, and the server skips that
  device (a test push still goes out).

On a narrow screen the IDE shows one pane at a time: sessions, a session's board, then a row or the
session chat. The back arrow and the browser's back gesture step out, and a preview or dialog closes
first; panes slide in and out like a native app. Answer buttons are full width, the composer has a send
button (grey until there is text or an image), and a question card ends in **Next question ›** (or **Next: SESSION**). The top bar keeps only the way back
(a chip), the needs-you chip, the 5-hour usage as a small ring, and the menu, and scrolls sideways if it still
does not fit; the connection shows there only while it is down (**Reconnecting**). The menu is a sheet: **New
session**, **Answer**, **Comment** and **Usage** as tiles, then the open session's actions (archive finished rows,
resume, stop, restart, close), then the Convos archive, closed sessions and **Settings**. Pulling the sheet down
by its handle closes it, and the page behind stays put. One tap on its search field opens **Search** ready to type:
the same lists, grouped as sessions (with what each is doing), the open session's actions and orchestrate's pages,
filtered as you type (Enter opens the first hit). The desktop command palette, with its shortcuts and desktop-only
commands, stays on the desktop. Pages opened from the menu (Search, Usage, the Convos archive, Settings) are sheets
too, with a **‹ Menu** chip back; one opened from Search or Settings leads back there. **Settings** holds the
notification switch and test, the theme (Auto / Light / Dark), what the board shows (context bars, usage limits), and the connection: the address, this device,
and whether it trusts the certificate (with the one-time setup when it does not).

### Credentials

Agents need API keys and passwords, and anything typed into a chat stays in the agent's history. So
an agent asks for credentials by name (`need-secret letterxpress-api-username letterxpress-api-key
--why ...`), and the card shows one field per name: usernames as text, the rest masked. **Save in
keychain** sends the values to the server, which writes each into this computer's login keychain
(account `$USER`, service = its name) and answers the agent with the names only. A tool reads a value
at the moment of use with `security find-generic-password -a "$USER" -s NAME -w`.

- Values never reach the event log, the archive, the agent, or a command line: the server passes them
  to `security -i` on stdin, hex-encoded. Each item trusts `/usr/bin/security`, so reading it later
  needs no dialog on a Mac nobody sits at.
- Tools that read the keychain themselves work as they are. One that wants an environment variable runs
  under `secret-run`, which reads the values (`security -g`, since `-w` prints a value with a newline or
  non-ASCII as bare hex) and replaces each in the command's output, also when a read splits it. That
  stops accidental leaks (`curl -v`, a debug print), not code that encodes a value before printing it:
  an agent runs code as you and can read what your tools read.
- A credential card takes no typed answer; the board refuses one, so a value cannot slip into the
  answer text.
- The card works from a paired phone like any other, over the LAN's HTTPS; the list then records the
  device as the one that set it.
- **Logins that need a browser** (Claude Code, Codex, GitHub) are finished from any device, under
  **Logins** on the same page. It shows each CLI's status (`claude auth status`, `codex login status`,
  `gh auth status`) and starts its login on this computer, with no browser to open: `codex login
  --device-auth` and `gh auth login --web --clipboard=false` show a link and a one-time code to enter
  there; `claude auth login` shows a link, and the code its page gives back goes in a field that passes
  it to the CLI. Cancel stops the CLI, and a code expires after 15 minutes. The token stays wherever
  that CLI keeps it; orchestrate stores and logs none of it. An agent that meets a CLI that is not
  logged in asks with `need`.
- **Credentials and logins** in the command palette lists what orchestrate saved, with who set it and when and
  whether it is still in the keychain, adds one by hand, and deletes one. Only names and these notes
  are kept, in `~/.convos/orchestrate/credentials.json`; orchestrate deletes nothing it did not save.

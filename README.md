# gitbox

`gitbox` is a RustV application with Rust library bindings for mirroring repositories and turning
public forge data into resumable, versioned research datasets. It supports
GitHub, GitLab, Gitea, Forgejo, and compatible self-hosted instances.

The intended workflow is:

```sh
export GITHUB_TOKEN=ghp_your_token
gitbox ~/gitbox
```

Or, to avoid exporting a token in every shell, use a local credential helper and
store only the retrieval command in Gitbox config:

```sh
gh auth login
gitbox init
# answer yes when asked whether to use a local token command
# accept the default: gh auth token
gitbox ~/gitbox
```

Repositories are stored as `owner/repo`, so repositories with the same name from
different owners do not collide.

## Build and install

This branch targets the unreleased **RustV 0.0.2-dev** SDK on x86-64 GNU/Linux. Build [the pinned compiler and SDK](https://github.com/ktheindifferent/RustV/commit/f664964596dea4301633c4c05d47b13b7b028749) once. The full SDK includes Git, Git LFS, the document converters and the desktop runtime. The published 0.0.1 SDK lacks the required language and storage APIs.

The SDK build uses Rust, Cargo, GNU Make, Python 3 and Docker Buildx. See the [Linux toolchain guide](https://github.com/ktheindifferent/RustV/blob/f664964596dea4301633c4c05d47b13b7b028749/docs/toolchain.md#multi-file-applications-and-the-linux-sdk) for host prerequisites. From the Gitbox checkout, run

```sh
git clone https://github.com/ktheindifferent/RustV.git ../RustV-gitbox-sdk
git -C ../RustV-gitbox-sdk checkout --detach f664964596dea4301633c4c05d47b13b7b028749
make -C ../RustV-gitbox-sdk sdk-linux-full
export RUSTV_SDK="$HOME/.local/share/rustv/gitbox-002-f664964"
mkdir -p "$RUSTV_SDK"
tar -xzf ../RustV-gitbox-sdk/build/rustv-linux-full-sdk.tar.gz -C "$RUSTV_SDK"
make check-sdk gitbox gitbox-gtk research-export
./build/gitbox --help
make install PREFIX="$HOME/.local"
```

Keep the SDK at its build-time location. The Linux executables embed its loader and library paths. Set `RUSTV_SDK` to that directory when building and testing. To try the standalone [RustV export example](examples/research_export.rv), run `./build/research-export /path/to/checkout /tmp/repository.parquet`.

### Verify the port

The test fixtures use Python 3.11 or later with PyArrow and Paramiko, Git, Git LFS, OpenSSH client tools, OpenSSL and Zstandard. They create temporary repositories and local servers.

| Command | What it checks |
| --- | --- |
| `make check-sdk` | Compares the sources used by the precompiled Gitbox storage package with the SDK’s SHA-256 manifest. Rebuild the SDK after changing those sources. |
| `make check` | Exercises the CLI, desktop, export and recovery workflows, MCP tools, document engines and local Git transports. |
| `make check-parity` | Builds the pinned Rust CLI and three reference exporters with Cargo, runs the application tests against them, then checks eight end-to-end sync scenarios. |
| `make check-compat` | Runs the Rust consumer and command adapter tests with Cargo. |

`make check-parity` reads [the Rust baseline at `ff387de`](https://github.com/ktheindifferent/gitbox/tree/ff387de951073b07bfa2bad1928157477d58687b) from Git history in a temporary directory. Your current branch and working files stay in place. For a shallow clone, pass `GITBOX_REFERENCE_CHECKOUT=/path/to/full/gitbox`. Reports in `build/gitbox-validation/` include the shared CLI comparisons and checks of checkout contents, file modes, export bytes, exit codes and output streams. The eight scenarios allow only clock-dependent index progress and elapsed time to vary. The port also checks closed output pipes separately and reports write failures as ordinary CLI errors. To use an existing Rust CLI for individual tests, set `GITBOX_REFERENCE_CLI` to its absolute path.

## Current scope

- Uses the SDK HTTP client for provider requests and its Git transports for clones and updates.
- Stores named credentials in the SDK's encrypted per-user vault.
- Supports cursor- and page-based public discovery from GitHub, GitLab, Gitea, and
  compatible Forgejo APIs, either for an instance or one owner. It never
  silently treats a truncated feed as complete and stops at a 100,000-page
  safety limit.
- Can select repositories by fork status, minimum stars, provider-reported
  contributors, detected languages, and SPDX licenses before cloning.
- Reports large-source discovery progress, discovers Gitea pages concurrently,
  and bounds API/Git network waits with retries and timeouts.
- Can create deterministic per-repository `.tar.zst` source snapshots and
  Parquet code records inspired by The Stack's repository-level data shape.
- Can combine repository records into approximately 512 MiB Parquet shards.
  A newer remote revision or export policy supersedes the repository's older
  active row through a recoverable copy-on-write shard transaction.
- Can opt into sandboxed text extraction from common book and office-document
  formats so document-heavy repositories contribute useful Parquet tokens.
- Can opt into bounded synopses of otherwise unreadable binary files so
  proprietary data formats can contribute metadata and embedded text tokens.
- Can discard each checkout after its requested exports pass integrity checks,
  keeping large Parquet/archive runs to roughly one checkout at a time.
- Can reject low-information snapshots by retained UTF-8 byte count and apply a
  deterministic, versioned prompt-injection/dangerous-agent heuristic before a
  repository enters the active training dataset.
- Defaults to SSH clone URLs. Pass `--https` to use HTTPS clone URLs.
- Existing repositories are updated conservatively: `gitbox` fetches, then
  fast-forwards only when the working tree is clean and the current branch is
  strictly behind its upstream.
- Can report or remove local repositories that are no longer visible from the
  provider API with `--prune-local`.
- Supports owner/repository filters and JSON output for repository inventory.
- Can explicitly pull Git LFS files after clone/update with `--lfs`.
- Can register a read-only local MCP server with Codex for persistent hybrid
  retrieval, context packs, repository/contract graphs, change impact, live Git
  context, resources, and guided workflows across one or more local roots.
- Retries transient HTTPS clone/fetch transport failures without disabling TLS
  verification, uses the SDK’s bundled Git for bounded anonymous fallback attempts, and skips Gitea/GitLab repositories explicitly reported as empty.

## Usage

The following is the pinned upstream help text. In the RustV port, credential import reads the sources you explicitly select, as described in the credential section below.

```text
usage: gitbox [sync] <directory> [options]
       gitbox sync <github|gitlab|gitea> --external --all <site-url> <directory> [options]
       gitbox sync <github|gitlab|gitea> --external --owner NAME <site-url> <directory> [options]
       gitbox list [options]
       gitbox doctor [options]
       gitbox init [--config PATH]
       gitbox donate
       gitbox config path [--config PATH]
       gitbox config init [--config PATH]
       gitbox credential store|get|delete NAME [--config PATH]
       gitbox credential list [--config PATH]
       gitbox credential import [--config PATH]
       gitbox service install <directory> [sync options]
       gitbox service remove|status [--config PATH]
       gitbox mcp <target> [--name NAME] [--scope user|project] [--force]
       gitbox mcp init|index|status|watch|eval ...

Commands:
  sync <directory>          Clone missing repositories and update existing ones
  sync PROVIDER --external  Sync public repositories from a GitHub, GitLab, or Gitea site
  list                      Print repositories visible to the configured token
  doctor                    Check local tools, token, and provider API access
  init                      Prompt for a source and write a config file
  donate                    Print optional donation information
  config path               Print the config file path gitbox will use
  config init               Create a starter config at the default or selected path
  credential store NAME     Store a secret in Gitbox's encrypted credential store
  credential get NAME       Print a stored secret for token_command use
  credential list           List stored credential names
  credential delete NAME    Delete a stored credential
  credential import         Import detected gh tokens, env tokens, and SSH keys
  service install <dir>     Install a user background sync timer
  service remove            Remove the user background sync timer
  service status            Show user background sync timer status
  mcp <target>              Register local multi-repository context with Codex

Shorthand:
  gitbox <directory>        Same as gitbox sync <directory>

Options:
  --provider github|gitea|gitlab
                             Repository host API flavor (default: github)
  --api-url URL             API base URL
                             GitHub default: https://api.github.com
                             GitLab default: https://gitlab.com/api/v4
                             Gitea requires the site URL
  --token-env NAME          Env var containing API token
                             Defaults: GITHUB_TOKEN, GITEA_TOKEN, or GITLAB_TOKEN
  --token-command COMMAND   Command that prints an API token; config files can store this
  --external                Discover only public repositories on the selected site
                             GitHub/GitLab may use an API token; clones remain anonymous
  --all                     With --external, sync all public repositories
  --owner NAME              With --external, sync one user or organization
  --config PATH             Read one or more [source NAME] blocks from a config file
  --no-default-config       Do not implicitly load the OS-default config file
  --https                   Clone/pull using HTTPS clone URLs instead of SSH
  --include-archived        Sync archived repositories too
  --lfs                     Run git lfs pull after clone/update
  --archive                 Write each synced repository to .gitbox/archives as .tar.zst
  --parquet                 Write per-repository LLM code records to .gitbox/parquet
  --parquet-shard           Combine records into approximately 512 MiB Parquet parts
  --compress                Lossy low-value-artifact filtering for archive/Parquet exports
  --extract-documents       Extract supported document text into Parquet records
  --extract-binaries        Add bounded high-value binary synopses to Parquet records
  --delete-after-export     Delete checkout only after all requested exports verify
  --dry-run                 Print clone/pull actions without running them
  --prune-local             Report local repositories missing from the provider
  --confirm-prune           Remove --prune-local candidates instead of reporting only
  --backup-remote-template URL
                             Push each synced repo to a backup URL template
                             Placeholders: {owner}, {repo}, {full_name}
  --include-owner PATTERN   Only include matching owners; repeatable, supports *
  --exclude-owner PATTERN   Exclude matching owners; repeatable, supports *
  --include-repo PATTERN    Only include matching repos or owner/repo paths; repeatable, supports *
  --exclude-repo PATTERN    Exclude matching repos or owner/repo paths; repeatable, supports *
  --fork true|false         Include only forks or only source repositories
  --min-stars N             Require at least N provider stars
  --min-contributors N      Require at least N provider-reported commit contributors
                             Unsupported for Gitea (collaborators are not contributors)
  --language NAME           Require any detected language; repeatable values are ORed
  --license SPDX            Require a detected SPDX license; repeatable values are ORed
  --filter-dangerous-repos  Exclude repositories flagged by the Parquet safety policy
                             Requires --parquet
  --skip-bytes-less-than N  Skip Parquet exports smaller than N decimal source bytes
                             Requires --parquet; 0 disables the threshold
  --json                    Print machine-readable output for list and sync
```

## Codex MCP project context

Gitbox gives Codex durable, read-only context over one repository tree or a
collection of unrelated local roots. It remains entirely local: there is no
HTTP transport, hosted service, source upload, remote embedding API, or
repository-code execution.

After installing Gitbox and the Codex CLI, point it at a directory containing
one or more Git worktrees:

```sh
gitbox mcp /path/to/repos
```

The command discovers repositories, tests the exact STDIO server command, and
registers it in the user's Codex configuration as `gitbox`. The equivalent
manual registration is:

```sh
codex mcp add gitbox -- /absolute/path/to/gitbox mcp bridge /absolute/path/to/repos --profile context
```

Start a new Codex session or restart the current Codex client after setup. The
small STDIO bridge connects every session to one shared local daemon and starts
it when needed. Warm indexes, shard caches, metrics, memory, and filesystem
watchers are therefore reused across Codex sessions. MCP messages stay on
stdout; daemon logs are private files below the Gitbox cache directory. The
initialize, tool-catalog, resource-catalog, ping, and shutdown paths do not wait
behind a long retrieval in another session. If the shared daemon fails a bounded
health probe, the bridge starts an isolated direct server for that session; it
also exits without waiting on a blocked stdin copier when Codex disconnects.
Prompt lifecycle retrieval is scoped from the Codex working directory to one
configured repository. It uses only a small verified ready segment or a cited,
two-second bounded `git grep` fallback. Edit hooks return immediately and queue
incremental index work on the shared daemon instead of launching a cold build
in the hook process. `gitbox mcp hook <target>` is the command-hook adapter: it
reads one Codex hook event from stdin, connects to the same daemon with bounded
startup and response deadlines, emits only the documented Codex hook result
shape, and fails open when context is unavailable. The CLI, IDE extension, and desktop app share MCP configuration, as described in the
[official Codex MCP documentation](https://learn.chatgpt.com/docs/extend/mcp?surface=cli).

For configuration that travels with a trusted project, write the registration
to that project's `.codex/config.toml`:

```sh
gitbox mcp /path/to/repos --scope project --project /path/to/project
```

Gitbox preserves unrelated TOML and comments. Codex loads project-scoped MCP
configuration only for trusted projects. User scope remains the default.

Setup uses the compact `context` tool profile by default and also writes the
matching Codex `enabled_tools` allowlist. Choose `review`, `history`,
`architecture`, or `full` when a session needs a different surface:

```sh
gitbox mcp /path/to/repos --profile review --force
gitbox mcp /path/to/repos --profile full --force
```

Profiles affect tool discovery, not the shared daemon's index, so differently
profiled sessions reuse the same private cache and watcher state.

Use separate names for independent contexts:

```sh
gitbox mcp ~/work --name gitbox-work
gitbox mcp ~/personal --name gitbox-personal
codex mcp list
```

Setup is idempotent when the name, executable, and target already match. Gitbox
refuses to overwrite a different registration unless `--force` is supplied.
Remove a user registration with `codex mcp remove NAME`.

### Collections

For disjoint roots, aliases, tags, retrieval weights, path rules, or security
settings, create a collection:

```sh
mkdir -p ~/projects
gitbox mcp init ~/projects --root ~/work --root ~/shared-libraries
$EDITOR ~/projects/.gitbox-mcp.toml
gitbox mcp ~/projects
```

Relative roots resolve from the collection file. A representative file is:

```toml
version = 1
roots = ["../work", "../shared-libraries"]
exclude = ["**/generated/**", "**/coverage/**", "**/vendor/**"]
max_file_bytes = 2097152
max_index_files = 25000
max_index_bytes = 268435456
max_index_chunks = 250000
max_shard_files = 15000
max_shard_bytes = 134217728
max_shard_chunks = 125000
route_repositories = 4
max_loaded_shards = 4
freshness_interval_seconds = 5
include_linked_worktrees = true

[repositories."owner/backend"]
alias = "backend"
tags = ["product", "server"]
weight = 1.25

[artifacts."architecture-notes"]
path = "../project-notes"
tags = ["docs", "adr"]
weight = 1.1

[security]
redact_secrets = true
scan_prompt_injection = true
sensitive_path_fragments = ["production-secrets"]
```

See [`examples/gitbox-mcp.toml`](examples/gitbox-mcp.toml) for a complete
template. Artifact roots are local, non-Git sources for ADRs, issue exports,
design notes, and CI logs; they use the same confinement, binary, secret,
redaction, and prompt-injection rules as repositories. Include rules form an
allowlist when non-empty; exclude and sensitive rules always win. Retrieval
weights range from `0.1` to `10.0` and affect ranking only.

### Retrieval and code intelligence

The full profile exposes 41 tools. Thirty-seven are read-only or rebuild only
derived local caches; four explicit memory/context lifecycle tools mutate only
private local sidecars, never a repository:

- `get_context` assembles a token-budgeted evidence pack with excerpts,
  definitions, resolved dependencies, contracts, worktree state, citations,
  resource links, redaction counts, and trust labels. The approximate budget
  covers the complete serialized tool result at four bytes per token, including
  text, metadata, and resource links. A `budget_limited` flag reports omissions;
  persisted citations cover only the source lines actually delivered.
- `search_code` routes queries to full per-repository shards, then combines
  code-aware BM25 with a corpus-trained local distributional semantic model
  over structural chunks. The model learns term neighborhoods from indexed
  code, stores no source text, uses no model download or network, and supports
  `hybrid`, `lexical`, and `semantic` modes, repository/tag filters, a bounded
  `global` fallback, and inspectable learned expansions.
- `read_file`, `list_files`, and `get_repository_map` provide exact bounded
  source context and repository structure.
- `find_symbol` locates likely definitions, while `find_references` finds exact
  usage lines. `syntax_graph` and `find_implementations` expose Tree-sitter
  definitions, calls, imports, parents, and implementation edges for Rust,
  Python, JavaScript/TypeScript, Go, Java, C, and C++.
- `repository_graph` infers packages and dependencies from Cargo, npm, Python,
  Go, Maven, Gradle, .NET, Composer, and Ruby manifests plus common imports.
  `trace_dependency` traverses resolved local edges.
- `find_contract_consumers` connects OpenAPI operations, protobuf
  packages/services/messages/RPCs, GraphQL types, and JSON-schema identifiers
  to likely consumers.
- `impact_analysis` combines changed paths/symbols, inbound repository edges,
  cross-repository references, and likely tests. `changed_symbols` and
  `compare_refs` expose the underlying change evidence.
- `change_context` packages the commits, filtered diff, changed symbols,
  cross-repository impact, and likely tests between two locally available refs.
- `git_status`, `git_history`, `git_diff`, `git_show`, `git_blame`, and
  `search_history` provide bounded live and historical context without
  contacting remotes or running hooks, filesystem monitors, text converters,
  or external diff drivers. Collection include/exclude rules apply to Git paths
  too, and secret redaction covers commit authors, subjects, branches, and tags.
- `search_code_at_ref`, `repository_ownership`, `cochange_analysis`, and
  `recommend_tests` add historical source, contributor/hotspot, hidden-coupling,
  and non-executing test-impact evidence.
- `semantic_index` ingests and queries existing SCIP protobuf/JSON, LSIF JSON/JSONL,
  `compile_commands.json`, and rustdoc JSON without running an indexer.
  `engineering_artifacts` normalizes SARIF, JUnit, LCOV, CODEOWNERS, CycloneDX,
  SPDX, compiler diagnostics, lockfiles, and CI definitions into cited facts.
- `repository_versions` reports local heads, branches, tags, manifest versions,
  and linked worktrees. `version_impact` compares a locally available ref across
  repositories and projects changes through dependency edges without fetching.
- `get_context` returns a stable `context_id`; continuing it yields delta
  citations. `context_status` re-hashes citations, `close_context` removes the
  expiring local pack, and `lifecycle_context` supports Codex hooks and
  post-compaction rehydration.
- `remember_project_fact`, `forget_project_fact`, and `list_project_memory`
  manage user-authorized, cited local facts with expiry and moved-HEAD
  staleness. Likely secrets are rejected.
- `list_repositories`, `refresh_index`, `diagnostics`, `explain_retrieval`, and
  `observability` expose scope, routing, incremental refresh, cache, graph,
  security, aggregate latency, and shard health without recording source text.

Every tool publishes an input and output schema. Search and context results
include MCP resource links. Resources cover the collection catalog, repository
maps, inferred graph, index status, explicit memory, observability, a
self-contained private HTML dashboard, and bounded files. Five prompt workflows are
available: `understand_project`, `trace_feature`, `review_worktree`,
`prepare_context`, and `assess_change_impact`.

### Persistent indexing and freshness

RustV stores its compressed indexes below
`${XDG_CACHE_HOME:-~/.cache}/gitbox/mcp/rustv`. On the first run after upgrading, it can reuse matching per-file analyses from v10 Rust Gitbox caches. It preserves those upstream cache files. A bounded collection index supports
graphs and global fallback; adaptive retrieval builds fuller repository shards
only for likely-relevant projects and keeps a configurable LRU set warm. Later
requests reuse unchanged file analyses and rebuild only changed files. An
unchanged cache retains its bytes and modification time. Gitbox also publishes ready-to-query hot
segments for the collection and every built shard. A restarted daemon can serve
its protocol catalog immediately. Large global segments are loaded and
source-fingerprint validated only when a global or graph-heavy tool requests
them; the daemon does not eagerly inflate the collection cache after startup.
Builds verify that source fingerprints remain unchanged while files are being
analyzed. If edits race with a build, its result is rejected and can be retried
after the edits settle. File reuse and freshness checks include Unix inode and
change timestamps, or streamed content fingerprints on other platforms, so
same-size edits that preserve modification times still invalidate cached text.
After local edits, recursive filesystem notifications and the optional Codex
`PostToolUse` hook invalidate stale segments, coalesce bursts, and incrementally
rebuild repository shards plus collection-wide dependency context on a
background thread. Watch targets are reconciled when collection roots or linked
worktrees change. A periodic fallback fingerprint also runs outside the request
lock, so freshness checks do not stall Codex calls. This processing is strictly
local: it never runs `git fetch` or `git pull`. The shared daemon keeps protocol
catalog and shutdown paths lock-free while a tool is busy. Linked Git
worktrees are discovered by default, including Codex-created worktrees; disable
that only with `include_linked_worktrees = false`.

To keep very large collections responsive, the default index is capped at
25,000 files, 256 MiB of UTF-8 input, and 250,000 chunks. Gitbox distributes
each remaining budget as a rolling fair share across repositories, prioritizes
manifests and first-party source, and rolls unused capacity forward. This keeps
every repository represented instead of letting one large tree consume the
collection. `max_index_files`, `max_index_bytes`, and `max_index_chunks` can be
tuned in the collection file. `max_shard_*`, `route_repositories`, and
`max_loaded_shards` independently bound adaptive detail and resident memory;
status, routing traces, and diagnostics report active limits and omissions.

Gitbox sync also performs a best-effort incremental pre-index after a successful
non-dry-run sync. Operators can manage it directly:

```sh
gitbox mcp index /path/to/repos
gitbox mcp index /path/to/repos --force
gitbox mcp status /path/to/repos
gitbox mcp status /path/to/repos --json
gitbox mcp watch /path/to/repos --interval 5
gitbox mcp daemon-status /path/to/repos
gitbox mcp doctor /path/to/repos
gitbox mcp top /path/to/repos
gitbox mcp dashboard /path/to/repos
gitbox mcp dashboard /path/to/repos --html /tmp/gitbox-dashboard.html
gitbox mcp logs /path/to/repos --follow
```

The server emits MCP progress when a client supplies a progress token,
cooperatively honors cancellation between files, supports MCP logging levels,
bounds local Git subprocesses to 20 seconds, and notifies clients when resources
change. Logs never include tool arguments or source content and rotate at
10 MiB. Aggregate metrics are mode `0600` local JSON and contain counts and
latencies, not queries or code.

### Codex plugin

Gitbox can also be packaged as a personal Codex plugin containing the MCP
bridge, retrieval guidance skill, lifecycle hooks, and private dashboard
resource. Its `.mcp.json` invokes the installed absolute binary with
`mcp bridge <target> --profile context`.

The bundled hooks invoke the installed `gitbox mcp hook` command instead of
depending on an MCP connection during hook initialization. `SessionStart`
handles startup, resume, clear, and post-compaction rehydration;
`UserPromptSubmit` retrieves a small cited pack; and an asynchronous,
edit-related `PostToolUse` invalidates and queues incremental rebuilding of
derived indexes. There is deliberately no
`Stop` command, so Gitbox cannot hold session shutdown open. Prompt hooks route
at most one repository and use a two-second lexical fallback when no suitably
small verified shard is ready. Codex requires review of a new or changed plugin
hook hash; use `/hooks` once after installation. Hook errors never grant
permissions or block edits.
The plugin adds no HTTP transport, authentication flow, remote asset, or remote
code access.

### Retrieval evaluation

`gitbox mcp eval` measures hybrid, lexical, and offline-semantic recall at K,
MRR, nDCG, citation validity, deterministic tool-selection accuracy, adaptive
route recall, and cold/warm p50/p95/max latency against a project-owned JSON
corpus:

```sh
gitbox mcp eval /path/to/repos questions.json --limit 10
gitbox mcp eval . examples/mcp-retrieval-eval.json
```

Each item contains `query`, optional `repository`, `tags`, `expected_tool`, and
`expected_symbols`, plus one or more
expected `{ "repository": "...", "path": "..." }` objects. Extend
[`examples/mcp-retrieval-eval.json`](examples/mcp-retrieval-eval.json) with
project-specific architecture and debugging questions.

### Trust boundary

Files larger than 2 MiB by default, known binary formats, all source symlinks, and
likely secret paths such as `.env`, private keys, and credential files are
excluded. The limit is configurable up to 64 MiB. Likely credentials inside
otherwise-readable source, history, blame, and diffs are redacted. Directory
queries apply exclusions to individual files, including historical paths.
Read-only Git commands disable configured clean/process filters as well as
external diff, text conversion, hooks, and filesystem-monitor helpers. Retrieved
chunks and direct reads carry deterministic prompt-injection rule IDs when the
local heuristic finds high-confidence instruction attacks. Labels are advisory,
and all repository text remains untrusted data; the server sends that boundary
to Codex in its initialization instructions.

All repository and artifact access is local and read-only. Gitbox never fetches
a remote, executes repository code, follows source instructions, or sends code
to an external service. Explicit user-authorized project memory and expiring
session context metadata live in mode-`0600` private sidecars below the local
data directory. Derived file analyses, corpus-trained semantic neighborhoods,
and hot index segments live only in the private cache directory.

## Examples

GitHub:

```sh
export GITHUB_TOKEN=...
./build/gitbox ~/gitbox
```

List repositories without cloning:

```sh
export GITHUB_TOKEN=...
./build/gitbox list
./build/gitbox list --json
```

Stream sync events for GUI/front-end integrations:

```sh
./build/gitbox ~/gitbox --json --lfs
```

`sync --json` prints newline-delimited JSON events on stdout. Each line is a
complete JSON object, suitable for native GUI apps to consume as the process
runs:

```json
{"event":"source","source":"github"}
{"event":"repo","source":"github","repo":"owner/repo","status":"cloning","path":"/home/me/gitbox/owner/repo"}
{"event":"repo","source":"github","repo":"owner/repo","status":"cloned","path":"/home/me/gitbox/owner/repo"}
{"event":"repo","source":"github","repo":"owner/repo","status":"lfs_pulled","path":"/home/me/gitbox/owner/repo"}
{"event":"summary","cloned":1,"pulled":0,"up_to_date":0,"skipped":0,"failed":0}
```

Run preflight checks:

```sh
export GITHUB_TOKEN=...
./build/gitbox doctor
```

Use GitHub CLI's credential store instead of an exported token:

```sh
gh auth login
./build/gitbox list --token-command 'gh auth token'
```

Create a config:

```sh
./build/gitbox init
./build/gitbox config init
./build/gitbox config path
```

Gitea:

```sh
export GITEA_TOKEN=...
./build/gitbox ~/gitbox --provider gitea --api-url https://git.example.com
```

Sync all public repositories from an external Gitea/Forgejo server without a
token:

```sh
gitbox sync gitea --external --all \
  https://git.projectnightcrawler.dev ~/mirrors/projectnightcrawler
```

Or sync the public repositories owned by one user or organization:

```sh
gitbox sync gitea --external --owner OWNER \
  https://git.projectnightcrawler.dev ~/mirrors/projectnightcrawler-owner
```

The same explicit form supports GitHub and GitLab. Gitbox derives the correct
API base from the site URL (`api.github.com`, a GHES `/api/v3`, or a GitLab
`/api/v4`):

```sh
gitbox sync github --external --owner openai \
  https://github.com ~/mirrors/github-openai --token-env GITHUB_TOKEN

gitbox sync gitlab --external --owner gitlab-org \
  https://gitlab.com ~/mirrors/gitlab-org --token-env GITLAB_TOKEN
```

Tokens are optional for public GitHub/GitLab discovery but normally necessary
for useful rate limits and metadata enrichment. Gitbox rejects non-public API
records even when a token can see them, does not attach the API token to Git
clone requests, and accepts pagination continuations only from the configured
API origin. Pagination counts all API records before public-only filtering, so
a private-only page does not hide public repositories on later pages. Account
and external discovery reject repeated pages and verify unique repository
counts against every reported total before allowing sync or pruning.
The conventional `GITHUB_TOKEN` and `GITLAB_TOKEN` variables are
inherited automatically only for `github.com` and `gitlab.com`. A self-hosted
external site receives no token unless the command explicitly names
`--token-env` or `--token-command`. External Gitea discovery remains anonymous.

External repositories use HTTP(S) clone URLs and are stored under their full
namespace, for example `<destination>/<group>/<subgroup>/<repository>`. Run the
same command again to discover and clone newly published repositories and to
fetch existing checkouts. A clean
branch that is behind its upstream is fast-forwarded; dirty, ahead, diverged,
detached, and non-Git paths are reported and left untouched. Archived
repositories remain excluded unless `--include-archived` is supplied.

Large public instances may expose tens of thousands or millions of
repositories. Gitbox follows GitHub `since` links and GitLab keyset links
instead of truncating discovery at search/offset limits, prints discovery
progress, and rejects repeated or cross-origin cursors. Discovery is bounded at
100,000 pages (up to roughly ten million records at 100 per page); crossing the
limit fails the command instead of returning a partial dataset. In particular,
an all-public `github.com` crawl is beyond the practical scope of this release;
use `--owner` there. Gitbox currently completes discovery before repository
processing, so `Ctrl-C` during discovery restarts API enumeration. Once
repository processing begins, rerunning safely fetches existing checkouts and
resumes verified exports. With `--delete-after-export`, Gitbox recognizes
verified exports whose checkout was already deleted, probes their current
default-branch revisions in bounded parallel batches, and skips cloning only
when the advertised remote commit and every requested output still match.

External HTTPS transport errors are retried only when they look transient.
Certificate-validation failures end the operation.
The fallback disables credential helpers and prompting, forces TLS
verification, limits Git to HTTP(S) remote protocols, and is
stopped after 15 minutes. An HTTPS API cannot downgrade cloning to HTTP, and
non-HTTP(S) clone URLs from external APIs are rejected. Repositories
using Git's SHA-256 object format can be mirrored by the bundled SDK Git,
but the current archive/Parquet exporters require SHA-1-format repositories and
report those repositories as unsupported instead of producing a partial export.

Use a separate invocation and destination for each anonymous external source.
Named configuration sources, described below, use authenticated account
discovery and are stored below one shared destination:

```sh
gitbox sync gitea --external --all https://git.one.example ~/mirrors/gitea-one
gitbox sync gitea --external --all https://git.two.example ~/mirrors/gitea-two
```

### Source archives and Parquet datasets

Create a `.tar.zst` source snapshot for every successfully synced repository:

```sh
gitbox sync gitea --external --owner OWNER \
  https://git.example.com ~/mirrors/example --archive
```

Create both source archives and Parquet training records while filtering heavy
non-code artifacts:

```sh
gitbox sync gitea --external --owner OWNER \
  https://git.example.com ~/mirrors/example \
  --archive --parquet --compress
```

Create compressed Parquet records and remove each cloned checkout as soon as
its record has been written and verified:

```sh
gitbox sync gitea --external --all \
  https://git.example.com ~/datasets/example \
  --parquet --compress --delete-after-export
```

Combine those records into dataset-friendly shards as well:

```sh
gitbox sync gitea --external --all \
  https://git.example.com ~/datasets/example \
  --parquet --parquet-shard --compress --extract-documents --extract-binaries \
  --delete-after-export
```

`--parquet-shard` uses the compressed sizes of loose repository records to
target 512 MiB parts. The final part can be smaller, and a repository whose
record exceeds the target is placed in its own part:

```text
<destination>/.gitbox/parquet-shards/part-00000.parquet
<destination>/.gitbox/parquet-shards/part-00001.parquet
```

After a part and its checksum manifest are durably written and verified, the
corresponding loose per-repository Parquet files are removed. Existing loose
files from earlier runs are consumed automatically. Interrupted runs leave
verified inputs recoverable, and startup completes or rolls back any unfinished
rewrite transaction before loading the shard index.

The active dataset contains one row per logical repository identity
`{source, provider, source_name, repo_path}`. If the remote default-branch
commit or effective export policy changes, Gitbox writes the new row and
copy-on-write rewrites only affected parts, physically retiring every older
active row for that repository. It never edits a checksum-verified part in
place. A commit with only mutable provider metadata changes (for example a new
star count) keeps its already verified row and export-time metadata snapshot.
Repositories that become archived, are reported empty, or no longer satisfy
the current metadata filters have both stale loose rows and active shard rows
removed; include/exclude owner/repository patterns only scope an operation and
do not delete rows outside that scope.
Point dataset readers at `<destination>/.gitbox/parquet-shards/*.parquet`; do
not glob/read the directory while Gitbox is publishing a rewrite. The shard
directory is a sibling of the loose `parquet` tree so an owner named `shards`
cannot collide with dataset output.

`--delete-after-export` requires `--archive`, `--parquet`, or both. If both are
requested, both must pass a size and SHA-1 integrity check before the checkout
is removed. Gitbox also rechecks the checkout's origin, committed `HEAD`, and
working tree immediately before cleanup. A modified, untracked, or ignored
file, a missing/corrupt export, an empty repository, or any export failure
causes the checkout to be retained. Cleanup also retains stashes, linked
worktrees, in-progress Git operations, detached checkouts, and additional local
refs such as notes. Local branch and tag commits must be reachable from a
locally recorded remote-tracking tip. This is an offline, conservative check;
tag-only histories without a remote-tracking branch also retain the checkout.
The same checks apply to the `--dry-run` precheck. `--dry-run` only reports the planned
deletion. This option cannot be combined with `--lfs`, because committed-tree
exports contain LFS pointer files rather than hydrated LFS objects.

On a resumed external-forge run, Gitbox checks for a compatible loose export,
filtered receipt, or verified shard before doing any network clone. It processes candidates in
small bounded batches, verifies local outputs first, and then performs the
lightweight smart-HTTP remote `HEAD` checks with up to eight probes in parallel.
Each check reads the Git server's current default ref atomically, so a default
branch rename after repository discovery cannot reuse the old branch by
mistake. This keeps progress visible on very large resumes and makes the remote
revision check fresh when Gitbox decides whether to skip a clone. The checkout
is skipped only when the remote commit exactly matches fully digest-verified
exports for every requested output. Changed commits, export flags/tool
profiles, source identity, missing manifests, corrupt files, or probe failures
fall back to normal cloning and export. Changes only to mutable provider
metadata, such as star or issue counts, do not clone the same commit again; the
existing row keeps the provider API JSON captured when it was exported. The
shortcut is disabled when `--backup-remote-template` is requested because the
checkout is still needed for the backup push.

The export preserves the committed `HEAD`, not Git history. Peak usage still
includes one full checkout plus its output artifact, but completed checkouts do
not accumulate.

Outputs are kept outside repository checkouts:

```text
<destination>/.gitbox/archives/<owner>/<repo>.tar.zst
<destination>/.gitbox/parquet/<owner>/<repo>.parquet
```

Archives contain the committed `HEAD` tree, not `.git`, untracked files, local
changes, credentials, or remote configuration. Git LFS entries are archived
from the commit, so they remain LFS pointer files even when `--lfs` has populated
the checkout.

Each Parquet file contains one repository snapshot row. Its columns include
schema/source/provider identifiers, repository path and ID, the exact commit,
sensitive-key-filtered provider API metadata, file/exclusion counts, and a
nested `files` list with path, UTF-8 content, SHA-1 content ID, size, heuristic
language label, and vendor/generated flags. Parquet uses internal Zstandard
compression. This per-repository layout is inspired by The Stack v3 but is not
The Stack's scalable shard, license, or PII-processing pipeline.

### Research dataset selection

Provider metadata filters run before cloning:

```sh
gitbox sync github --external --owner openai \
  https://github.com ~/datasets/openai \
  --fork false --min-stars 25 \
  --language rust --language python \
  --license apache-2.0 --license mit \
  --parquet --parquet-shard --compress --delete-after-export
```

Filter classes are ANDed. Repeated language values are ORed with one another,
as are repeated license values. Comparisons are case-insensitive. `--fork
false` keeps source repositories and `--fork true` keeps forks. Star thresholds
are inclusive. `--min-contributors` uses the provider's default-branch commit
contributor count; it is intentionally unsupported for Gitea because its public
API exposes collaborators (permissions), not a reliable contributor endpoint.
If a requested provider field is unavailable, Gitbox fails closed with a clear
error instead of treating unknown metadata as zero or false.

Content policies run after Gitbox has assembled the exact retained Parquet
texts, including converted documents and bounded binary synopses:

```sh
gitbox sync gitea --external --all \
  https://git.projectnightcrawler.dev ~/datasets/projectnightcrawler \
  --parquet --parquet-shard --compress \
  --extract-documents --extract-binaries \
  --filter-dangerous-repos --skip-bytes-less-than 4096 \
  --delete-after-export
```

`--skip-bytes-less-than N` excludes a snapshot only when the sum of UTF-8 bytes
actually stored in `files.content` is strictly less than `N`; a row with exactly
`N` bytes remains. Paths, API JSON, Parquet overhead, excluded source blobs,
and original binary sizes are not counted. Extracted document text and binary
synopsis text are counted because they become training tokens.

`--filter-dangerous-repos` applies a deterministic versioned heuristic to the
same retained text. It looks for high-confidence instruction hierarchy
overrides, prompt disclosure, tool/safety bypass, secret collection plus
outbound disclosure, destructive commands, and concealment/persistence. An
`AGENTS.md`, `CLAUDE.md`, or similar file is not rejected merely because it
exists. Status and receipts contain sanitized paths and stable rule IDs, never
the matched instruction text. Dangerous-content filtering takes precedence
when a snapshot is also below the byte threshold.

This scanner is dataset hygiene, not a security boundary, malware detector, or
proof that a repository is safe for model training. Pattern-based defenses can
be bypassed by encoding, paraphrase, or novel attacks. Gitbox never executes an
agent-instruction file during scanning; nevertheless, document converters
still parse untrusted input and must be kept patched.

A filtered snapshot produces no Parquet row. Gitbox writes a self-digested,
durable receipt under `.gitbox/parquet-filtered/<owner>/<repo>.json` containing
the source/repository identity, commit, effective versioned policy, retained
byte count, and normalized reason. When a repository was present in an older
shard, that row is physically retired before the receipt can authorize checkout
deletion or resume. An interrupted rerun can verify the receipt and remote HEAD
without recloning the filtered snapshot. A later commit or policy change is
evaluated again.

When several repositories share a part, Gitbox batches their exclusions into a
single rewrite. For filtered snapshots the CLI stages private receipts, checks
the replacement index and emits `filtered_finalized` after retirement succeeds.
Requested checkout cleanup waits for this verification. `--dry-run` reports
selection exclusions without rewriting the shard.

`--extract-documents` is an explicit, Parquet-only opt-in for repositories that
contain books, manuals, and other document-heavy material. It converts text
from PDF; DOC/DOCX; ODT; RTF; and EPUB/MOBI/AZW/AZW3/FB2/CHM files and stores
the extracted UTF-8 text in the normal nested `files` records. Extraction reads
the blob committed at `HEAD`, not a potentially modified working-tree file.
Ordinary UTF-8 sources such as README, LICENSE, and Markdown files keep their
existing behavior regardless of this option. Add the option to a Parquet sync:

```sh
gitbox sync gitea --external --all \
  https://git.projectnightcrawler.dev/ /home/kal/gitea.com/ \
  --parquet --parquet-shard --compress --extract-documents --extract-binaries \
  --delete-after-export
```

The full SDK runs document parsers inside a resource-limited sandbox. It includes Poppler for PDF, LibreOffice for office documents and Calibre for ebooks. Missing tools,
Git LFS pointers, malformed or encrypted documents, empty/scanned-image-only
results, parser failures, and oversized inputs are soft exclusions: the
repository export continues and the status reports converted-document and
document-failure counts grouped by reason. Gitbox also prints the available
PDF, office, and ebook converter families once at the start of each source.
There is no OCR, spreadsheet, or presentation extraction.

`--extract-binaries` is a separate Parquet-only opt-in for high-value binary
files whose formats are unknown or do not have a document converter, including
extensionless project artifacts and extensions such as `.blf`. Every retained
artifact gets metadata and hashes plus offset-tagged printable ASCII and UTF-16
strings. Zero-filled files and sufficiently sparse files get an exact,
reconstructable zero-fill/nonzero-byte map; denser files get a bounded
representative hexdump instead. Gitbox does not Base64-encode the binary. This
recovers identifiers, labels, paths, protocol fields, deliberately placed
bytes, and other useful tokens without letting one large blob dominate a
repository record.

Ordinary valid UTF-8 content is still stored exactly, so README, LICENSE,
Markdown, and other source text are not replaced by binary summaries. With
`--compress`, known low-value media, archives, fonts, model/array payloads, and
build/vendor/cache content remain excluded even when binary extraction is
enabled. Executable/object and database files remain eligible because their
strings and structure can be useful; all retained dense binaries are still
bounded. The option targets potentially informative unknown or domain-specific
formats rather than indiscriminately retaining every binary.
Without `--compress`, binary extraction considers all otherwise eligible
binary paths, including media and archive payloads, subject to the same bounds.

Each binary input is limited to 64 MiB and each synopsis to 1 MiB. Per
repository, Gitbox considers at most 1,024 binaries and 512 MiB of binary input,
stores at most 32 MiB of binary synopsis text, and always processes binary
summaries after ordinary text and converted documents.

Each document is limited to 64 MiB of input, 32 MiB of extracted text, and 120
seconds of conversion. Document conversion is capped at five minutes total per
repository, and the existing 256 MiB repository text budget still applies.
Converters run without network or home-directory access and with process,
memory, file, and workspace limits. Document parsers still process untrusted
bytes and can have security defects, so keep the tools patched and enable this
option only when that risk is acceptable.

`--compress` is deliberately lossy and only changes export output. It never
deletes files from a checkout. By default it omits known images/media,
archives, fonts, compiled binaries, databases/models, build/vendor/cache trees,
generated or minified artifacts, large blobs, and low-value binary content.
Recognized documents remain eligible for conversion with
`--extract-documents`; `--extract-binaries` selectively restores bounded
synopses for eligible executable/object, database, unknown, and domain-specific
artifacts while continuing to omit the low-value extension groups described
above. Without those opt-ins, Parquet excludes non-UTF-8/binary content and
files larger than 5 MiB. At most 256 MiB of source text is stored
per repository. With extraction enabled, exact UTF-8 text is considered first,
converted documents second, and binary synopses last, with lexical path order
inside each group; anything beyond the limits is counted as excluded. Hidden
sidecar manifests record the commit and export
profile, including document-extraction capabilities, tool versions, and binary
synopsis mode, so incompatible exports are not reused. `--compress` requires
`--archive`, `--parquet`, or both;
`--extract-documents` and `--extract-binaries` require `--parquet`.

Gitbox filters sensitive-looking keys from copied API metadata. The optional
dangerous-instruction heuristic is narrow: it does not remove personal data,
ordinary embedded secrets, malware, copyrighted material, or text whose license
is incompatible with a planned use. `--license` selects provider-declared SPDX
metadata; it is not a legal compatibility analysis. Review repository
permissions and licenses before using the Parquet output as training data.
Committed `.env` files, private keys, and other textual secrets can still be
included; Gitbox does not claim to sanitize repository content.

GitLab:

```sh
export GITLAB_TOKEN=...
./build/gitbox ~/gitbox --provider gitlab
```

Self-hosted GitLab:

```sh
export GITLAB_TOKEN=...
./build/gitbox ~/gitbox --provider gitlab --api-url https://gitlab.example.com/api/v4
```

Multiple sources:

```ini
# gitbox.conf
[source github-personal]
provider = github
token_env = GITHUB_TOKEN

[source codeberg]
provider = gitea
api_url = https://codeberg.org
token_env = CODEBERG_TOKEN
https = true
archive = true
parquet = true
parquet_shard = true
compress = true
extract_documents = true
extract_binaries = true
filter_dangerous_repos = true
skip_bytes_less_than = 4096
fork = false
min_stars = 2
language = rust
language = python
license = mit
license = apache-2.0
delete_after_export = true

[source work-gitlab]
provider = gitlab
api_url = https://gitlab.example.com/api/v4
token_env = GITLAB_TOKEN
include_archived = true
```

```sh
./build/gitbox ~/gitbox --config gitbox.conf
./build/gitbox list --config gitbox.conf
./build/gitbox doctor --config gitbox.conf
```

Filters can be passed on the command line or stored in config files:

```sh
./build/gitbox list --include-owner openai --exclude-repo '*archive'
./build/gitbox ~/gitbox --include-repo 'tool-*'
./build/gitbox ~/gitbox --lfs
```

```ini
[source github-personal]
provider = github
token_env = GITHUB_TOKEN
include_owner = my-user
exclude_repo = scratch*
lfs = true
# token_command = gh auth token
```

Git LFS:

```sh
gitbox ~/gitbox --lfs
```

When `--lfs` or `lfs = true` is set, Gitbox uses the bundled Git LFS client to hydrate files after cloning or updating. Committed-tree archive and dataset exports read the original pointer blobs.

Backup destinations:

```sh
gitbox ~/gitbox --backup-remote-template 'git@gitlab.com:backup/{repo}.git'
gitbox ~/gitbox --backup-remote-template 'ssh://git.example/{full_name}.git'
```

The destination repository must already exist unless your GitLab/Gitea server
auto-creates repositories on push. Gitbox pushes with `git push --mirror`.

Credential store:

```sh
gitbox credential store github
gitbox credential get github
gitbox credential list
gitbox credential delete github
gitbox credential import
```

Gitbox saves encrypted entries next to the selected config and stores the generated master key in the SDK's per-user data directory. Back up both locations together. Use a named credential as a token source with the following setting.

```ini
token_command = gitbox credential get github.token
```

`credential import` reads nonempty `GITHUB_TOKEN`, `GITLAB_TOKEN` and `GITEA_TOKEN` variables supplied to that process. For GitHub CLI, pipe the selected token into `gitbox credential import --github-token-stdin`. Use `--ssh-key FILE` for individual SSH key files. To migrate the Rust version's encrypted vault, run `gitbox credential import --legacy --config FILE` and supply the matching master key on standard input.

Background sync service:

```sh
gitbox service install ~/gitbox --lfs
gitbox service status
gitbox service remove
```

On Linux the SDK timer runs the first sync after one minute and schedules subsequent runs every five minutes. The worker can run while the control panel is closed. Installation records the executable, working directory and argument vector. Installation also registers an XDG desktop autostart entry that resumes the saved schedule at login. On a headless host, a boot or login launcher can run `gitbox service start`. Uninstalling removes the registration.

Pruning is report-only unless explicitly confirmed:

```sh
./build/gitbox ~/gitbox --prune-local
./build/gitbox ~/gitbox --prune-local --confirm-prune
./build/gitbox ~/gitbox --prune-local --confirm-prune --dry-run
```

If neither `--config` nor `--no-default-config` is passed and the OS-default
config exists, `gitbox` uses it automatically. The default config path is:

- Linux and other Unix: `$XDG_CONFIG_HOME/gitbox/config`, or
  `~/.config/gitbox/config` when `XDG_CONFIG_HOME` is unset
- macOS: `~/Library/Application Support/gitbox/config`
- Windows: `%APPDATA%\gitbox\config`

When a config file is used, repositories are stored under the source name first,
for example `~/gitbox/github-personal/owner/repo`. This avoids collisions
between hosts that have the same `owner/repo` path.

## Rust crate integration

Rust applications can continue to depend on this repository’s `gitbox` crate. It exposes `archive`, `parquet_export`, `research`, `filter_receipt` and `parquet_shard`. The adapter embeds a RustV worker for application operations. The Rust API keeps its receipt implementation and shares the SDK’s shard transaction code. Building the adapter requires Cargo and the full SDK. [Consumer build options](src/rustv/compat/README.md)

The RustV CLI parses Git advertisements, decodes training text and writes and verifies canonical v1 receipts. The SDK precompiles RustV code for research classification, binary summaries and checkout discovery. Rust provides the shard transactions, guarded checkout quarantine and Arrow/Parquet encoding.

```rust
use gitbox::parquet_export::{
    ParquetMetadata, ParquetOptions, ParquetWriteOutcome,
    write_parquet_with_options,
};
use gitbox::research::ResearchPolicy;
use std::path::Path;

let outcome = write_parquet_with_options(
    Path::new("/mirrors/acme/project"),
    Path::new("/dataset/loose/acme/project.parquet"),
    ParquetMetadata {
        source: "https://git.example.com",
        provider: "gitea",
        source_name: "public",
        repo_path: "acme/project",
        api_metadata_json: r#"{"id": 42}"#,
    },
    ParquetOptions {
        compress: true,
        extract_documents: false,
        extract_binaries: true,
        research_policy: ResearchPolicy {
            minimum_retained_bytes: 4096,
            filter_dangerous_repositories: true,
        },
    },
)?;

match outcome {
    ParquetWriteOutcome::Written(stats) => println!("{} bytes", stats.bytes),
    ParquetWriteOutcome::Filtered(filtered) => println!("{:?}", filtered.reason),
}
# Ok::<(), String>(())
```

The complete executable example is [examples/research_export.rs](examples/research_export.rs):

```sh
cargo run --example research_export -- /path/to/checkout /tmp/repository.parquet
```

`parquet_shard::shard_parquet_directory` combines loose outputs and supersedes
older logical rows. `parquet_shard::retire_repository_rows` removes rows for a
filtered snapshot through the same copy-on-write transaction. Receipt helpers
provide strict identity verification and atomic publication. Lower-level APIs
return `Result<_, String>` so callers can retain a checkout whenever an export,
verification, or retirement step fails. `gitbox::cli_main()` remains available
for embedding the command-line application itself.

The library is GPL-3.0-only, the same as the executable. Applications
distributing a combined work must satisfy the license's requirements.

## Project layout

- `src/rustv/main.rv`, `cli.rv`, `discovery.rv` and `sync.rv` implement the CLI, forge discovery and synchronization.
- `src/rustv/mcp_index*.rv` build the persistent index. The other `mcp_*.rv` modules implement ranking, context, history, project memory, transport and the MCP tools.
- `src/rustv/archive.rv`, `dataset.rv`, `research.rv` and `shards.rv` implement the export and research APIs. `filtered_receipt.rv` and `retirement.rv` coordinate receipt verification and removal of superseded rows.
- `src/rustv/storage` mirrors the Gitbox package compiled into the RustV SDK. Its RustV modules and `src/rustv/training_text.rv` are included in `make check-sdk`.
- `src/rustv/compat` provides the Rust library bindings. The native research exporter is in `examples/research_export.rv`.

## Native GUI

Build `gitbox-gtk` and place it beside the matching CLI. It opens the Gitbox controls on an SDK-owned display and exposes the tray on the session's private D-Bus. Run `./build/gitbox-gtk --session ./gitbox-display` to print the local viewer endpoint. Closing the main window returns to the tray. [Desktop controls and connection instructions](gui/linux/README.md)

## License and donations

`gitbox` is licensed under GPL-3.0-only. Donations are compatible with GPL
distribution as long as they are optional and do not add extra restrictions or
remove the recipient's GPL rights.

```sh
GITBOX_DONATE_URL=https://example.com/support ./build/gitbox donate
```

The `donate` command is informational only. It does not unlock features.

For private repositories, API access and clone access are separate concerns. The
token lets `gitbox` list repositories. For account SSH, select an SSH agent or set `RUSTV_SSH_IDENTITY_FILE` to an owner-only key. Set `RUSTV_SSH_KNOWN_HOSTS` to select a trusted hosts file. For private HTTPS, use an origin-scoped SDK vault credential.

Existing repositories are skipped when they need human judgment:

- uncommitted changes
- detached `HEAD`
- current branch has no upstream
- current branch is ahead of its upstream
- current branch has diverged from its upstream

# gitbox

`gitbox` is a Rust CLI and library for mirroring repositories and turning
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

Gitbox requires a current Rust toolchain plus `git` and `curl` at runtime.
Build and install the CLI from this checkout with:

```sh
cargo test --all-targets
cargo install --path . --locked --force
gitbox --help
```

The archive and ordinary Parquet exporters are built into Gitbox. Optional
document conversion additionally requires Bubblewrap, `prlimit`, Poppler,
LibreOffice, and/or Calibre as described below. `git-lfs` is required only with
`--lfs`.

## Current scope

- Keeps provider and most Git operations lightweight by using the host `curl`
  and `git` commands; credential storage uses encrypted Rust and OS-keyring
  support.
- Uses the host `curl` command to call provider APIs.
- Uses an embedded libgit2/OpenSSL transport for anonymous external HTTPS
  clones and fetches, while other Git operations use the host `git` command.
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
- Retries transient HTTPS clone/fetch transport failures without disabling TLS
  verification, uses a bounded anonymous system-Git fallback with visible
  progress, and skips Gitea/GitLab repositories explicitly reported as empty.

## Usage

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

## Examples

GitHub:

```sh
export GITHUB_TOKEN=...
cargo run -- ~/gitbox
```

List repositories without cloning:

```sh
export GITHUB_TOKEN=...
cargo run -- list
cargo run -- list --json
```

Stream sync events for GUI/front-end integrations:

```sh
cargo run -- ~/gitbox --json --lfs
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
cargo run -- doctor
```

Use GitHub CLI's credential store instead of an exported token:

```sh
gh auth login
cargo run -- list --token-command 'gh auth token'
```

Create a config:

```sh
cargo run -- init
cargo run -- config init
cargo run -- config path
```

Gitea:

```sh
export GITEA_TOKEN=...
cargo run -- ~/gitbox --provider gitea --api-url https://git.example.com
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
API origin. The conventional `GITHUB_TOKEN` and `GITLAB_TOKEN` variables are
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

External HTTPS transport errors are retried only when they look transient;
certificate-validation failures are not retried through a different client.
The fallback disables credential helpers and prompting, forces TLS
verification, limits Git to HTTP(S) remote protocols, prints progress, and is
stopped after 15 minutes. An HTTPS API cannot downgrade cloning to HTTP, and
non-HTTP(S) clone URLs from external APIs are rejected. Repositories
using Git's SHA-256 object format can be mirrored by a compatible system Git,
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
causes the checkout to be retained. `--dry-run` only reports the planned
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

Document conversion uses sandboxed external parsers. `bwrap` (Bubblewrap) and
`prlimit` are required for every conversion; PDF extraction additionally needs
`pdftotext` from Poppler, DOC/DOCX/ODT/RTF extraction needs `libreoffice` or
`soffice`, and ebook extraction needs Calibre's `ebook-convert`. Missing tools,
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
cargo run -- ~/gitbox --provider gitlab
```

Self-hosted GitLab:

```sh
export GITLAB_TOKEN=...
cargo run -- ~/gitbox --provider gitlab --api-url https://gitlab.example.com/api/v4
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
cargo run -- ~/gitbox --config gitbox.conf
cargo run -- list --config gitbox.conf
cargo run -- doctor --config gitbox.conf
```

Filters can be passed on the command line or stored in config files:

```sh
cargo run -- list --include-owner openai --exclude-repo '*archive'
cargo run -- ~/gitbox --include-repo 'tool-*'
cargo run -- ~/gitbox --lfs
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

When `--lfs` or `lfs = true` is set, Gitbox requires `git-lfs` and runs
`git lfs pull` after cloning or updating each repository. Without this option,
LFS files follow your normal Git LFS smudge settings.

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

Credentials are stored in an encrypted file next to the Gitbox config. The
encryption key is generated by Gitbox and stored in the OS keychain. To remove a
dependency on `gh`, configure:

```ini
token_command = gitbox credential get github
```

`credential import` detects:

- `GITHUB_TOKEN`, `GITLAB_TOKEN`, and `GITEA_TOKEN`
- `gh auth token`, when `gh` is available
- common SSH keypairs from `~/.ssh`

Imported names are grouped by account-style prefixes, for example
`github.token`, `github.ssh.id_ed25519.private`, and
`github.ssh.id_ed25519.public`.

Background sync service:

```sh
gitbox service install ~/gitbox --lfs
gitbox service status
gitbox service remove
```

On Linux this installs a user `systemd` timer named `gitbox-sync.timer` that
runs every 5 minutes even when the GTK control panel is closed.

Pruning is report-only unless explicitly confirmed:

```sh
cargo run -- ~/gitbox --prune-local
cargo run -- ~/gitbox --prune-local --confirm-prune
cargo run -- ~/gitbox --prune-local --confirm-prune --dry-run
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

The binary is a thin adapter over the `gitbox` library crate. Applications can
create deterministic archives, policy-aware per-repository Parquet rows,
filtered receipts, and current-row shards without spawning the CLI. The main
export types are under `gitbox::archive`, `gitbox::parquet_export`,
`gitbox::research`, `gitbox::filter_receipt`, and `gitbox::parquet_shard`.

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

- `src/app.rs`: provider discovery, CLI/config parsing, sync/resume orchestration,
  cleanup, and reporting.
- `src/archive.rs`: deterministic committed-tree `.tar.zst` snapshots.
- `src/parquet_export.rs`: retained-text assembly, document/binary extraction,
  Arrow schema, and atomic per-repository writes.
- `src/research.rs`: versioned retained-byte and dangerous-instruction policy.
- `src/filter_receipt.rs`: durable proof for intentionally excluded snapshots.
- `src/parquet_shard.rs`: checksum index, sharding, logical-row replacement,
  and crash recovery.
- `src/lib.rs`: documented reusable API surface; `src/main.rs` is intentionally
  only the binary adapter.

## Native GUI

The first native shell lives in `gui/linux`. It is a GTK4 app that runs the
installed `gitbox` CLI and streams `sync --json` events into a native window:

```sh
meson setup builddir gui/linux
meson compile -C builddir
./builddir/gitbox-gtk
```

The Linux app includes a generated Gitbox icon and registers a StatusNotifier
tray/status item when the desktop supports it. The main window hides on close
and can be reopened from the tray icon.

## License and donations

`gitbox` is licensed under GPL-3.0-only. Donations are compatible with GPL
distribution as long as they are optional and do not add extra restrictions or
remove the recipient's GPL rights.

```sh
GITBOX_DONATE_URL=https://example.com/support cargo run -- donate
```

The `donate` command is informational only. It does not unlock features.

For private repositories, API access and clone access are separate concerns. The
token lets `gitbox` list repositories. Cloning still depends on your Git setup:
SSH keys for the default SSH mode, or Git credential configuration when using
`--https`.

Existing repositories are skipped when they need human judgment:

- uncommitted changes
- detached `HEAD`
- current branch has no upstream
- current branch is ahead of its upstream
- current branch has diverged from its upstream

# ocifs — command-line interface

The `ocifs` command-line interface lives in its own leaf Go module
(`github.com/greatliontech/ocifs/cmd/ocifs`) and exposes the full
`ocifs` (`api.md`) and `ocifs/mount` library surfaces as a standalone
operator tool without imposing CLI or flag-parsing dependencies on
library importers. The CLI is a consumer of the library surface and
adds only command-line argument resolution, persistent per-user store
location defaults, stream routing, human and JSON presentation, and
deterministic process exit status.

## Store resolution, streams, and exit status

**REQ-cli-store-dir** (behavior): Store-backed commands MUST resolve
the store root directory (`api.md` REQ-api-construction) by strict
precedence — an explicit `-w` or `--workdir` flag first, the
`OCIFS_WORKDIR` environment variable second, and a per-user persistent
application-data directory third (`<XDG_DATA_HOME>/ocifs` when
`XDG_DATA_HOME` is non-empty and absolute, otherwise
`<HOME>/.local/share/ocifs` when `HOME` (or the user's home-directory
entry) is non-empty and absolute on Linux, FreeBSD, and other Unix
systems; `<HOME>/Library/Application Support/ocifs` when `HOME` (or
the user's home-directory entry) is non-empty and absolute on macOS;
`<LOCALAPPDATA>\ocifs` when `LOCALAPPDATA` is non-empty and absolute,
otherwise `<USERPROFILE>\AppData\Local\ocifs` when `USERPROFILE` (or
the user's home-directory entry) is non-empty and absolute on Windows)
— treating an empty `OCIFS_WORKDIR` environment variable as unset while
rejecting an empty `--workdir` flag or any whitespace-only `--workdir`
or `OCIFS_WORKDIR` value as a usage error, and failing closed as an
operational error rather than falling back to a shared temporary
directory when no absolute per-user home or data directory can be
determined, while commands that do not require local store state —
help, version, shell completion script generation and dynamic
completion probes when no initialized store exists on disk, offline
layout verification, containerless image building without `--load`,
local layout- or archive-sourced registry pushes, remote tag
enumeration, and remote signature-carrier discovery — execute
statelessly without opening or initializing a store on disk.

**REQ-cli-streams-and-exit** (behavior): The CLI MUST route primary
command outputs — digests, filesystem paths, tables, structured
`--json` documents (pretty-printed with non-null array fields), help
text, version lines, shell completion scripts, and streamed
standard-output archive bytes — exclusively to standard output, while
routing error diagnostics and non-fatal rejected-carrier or
busy-unmount retry warnings exclusively to standard error and
sanitizing non-printable or control runes in human-readable tabular
cells so output cannot forge columns or inject terminal control
sequences, and exit with status `0` on success (including no-argument
help, `-h` or `--help`, `version` or `--version`, `completion`, and
clean signal-triggered unmount), `2` on any CLI usage,
unknown-command, flag, argument, or build-spec schema validation
failure, and `1` on any operational, store, filesystem, integrity, or
remote registry failure.

## Store lifecycle and inspection

**REQ-cli-acquire** (behavior): The CLI MUST expose image acquisition
(`pull`) and metadata-only resolution (`resolve`) over the store with
ambient credential resolution enabled (`api.md` REQ-api-keychain,
REQ-api-acquire, REQ-api-resolve), accepting optional pull-policy
overrides (`if-not-present`, `always`, `never`) and, on `pull`, an
optional `<os>/<arch>[/<variant>]` target platform (`store.md`
REQ-store-platform-strict), emitting the materialized platform-child
manifest digest for `pull` (`store.md`
REQ-store-platform-serves-child) or, for `resolve`, recording the
admitted reference-cache row for the top-level artifact while
materializing no child manifests, configuration, or layer blobs and
emitting the resolved top-level digest in line-oriented text or the
reference, top-level digest, media type, index flag, and sorted
per-platform manifest descriptors in structured `--json` form.

**REQ-cli-transfer** (behavior): The CLI MUST expose symmetric local
image ingestion (`load`) and layout export (`save`) (`api.md`
REQ-api-load, REQ-api-layout): `load` ingests an on-disk OCI image
layout directory, an OCI image layout tar, gzipped-tar, or
zstd-compressed tar archive, or a `docker save` archive into the
store's local-image namespace and prints its acquirable `ocifs.local`
reference (or `--json` digest, local reference, and platform list),
while `save` exports a stored image or multi-platform index — preserving
all child platforms when addressed by bare `sha256:<hex>` digest or
`ocifs.local` digest reference without `--platform`, or selecting and
wrapping a single materialized platform image otherwise — either
atomically into a new verified OCI image layout directory (refusing `-`
and pre-existing destination paths) or, with `--archive` and optional
`--compression` (`gzip` by default, `zstd`, or `none`, rejecting
`--compression` without `--archive`), as a deterministic OCI image
layout tar archive streamed to `-` standard output (rejecting `--json`)
or atomically staged to a new archive file (refusing pre-existing
destination paths and unlinking temporary staging files on failure).

**REQ-cli-inspect** (behavior): The CLI MUST expose read-only store
inspection (`api.md` REQ-api-inspect) through `ls` (`refs`, `images`,
`uppers`, `mounts`, or a full four-section summary when no section is
named) and `report <mount-id>` (`projection.md` REQ-proj-report)
without mutating bookkeeping state or creating or unlinking claim lock
files under `locks/`, rendering deterministic human tables
(distinguishing `active` versus `idle` named uppers and `live` versus
`dead` mounts alongside `foreign-version`, `unpublished`, `clean`, or
entry-count report summaries, and escaping non-printable path or detail
runes) and structured `--json` records.

**REQ-cli-cleanup** (behavior): The CLI MUST expose root removal (`rm
ref`, `rm image` accepting either bare `sha256:<hex>` digests or
`ocifs.local` digest references, `rm upper`, and `rm all` with an
optional `--gc` immediate grace-ignoring sweep) and explicit garbage
collection (`gc` with optional `--ignore-grace`) (`api.md`
REQ-api-remove, REQ-api-gc), reporting severed or kept roots,
collected blobs and paths, reclaimed dead mounts, live
foreign-version rows that halted image-tier collection, and deferred
entries with internal NUL separators sanitized to `:` in both human
and `--json` output.

## Filesystem materialization, mounting, and commit

**REQ-cli-materialize** (behavior): The CLI MUST expose unified
filesystem export (`export <reference> [target-dir]` with optional
`--platform`, `--policy`, and `--verify` cryptographic tree and
content-CAS verification per `api.md` REQ-api-export and `export.md`
REQ-export-verify, failing closed on CAS corruption and refusing
pre-existing explicit target directories) and daemon-loadable image
archiving (`archive <reference>` in `docker` or `oci` form per
`api.md` REQ-api-archive to `-o -` standard output or `-o <file>`,
rejecting `--json` when streaming tar bytes to `-o -` and atomically
staging file outputs via a sibling temporary file that is unlinked on
any error so failed archives never leave a partial target file).

**REQ-cli-mount** (behavior, supersedes REQ-api-cli): The `ocifs
mount` command MUST mount an acquired image reference at an explicit
target directory or store-managed mountpoint (`api.md`
REQ-api-mountpoint), read-only by default (`api.md` REQ-api-mount-ro)
or writable over a mutually exclusive `--upper` store-managed named
upper or `--upper-dir` caller directory (`api.md`
REQ-api-mount-writable), with ambient default keychain credentials,
optional `--id` mount identifier (`api.md` REQ-api-mount-id),
`--platform`, `--policy`, and repeatable `-e` or `--extra-dir`
synthetic anchor directories (`api.md` REQ-api-extra-dirs), registering
`SIGINT` and `SIGTERM` handling before mounting, emitting the
resolved mountpoint line (or `--json` mount descriptor including
resolved mount identifier, served digest, mountpoint, and upper path)
to standard output once the mount is ready, and waiting until the
projection is unmounted externally or signalled (`SIGINT` or `SIGTERM`
triggering unmount — emitting a warning to standard error and retrying
while continuing to serve open handles if the mountpoint is busy until
idle — followed by mount deregistration, store close, and exit `0`),
serving filesystem operations in-process on Linux (`FUSE`) and Windows
(`ProjFS`) and orchestrating and supervising the out-of-process `FSKit`
app-extension mount on macOS (`api.md` REQ-api-mount-darwin).

**REQ-cli-commit** (behavior): The `ocifs commit` command MUST commit
an offline writable upper — requiring exactly one of `--upper`
(validated against its recorded base binding) or `--upper-dir` — over
a base image reference resolved under optional `--platform` and
`--policy` into a new image in the store's `ocifs.local` namespace
(`api.md` REQ-api-commit, `writable.md` REQ-writable-commit-image),
printing the resulting `ocifs.local` reference or `--json` commit
descriptor.

## Containerless building, offline layout verification, and remote registries

**REQ-cli-build** (behavior): The `ocifs build` command MUST assemble
deterministic multi-platform OCI image indexes without a container
daemon (`api.md` REQ-api-build) from a strict JSON specification file
(`-f <path>` or `-f -` on standard input, rejecting unknown fields,
trailing JSON tokens, and malformed octal override modes as usage
errors while resolving spec-internal relative paths against the spec
file's directory) and/or composable CLI flags (resolving CLI paths
against the working directory, supporting explicit `scratch` (`"base":
"scratch"` or `--base scratch`), explicit remote
digest bases, and verified local OCI image layout directory or archive
bases (`--base` or `--base-layout`), deterministic `gzip`, `zstd`, or
`none` layer compression, executable bit promotion, symlink and
case-collision controls, and OCI runtime configuration and annotations),
executing statelessly without opening a store unless `--load` is
requested and composably writing a new verified layout directory
(`--layout`), atomically writing a new verified OCI image layout
archive (`--archive`, framed with the build's compression and refusing
pre-existing destination paths), loading into the local store
(`--load`), and publishing to a remote tag (`--push`, honoring
`--force`).

**REQ-cli-layout** (behavior): The `ocifs layout verify <dir>` command
MUST verify an on-disk OCI image layout directory offline without
opening a store (`api.md` REQ-api-layout), refusing symbolic links
anywhere in the layout tree and checking index, child manifest,
configuration, platform consistency and uniqueness, and layer blob
SHA-256 digests before printing the verified top-level digest and
per-platform manifest digests in text or `--json` form.

**REQ-cli-registry** (behavior): The CLI MUST expose remote registry
operations (`api.md` REQ-api-registry, REQ-api-registry-errors,
REQ-api-carriers, REQ-api-publish) honoring ambient credentials:
`push <source> <tag>` (auto-detecting or explicitly selecting via
`--from <auto|source|layout|store>` between stateless local OCI
layout-directory or image-archive publishing and store-backed image or
index publishing, failing closed on symbolic links or unreadable local
sources during auto-detection, short-circuiting unchanged tags
idempotently, and refusing colliding tags with an operational failure
unless `--force` is supplied), stateless paginated
`tags <repository>` enumeration, and stateless lazy `carriers
<reference>` signature-carrier discovery (resolving an explicit
`--digest`, a digest-form reference, or the tag's remote head digest,
logging malformed or oversized signature carriers as warnings
to standard error and recording them in `--json` `rejected` output
without halting discovery of subsequent valid carriers, while failing
closed on registry or transport errors).

## Version and shell completion

**REQ-cli-version** (behavior): The CLI MUST report its build-stamped
or module-resolved version string via `ocifs version` (supporting
`--json`) and `ocifs --version`.

**REQ-cli-completion** (behavior): The CLI MUST generate shell
completion scripts for `bash`, `zsh`, `fish`, and `powershell` on
standard output via `ocifs completion <shell>`, rejecting unknown shell
names with exit status `2`, and serve dynamic shell completion
probes (`__complete` and `__completeNoDesc`) strictly offline (making
zero network requests under a `never` pull policy) without ever
initializing a store, mutating bookkeeping or content state, or creating
or unlinking claim lock files under `locks/`: when the
resolved store directory (honoring `-w` or `--workdir`, `OCIFS_WORKDIR`,
and per-user OS defaults per `REQ-cli-store-dir`) does not already
contain an initialized `ocifs` store (regular `bookkeeping/db`,
`bookkeeping/db.lock`, `oci/oci-layout`, and `oci/index.json` files
alongside the `bookkeeping`, `locks`, `blobs`, `oci`, `mounts`,
`exports`, and `uppers` tier directories),
store-backed completions return zero store candidates without creating
directories or files on disk; when an initialized store exists,
completion opens it read-only without automatic garbage collection and
under a `never` pull policy to complete cached references and
`ocifs.local` image references on `<reference>` and `<source>`
arguments (`pull`, `resolve`, `save`, `export`, `archive`, `mount`,
`commit`, and `push` under `--from store` or `--from auto`,
prioritizing `--upper <name>`'s bound base reference or digest on
`commit` when `--upper` names an existing upper), cached references on
`rm ref` (excluding already-supplied references), `ocifs.local` image
references (or bare `sha256:<hex>` digests when the prefix starts with
`sha256:`) on `rm image` (excluding already-supplied images), named
uppers on `--upper` (`mount`, `commit`) and `rm upper` (excluding
already-supplied names, annotated with `active` or `idle` state and
base digest), registered mount identifiers on `report` (annotated with
`live` or `dead` state and mountpoint), unique remote
`<registry>/<repository>` names from cached references on `tags`,
remote `<registry>/<repository>:` prefixes (without trailing space) and
matching cached tag references on `push` `<tag>`, and cached remote
references (plus matching `--digest` subject digests) on `carriers`,
sanitizing all completion descriptions against non-printable, tab, and
newline runes and omitting any candidate whose value has leading or
trailing whitespace or contains control, non-printable, tab, or newline
runes so tab-delimited `__complete` wire output cannot be corrupted, while disabling shell filename fallback on
closed-set choice completions (`completion <shell>`, `ls
[refs|images|uppers|mounts]`, `--policy`, `--format`, `--compression`,
and `--from`), `--platform` completions (prioritizing retained
platforms of the command's target stored image or reference when known,
followed by standard `<os>/<arch>[/<variant>]` targets), all non-path
commands, non-path flags (`--id`, `--extra-dir`, `--executable`,
`--entrypoint`, `--cmd`, `--env`, `--user`, `--working-dir`,
`--stop-signal`, `--expose`, `--volume`, `--label`, `--annotation`,
`--push`, and `--digest`), and completed fixed-arity argument
positions, and enforcing directory-only completion on directory flags
and arguments (`--workdir`, `--upper-dir`, `--layer`, `--layout`,
`layout verify <dir>`, `export` target directory, `mount` mountpoint,
`push --from layout`, and `save` target when `--archive` is unset) and
file-aware completion on file or layout/archive path surfaces (`build
-f`, `load`, `archive -o`, `build --archive`, `build --base-layout`,
`build --base` combining `scratch` and cached remote digest references
with local path fallback, `save --archive` target, and `push --from
source` or `push --from auto`).

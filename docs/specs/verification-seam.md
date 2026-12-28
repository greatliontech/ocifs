# ocifs — verification seam

ocifs never verifies signatures. Trust decisions belong to
consumers; ocifs offers a **seam** where a consumer-supplied
verifier plugs in. This keeps signature machinery (sigstore, TUF
roots, policy) out of ocifs and its dependency graph permanently.

**verifier** (term): A consumer-supplied hook that judges a resolved
image identity against the consumer's trust policy.

## Contract

**REQ-seam-optional** (behavior): A consumer MAY configure a
store-wide verifier at construction and an additional per-call
verifier on any resolution or by-reference acquisition request
(`api.md` REQ-api-acquire, REQ-api-resolve, REQ-api-export,
REQ-api-commit). Per-call verification is monotonic and
concurrency-safe across shared store handles: when both a store
verifier and a per-call verifier are present, the store verifier runs
first (short-circuiting on rejection) and the per-call verifier runs
second, while an absent or nil per-call verifier never disables a
configured store verifier. Without either verifier, no policy
callback runs and every structurally valid resolvable image is served
— ocifs is a trust-neutral transport (digest integrity per `store.md`
REQ-store-ingest-verified holds unconditionally).

**REQ-seam-position** (invariant): The verifier MUST run after
manifest resolution and before content materialization: at the
point where the reference (or digest) has resolved to a concrete
top-level artifact, and no layer content has yet been unpacked,
served, mounted, or exported for this request. Cached content is
not exempt: the seam runs per request, whether or not the content
was already materialized (verifier-side caching is the verifier's
own concern). The store retains the resolved top-level artifact
(`store.md` REQ-store-ingest-order), so the seam's inputs are
available for cached content without network access. The seam
governs consumer acquisition and resolution through the library
surface (`api.md` REQ-api-acquire, REQ-api-resolve); what is
downstream of an admitted acquisition runs no seam of its own —
platform-initiated serving of already-materialized content (the
darwin app extension), and an export made from the image an admitted
acquisition returned (`api.md` REQ-api-export), which materializes
that acquisition's content and resolves nothing.

**REQ-seam-input** (behavior): Each verifier invocation MUST receive
an isolated copy of the resolved identity: the reference as requested,
the resolved top-level digest, the top-level artifact's canonical
media type, whether the top-level artifact is an image index, its
deterministically sorted per-platform child manifest descriptors
(omitting `unknown/unknown` attestations and platformless
descriptors, and empty for a standalone manifest), and the top-level
artifact's raw bytes, cloned per callback so mutating slices inside a
verifier cannot corrupt a subsequent verifier or the returned
resolution metadata. For a multi-platform image the artifact is the
**image index** — the digest signatures are made over; platform
selection happens only after the seam passes. The bytes are served
from the store's retained copy under the store's integrity boundary
(`store.md` REQ-store-ingest-verified: network arrivals are
digest-verified, local reads are not re-verified); a verifier whose
policy requires digest–byte correspondence hashes the bytes itself.

**REQ-seam-abort** (behavior): A verifier failure MUST abort the
request: no content is served and the reference cache records
nothing for the failed resolution. A reference-cache entry recorded
by an earlier successful resolution survives a later rejected
resolution unchanged; any serve through the surviving entry runs the
seam per REQ-seam-position. Verification failure is distinguishable
from resolution failure in the returned error.

## Non-goals

ocifs never ships a verifier implementation in its core module and
never depends on signature tooling; verifier implementations live
with consumers (or as separate modules) and satisfy the seam
structurally. The seam does not cover layer-content policy
(per-blob scanning) — the digest chain from the verified top-level
artifact already pins every blob (`store.md`
REQ-store-ingest-verified).

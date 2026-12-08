# Issues

- `docs/issues/fskit-darwin-validation.md` — the FSKit backend's
  portable core is linux-pinned, while the platform half (signed appex,
  bridge dispatch, orchestrated mount) awaits a darwin Tier-2 run.
  Lands: when the darwin mount validation reports back and its
  findings are dispositioned.
- `docs/issues/projfs-filtered-pagination-untested.md` — a wildcard
  search over a paginating ProjFS directory has no dedicated test.
  Lands: when the windows row witnesses a filtered enumeration that
  pages.
- `docs/issues/projfs-content-id-by-review.md` — the placeholder
  ContentID digest is pinned by review alone, ProjFS exposing no
  read-back. Lands: when a read-back of a placeholder's ContentID
  exists (projfs-go or the platform) and the windows row compares it.
- `docs/issues/layer-suite-linux-gated.md` — the three oracle-free
  property tests now run on every platform, while the extraction oracle
  (`oracle_test.go`) remains linux-gated for `mkfifo` and symlink mode
  semantics. Lands: when the oracle builds its FIFO cases without
  `mkfifo` or its linux-only platform cap is explicitly accepted.
- `docs/issues/projfs-foreign-held-placeholder.md` — a placeholder a
  foreign process holds open at unmount survives the residue sweep
  unreported. Lands: when the windows row probes it and the sweep's
  answer is dispositioned.
- `docs/issues/store-tests-linux-gated.md` — `gc_test.go`,
  `gc_transition_test.go`, and portable `export_test.go` are ungated
  using `requireRetired` (with Unix-only export tests in
  `export_unix_test.go`) and cross-compile for darwin and windows.
  Lands: when they execute green on the windows and darwin CI rows after
  `docs/issues/public-pando-oslock-release.md`.
- `docs/issues/projfs-fskit-write-arms.md` — writable mounts are
  FUSE-only, and the ProjFS/FSKit backends need write-engine glue plus
  platform fidelity mechanics. Lands: per backend, when its platform
  validation findings are dispositioned and a writable mount there
  is first needed.
- `docs/issues/liveness-locks-mutation-campaign.md` — the held-lock
  rework's close-out ran targeted hand probes instead of a full
  gomutant campaign (tool defects make long runs lose incremental
  cache state). Lands: when a campaign over the rework's delta
  (changed vs a5c0f9d) completes and its survivors are
  dispositioned.
- `docs/issues/concurrent-test-runs-collide-on-scratch-paths.md` —
  deterministic scratch paths make concurrent same-package test runs
  mutually destructive (tree removal and stale-mount reaping hit the
  other run's live state). Two incidents are recorded, and oslock now offers
  the fix mechanism. Lands: user decision.
- `docs/issues/oci-layout-identity-unwitnessed.md` — the OCI layout's
  identity under the containerd image store (the manifest's digest,
  which `Image.Archive` returns for that form) is reasoned, not
  witnessed on a daemon of that store. Lands: when a consumer's run
  against a daemon using the containerd image store loads an
  `OCILayout` archive and its reported ID is compared with the
  manifest digest returned, the log banked beside the issue.
- `docs/issues/public-pando-oslock-release.md` — local `main` depends on
  sibling checkouts of unpublished `oslock` and private `pando` (`xaes`)
  via local `replace` directives, so `ocifs` commits stay local until
  those modules are published on GitHub. Lands: user trigger when
  `oslock`, `xaes`, and `pando` are ready to be published.

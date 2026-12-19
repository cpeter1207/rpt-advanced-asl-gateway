# Verification

Run focused cases first. Use the maintained labeled launcher, freshly pull
the Intel Debian 13 quality image and record the digest. Clean only labeled
project containers. Before pushing, run make lint static-analysis without
rewriting source. Fast checks run on pushes. Pull requests require make
quality once, make platform-verify on native Debian 13 amd64 and arm64
and make coverage on amd64. Require 100% production line and branch
coverage. Test-only code stays out of production totals.

Warnings are errors. Rustfmt, Clippy, Ruff and generated documentation
must pass. The repository contains no hand-written C or C++ code. Debian
12 is manual only. A release can package only a previously verified main
revision. Keep the controller selected until the separate integration,
withdrawal, restart and rollback gates pass.

The AMD64 platform target runs the instrumented workspace suite once and
records its unchanged strict report together with the source, runtime PCM
and fixture identities. The hosted `make coverage` step checks that exact
evidence without repeating tests. To produce it independently, run
`make coverage-generate` on native Debian 13 AMD64. ARM64 runs the ordinary
native workspace suite. Both platforms keep the optimized extracted Debian
worker and PCM package tests; the nested archive build itself does not repeat
the already-executed source workspace suite.

The timed PCM tail extends the existing size-checked v1 table. The existing
packaged PCM check also exercises original receive time with the extracted
optimized runtime and its installed header. For mixed-version preflight, set
RPTADV_GATEWAY_PCM_PACKAGE_LEGACY_DSO to the independently verified alpha2 ELF. The
same case verifies that the old ABI rejects timed mode and that ordinary audio
works in both directions with either version owning either end. This does not
grant timed capability to an older route.

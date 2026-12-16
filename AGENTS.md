# Gateway development rules

Use the public controller shared quality baseline and ADRs 0036, 0040,
0044 and 0047. Read QUALITY.md before changing the worker. Verify focused
tests first, record evidence in .work/quality-progress.md and verify the
full pull request gate before merge. Rebase onto main regularly.

Keep station authorization, call admission and media outside this
listener and registration worker. Never log credentials or supplied values.
Use only released dynamic provider implementations, and never start the
gateway against actual station settings or enable units without an explicit
deployment request. Preserve loopback tests, including their deadlines.

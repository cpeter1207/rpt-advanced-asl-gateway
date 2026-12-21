# RPT Advanced AllStarLink gateway

The optional worker prepares a group of IAX2 listeners or one numeric
AllStarLink account with an optional HTTPS registrar. It binds listeners
only after authenticated station selection. Installation leaves all sockets and workers inactive. Keep the
current standalone or Asterisk host selected until a separate station handoff
has passed both release and rollback gates. Never activate two owners for
the same account or port.

## Ownership

The gateway reuses the public controller's IAX2 client, server, peer,
listener transitions, executor, jitter control and registration transport
from revision `3e725f96`. The released IAX2 client loads codec providers
dynamically. Jitter code stays in its signed provider. The registrar's
bounded DNS worker receives no credentials. The station controls account
selection, configuration and authority to register.

The worker admits each peer only after a fresh station decision. Outbound
calls need a numeric destination and a resolved address. Incoming calls
need approval of the numeric label and observed source IP. Each call
needs its own PCM endpoint. A listener grant confers no dialing,
routing or radio authority. Product callbacks, Asterisk channels and
station mix-minus stay with their current owners. The experimental
client leaves both active host selections unchanged.

The workspace carries the controller API bridge's station IPC and the
phone gateway's PCM crate pending independent delivery. The JSON decoder
and jitter client use the immutable public controller revision in
`Cargo.toml`. Keep these shared sources aligned when rebasing and replace
the local workspace copies with published dependencies when available.

## Worker supervision

The listener, outbound call and HTTPS registration workers notify systemd
after authenticating the station and returning the prepared receipt. This
leaves the selection dormant until the station activates it. Only the main
control loop sends watchdog notifications. A stopped worker or a blocked
control loop cannot extend its lifetime through background audio or UDP
activity. The existing 15-second command lease and one-second exchange
limit still apply.

The watchdog expires after 20 seconds. Systemd allows two seconds for
abort handling. Each worker owns one accepted socket. Its replacement
requires a new connection and fresh authorization from the station.
Systemd never replays a call, grant or selection.

## Local control protocol

The inactive systemd socket accepts a single Unix stream from the station
and transfers the connected descriptor on standard input. The worker checks
Linux peer credentials before parsing. The station must verify the systemd
endpoint and server identity before supplying a credential.

Each ADR 0047 frame carries an unsigned four-byte big-endian length and a
UTF-8 JSON object of 1 through 8192 bytes. The client sends
`{"versions":[1]}` and receives `{"version":1}` then `{"worker":"<UUID>"}`.
A fresh UUID identifies each process. Authentication, negotiation and
delivery of the initial selection share a one-second deadline. Each reply
has a one-second deadline. The station has 15 seconds for each complete
command. Partial frames never extend the lease.

Every request carries `op` and the same `grant`. The grant contains UUIDs
`worker`, `station`, `port_id`, `account_id` and `request_id` plus a nonzero
account `generation`. Every successful reply carries that grant and a state.

1. `prepare` also carries `account` with positive integers `node` and
   `port` and the station's nonempty `codecs` array. Omit `registrar`
   unless enabled. Its fields are `url` (HTTPS without userinfo),
   `interval_s` (30 through 600), a `record_version` UUID and
   `credential_b64` (standard base64 of at most 4096 UTF-8 bytes).
   The credential is borrowed from a zeroizing frame and decoded straight
   into zeroizing storage. The record version and credential stay out of
   status. `prepared` reserves no port and starts no network work.
2. `activate` binds the UDP listener and starts the registrar.
   `active` confirms local adoption. Its separate `registration` field
   reports `off`, `pending`, `registered` or `retry`.
3. `observe` renews an active grant and retrieves current status.
   A second `activate` is refused.
4. `withdraw` can follow preparation or activation. `withdrawn` confirms
   retirement. Credential-bearing HTTPS work has its original 15-second
   budget. A lingering resolver cannot retain listener ownership. If
   retirement exceeds 16 seconds the worker exits without confirmation.

EOF, invalid input, stale grants and timeouts retire this selection without
a success receipt. An interrupted operation is indeterminate. The station
must reconcile worker termination before authorizing a fresh owner.

## Explicit outbound call

On an active selection the station can use the same grant with an
`op` object containing `dial`. Supply a fresh `endpoint` UUID, `sequence`
starting at one and incrementing per attempt, `expires` in monotonic
nanoseconds no more than ten minutes ahead, a numeric `destination`
string, its exact resolved socket `address` and `jitter_ms` as ordered
minimum, initial and maximum delays. The worker uses only the selected
codec list and never forwards an HTTPS password to the peer.

A negative answer returns `refused` with the grant, endpoint and sequence.
An `answered` receipt also includes `codec` and `rate`. After confirming
the station selection is still current, send one descriptor using the
procedure below. The worker has one second to receive it and returns the
same fields with `state` set to `attached`. Verify both receipts and the
station decision again before publishing an endpoint. Never repeat a
dial after an interrupted exchange.

This audio profile uses the negotiated PCM rate in both directions.
Both positions begin at zero. The station converts audio before queuing
20 ms downlink blocks. The worker preserves each packet's start time when the encoder splits a block or
the provider reports congestion. Expiration abandons remaining bytes.
Endpoint loss leaves the listener available for a fresh station-approved
call. Control loss or withdrawal retires the call before the listener
and registrar. The default profile carries audio only.

## Optional digit and remote key events

Include `"events":"asl-v1"` in the `dial` or `listen` body to opt in.
Require the same field on both the `answered` and `attached` receipts.
Refuse a missing or different profile before publishing audio. All other
control messages retain their original fields. Both owners enable the
bounded scalar queues on the attached PCM descriptor before starting it.

The station may queue one ASCII DTMF digit at a time under the current
grant. Each digit carries an increasing token and a monotonic deadline.
The worker calls the native sender once and returns the exact token and
deadline with the sender's acceptance or rejection. This acknowledges
local provider processing only. Never replay a digit after a lost or
expired receipt. Queue saturation and late delivery can drop events.

The worker reports incoming digits and remote radio key and unkey
transitions with increasing tokens and a lifetime of at most 200 ms.
These notifications never authorize station transmission. No keying
command, peer text or station policy passes through this profile. Event
records do not change audio positions or deadlines.

## Scheduled egress for a standalone Product peer

Request `"events":"asl-v2"` for a peer that uses the Product prepared
egress callbacks. Both success receipts must echo the profile and the
same `origin_ns`, the monotonic origin of the provider's call clock.
This profile retains the scalar notifications and ordinary uplink PCM.
A legacy reply cannot authorize the source-timed station direction.

In this direction, enable the shared scheduled sender and receiver before
starting either descriptor owner. The attachment supplies the negotiated
rate. Each record contains the original absolute position in samples, its
deadline, a unique increasing token, the call timestamp in milliseconds
and a reset flag. Supply one complete 20 ms period, or zero samples to
end a burst at its exact timestamp. A queue-full result leaves both
position and token unchanged so the same submission can be retried.
A successful enqueue transfers ownership once. The station retains its
Product request while waiting for the exact token and deadline in the
audio receipt. Only the owner retries a congested native packet. The
worker acknowledges the complete period after every encoded fragment
has been accepted. Expiration, descriptor loss or a missing receipt never
authorizes sending the original submission again.

The station still owns the source clock, conversion and endpoint
admission. No scheduled record grants local transmitter control.
Each profile is selected explicitly. Existing phone and ASL audio-only
calls continue using the original packet format.

## Dedicated HTTPS registration

The optional `rpt-advanced-asl-register.socket` listens on
`/run/rpt-advanced-asl-register.sock`. It admits the station UID only,
with mode 0600 and at most 16 simultaneous registrations. The dynamic
worker starts with `--register-only`. This role does not load an IAX2
adapter, bind a UDP port, dial a peer, or receive audio descriptors.

Require a worker UUID with `"role":"registration"`. Send
`prepare_registration` with the account grant, a fresh generation for
this registration attempt, the numeric node and published UDP port,
an empty `codecs` array and exactly one versioned HTTPS registrar.
Keep listener grants and registration credentials separate. Never run
the original combined registrar for the same account at the same time.

The dormant attempt sends no HTTP request. After `activate`, poll
`observe` at least every five seconds for `pending`, `registered` or
`retry`. The original TLS, node username, credential and resolver
checks still apply. Send `withdraw` with the exact grant and wait for
`withdrawn` before replacement. The original registrar drain also
applies after control loss. Never assign a late result or an old
credential to a replacement generation.

## Dedicated outbound calls

The optional `rpt-advanced-asl-dial.socket` owns
`/run/rpt-advanced-asl-dial.sock`. It allows only the station UID, with
mode 0600 and at most 16 concurrent workers. Each dynamic service
receives one connected Unix stream and starts with `--dial-only`.
The listener and registrar use separate service roles. Package
installation leaves each endpoint inactive.

For outbound calls, require a hello containing the worker UUID and
`"role":"dial"`. Request `prepare_dial` for the original station and
account with its resolved codec order and no registrar. This worker
reserves no station UDP port. After activation it accepts one `dial`
request using `asl-v2`. It refuses inbound offers, any second attempt,
and credentials. A new call needs a fresh connection and grant.

Set `"lease":"supervised"` to permit an ongoing managed link. The
absolute deadline then limits setup, and both the answered and attached
replies must repeat the lease. A valid descriptor that completes setup
too late results in refusal of that leg. In this profile the descriptor's expiry
field uses the maximum unsigned 64-bit value to indicate ownership by
the live control connection. Each side still enforces individual media
deadlines. A station observation every five seconds keeps the call live.
The station retires a missing reply within two seconds of an observation.
The worker closes the session if no complete command arrives for
15 seconds. Ending the endpoint or losing the controller process
retires all queued work. Without this explicit negotiation, the
original finite attachment deadline applies.

## Changing live playout delays

An attached `asl-v2` call accepts a station-authorized change on its
control stream. Send the original listener `grant` and one `op.playout`
object containing the exact endpoint UUID, leg `sequence`, ordered
`jitter_ms` tuple and edit `id`. Start edit IDs at one on each leg and
advance once per request. The owner applies a tuple on the ordinary
IAX peer while PCM continues on the dedicated socket. The reply binds
the same `grant`, the full `playout` object and a state of `applied` or
`refused`. A station reversing a transaction sends the previous tuple
with its next edit ID. A missing reply, retired attachment, skipped ID
or stale grant closes the single-call control session. Reselect the
listener before admitting another endpoint.

## Explicit incoming call

The same station can request one bounded admission by sending `listen`
instead of `dial`. Use the same endpoint, sequence, expiry and jitter
fields. Omit the destination and address. A busy single-call listener replies
`refused` immediately. The existing peer continues. On an idle listener,
`listening` opens an admission window of up to 250 milliseconds. No
caller, an explicit denial or an unsuccessful negotiation returns
`refused`. Calls outside the window have no authority.

The worker requests `authorize` for a single numeric `remote` label and
observed `source` IP address. This request also contains the listener
grant, endpoint and sequence. The station makes the directory and policy
decision. Keep the reservation private. Return the exact challenge with
only `state` changed to `allow` or `deny`. The station allows 750 ms for
policy evaluation. The worker allows one second for the exchange. A
mismatch, lost reply or timeout closes the entire session. Authorization
covers only the original native datagram. In single-call mode the callback
runs only on an idle listener. A separate runtime thread drives the bounded
control exchange while the callback retains its native context.

An allowed caller uses the same `answered`, descriptor and `attached`
sequence as an outbound call. Verify the live proof before granting,
before handing off the descriptor and before publishing the endpoint.
Only the station can commit the reservation. Drop the proof on any
failure. Neither gateway startup nor the listener grant admits a caller.

## Concurrent incoming calls

A fresh listener can opt in to multiple calls on one selected account.
Include `"events":"asl-v2"` and `"lease":"shared"` on the first and every
subsequent `listen` request. Require the exact lease in every response,
including challenges and refusals. The first request fixes the mode
until withdrawal. Mixing modes or trying to dial on this listener closes
the control connection. Each new admission uses its own station proof,
endpoint UUID, increasing sequence, setup deadline and descriptor. A
station that times out resolving a caller sends a denial and retires
that unused proof. An unanswered challenge still invalidates the grant.

The same supervised lifetime applies as for a managed outgoing leg.
Every sender retains its packet, event and receipt deadlines. The
worker limits the listener to 16 live peers. At capacity or on a
duplicate live endpoint it returns `refused`. The released IAX executor
routes established traffic independently of NEW authorization. Each
established call has a dedicated PCM pump and an independent series
of playout edits. An edit for a retired call returns `refused` without
changing any other endpoint. A single withdrawal or loss of the
authenticated control owner retires every live attachment.

## Reversible grouped listeners

Use the same authenticated listener socket and hello. An initial
`prepare_group` carries a grant with `worker`, `station`, `request_id`
and a fresh `listener_id`, all nonzero UUIDs. It accepts no account or
registration credentials. Use the normal prepared, activate and active
exchange. This opens an empty selection. The registrar remains off.

Each ordered change carries the same grant and `op.transition`. The
`phase` is `apply`, `publish`, `reverse` or `finish`. Bind every phase to
one nonzero increasing `ticket`. An apply also carries the last committed
ticket as `basis` (zero initially) and a complete `rows` object keyed
by station port UUID. Each value contains `account_id`, `generation`,
numeric `node`, UDP `port`, `jitter_ms` and a `codecs` map from numeric
remote labels to ordered codec names. The empty label is the default.
The entire command must fit the negotiated 8192-byte limit.

Require an exact response containing the grant, ticket and the state
`applied`, `published`, `reversed` or `finished`. A failed native bind
returns `refused`. The station must reverse the same ticket, including
any partial changes. A failed reversal retains the worker's journal.
Never replay an operation after an ambiguous result. Old port bindings
stay available for reversal until the station explicitly finishes.
During a pending change keep using observations and playout edits.
New admissions wait for completion.

After finish use the shared incoming profile, replacing the per-call
jitter tuple with the committed `ticket`. Require this ticket on all
admission replies. The challenge and both successful receipts also bind
the local `port_id`. Resolve that key only against the exact committed
station table. The caller never selects its own local policy.

## Optional AllStarLink peer text

For a scheduled call that needs the existing AllStarLink text protocol,
include `"text":"asl-v1"` in the dial or listen request. Require the
same value on both the answered and attached receipts. An audio-only
or ordinary event client need not negotiate this profile.

To observe ordinary radio activity, request `"text":"asl-radio-ingress-v1"`
instead and require the same profile on both receipts. This profile uses
the same authenticated text descriptor. It needs both radio operations
from the IAX2 alpha17 provider. The Debian package requires at least
that version. If either operation is unavailable the worker refuses this
profile before placing or accepting a call. The station decides whether
to authorize transmission.

Once the worker has a native observation, text replies include
`radio_ingress`. Its `explicit_unkey_serial` advances on each explicit
release. The optional `key_unkey_serial` identifies the release count at
the latest key. The optional `voice` contains the advancing source
`position`, its monotonic receipt time `born_ns` and its admission
`unkey_serial`. The optional `tagged_through` is the exclusive sample
cursor for the current keyed audio. Queued audio can be older than the
latest voice observation. Use its own receipt time and cursor, and keep
the existing lease and sample deadlines.

After the PCM descriptor, and before waiting for the attached receipt,
pass one end of a Unix STREAM socketpair with ancillary marker `T`.
The worker verifies that stream has the same UID and PID as the authenticated
station control peer. The attached receipt acknowledges both descriptors.
On this independent framed channel exchange `op.text` with the exact grant,
endpoint and sequence. No second hello is needed. Closing this channel
retires only its admitted call, not the group. A
station-to-peer `send` fragment includes a nonzero monotonically
increasing `token`, exclusive monotonic `expires` in nanoseconds,
zero-based byte `offset`, original decoded byte `length` and
`bytes_b64` (standard padded Base64). One native message is at most
65,507 decoded bytes; one fragment is at most 4096, keeping the overall
control frame within the existing 8192-byte limit. Fragments are strictly
contiguous. The worker neither interprets nor rewrites text. The same
token may not be sent again after a lost result.

A `text` receipt confirms only the fragment or poll operation. A
`refused` receipt is not a native send success. The optional
`sent:{token,accepted}` reports the exact native disposition once;
expiry before native dispatch is reported as not accepted. Poll without
`send` to collect it. Set `receive:true` to ask for at most one queued
peer text fragment in `received`, with the same fragment shape but a
worker-owned token. Omit it when there is no receive credit; the worker
does not advance live inbound text. Partial assembly, retained text,
and native receipts are bounded per admitted call and stay separate
from PCM, DTMF and radio key observation. Control loss or withdrawal
retires the queue; overflow must not silently erase an unexpired
link-control message. No text enables local transmitter policy.

## Shared gateway PCM protocol v1

`rust/gateway-pcm` supplies both ends for a single admitted source.
The station retains the sample clock, conversion and drift correction,
mix-minus and final transmit decision. An authenticated control owner supplies
the station PID and UID, an independent `Grant` and one connected Linux
`AF_UNIX/SOCK_SEQPACKET` descriptor. `Grant::offer` queues an Attach packet
then sends the peer descriptor with SCM_RIGHTS and the marker byte `P`.
Pause ordinary control reads until `Worker::accept_offer` consumes the
marker and the single descriptor. The worker verifies socket type, kernel peer credentials
and every byte of the grant, then returns an Attached packet. Any mismatch,
expiry, missing packet or failed acknowledgment closes the new descriptor.
The station must verify Attached with `Offer::confirm` before routing audio. The registration
grant alone grants no call access.

Each socket record contains exactly one packet. Integers and finite IEEE
binary32 samples are big-endian. UUIDs use their 16 bytes in RFC order.

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 4 | ASCII `PCM1` |
| 4 | 1 | 1 Attach, 2 Attached, 3 station to gateway, 4 gateway to station |
| 5 | 1 | 0 contiguous, 1 explicit forward gap |
| 6 | 2 | Unsigned mono sample count |
| 8 | 16 | Station generation UUID |
| 24 | 16 | Worker incarnation UUID |
| 40 | 16 | Endpoint UUID |
| 56 | 8 | Unsigned nonzero endpoint generation |
| 64 | 8 | First sample position, inclusive, unsigned |
| 72 | 8 | Exclusive absolute Linux CLOCK_MONOTONIC deadline in nanoseconds |

Attach is 92 bytes. Flags and sample count are zero. The position is
the first station sample after conversion to the negotiated rate.
Both positions count samples at that rate. The deadline is the grant expiry.
Offset 80 holds the first gateway source sample position as u64. Offset
88 holds the negotiated mono source rate as u32 in Hz, 8000 through
48000. Attached differs only in byte 4.

Data carries 1 to 960 mono samples at offset 80, exactly four bytes each.
Its deadline preserves source age and cannot exceed the grant. Maintain
the next expected position separately per direction. A forward jump
requires the gap flag. Reject repeats, overlaps, wraparound, mismatched
identities and malformed packets without advancing. Expired valid spans
still consume their positions. Preserve gaps across every drop.

Run `Worker::run` on the shared non-audio Tokio executor. Each turn
handles at most two receives and two sends without waiting, then sleeps
one millisecond. Each endpoint has two preallocated single-producer,
single-consumer rings of two blocks each. Pass only `Audio` to the serial
media owner. Supply the existing monotonic timestamp to `publish` and
`receive`. These operations perform no socket calls, allocation, clock
reads or task wakeups. A full ring rejects the newest span. Kernel
backpressure drops the attempted packet. Queue admission acknowledges
neither delivery nor transmission.

On control loss or revocation cancel and join the endpoint task. Expiry,
EOF or socket failure retires just that task and invalidates its queued
blocks. Drop both ends and obtain a new station decision, fresh endpoint
identity and acknowledgment on a new connection before reconnecting.
Never carry over a worker incarnation across restarts.

## Released station PCM interface

Install the passive runtime package `librptadv-gateway-pcm1` on a station
that uses the shared transport. It provides SONAME
`librptadv_gateway_pcm.so.1`. The matching
`librptadv-gateway-pcm-dev` contains `rptadv_gateway_pcm_v1.h` and the
unversioned linker name. A local consumer loads the runtime library, calls
`rptadv_gateway_pcm_v1`, checks the returned table size and uses only
the functions in that version. Keep the library loaded until the two
owners have stopped and all their handles have been released.

The station control owner offers and confirms the authorized descriptor
before opening any negotiated events or scheduled queues. Only the
transport owner calls the nonblocking pump; callbacks use their separate
audio handles with the caller's existing monotonic time. A terminal
pump error ends the attachment. No activation, radio policy or additional
routing is granted by installing the library or by receiving a remote
key notification. The wire protocol and default audio-only profile are
unchanged.

## Shared worker and station boundary

AllStarLink, EchoLink, WebRTC and phone workers use the same endpoint
transport. A control owner authenticates the local peer, negotiates the
capabilities and binds one grant to the immutable station and worker
incarnations, endpoint UUID, generation, sample origins and mono rate.
Provider-specific authentication, account selection, registration,
network packetization, codecs, jitter and admission stay outside this
boundary.

One station control owner offers one descriptor and confirms its exact
acknowledgment; one worker control owner accepts that offer. The worker
can retry only when no control marker was consumed. A failure after
consuming the marker may not be retried as the same transfer. The
worker ABI distinguishes refusal after complete authenticated Attach for
an exact grant (-2) from
terminal descriptor, credential, framing or I/O failure (-1). The latter
must not be treated as routine refusal of only this grant. The caller
keeps its borrowed control socket. Each local side
owns a transport pump and a separate callback handle. The pump owns all
socket I/O; callbacks neither wait nor allocate. The new worker entry
points append to the existing sized ABI table without changing the
prefix, exported symbol, wire format or SONAME. Consumers require a
table at least through their last required slot rather than exact total
size. Use the original table slots for leases, events, PCM and scheduling.

PCM carries timed mono samples in both directions with an exact source
position, negotiated rate and original exclusive monotonic deadline.
Do not replace an expired or missing record with a freshly timestamped
one; absence, explicit silence, scheduled reset and end are distinct.
Renewal extends only the same authenticated generation and never
refreshes already queued work. Loss, withdrawal, expiry or a worker
incarnation change invalidates that attachment. Lease deadline zero
means revoked; retire the two handles and require a fresh acknowledgment
for reconnect. Queue overflow stays bounded and does not move the source
clock to hide a gap.

Events are optional, bounded and independently timestamped. They are not
samples and do not advance PCM positions. Preserve DTMF and its exact
receipts and remote-key edges, but do not treat those edges as local PTT.
Local COS, CTCSS and VAD remain distinct source-tagged observations
within the controller; the crosspoint receives only already eligible
audio and current source-tagged signaling. Existing controller admission,
private reply, mix-minus, DSP, transmitter interlocks and PTT policy stay
outside this ABI. Only an already authorized PTT demand may reach a
transmitter output. Adding application-level signal fields or widening
routing is not part of this transport change.

## Building and testing

Use Debian 13, Rust 1.88 and the development packages in `debian/control`.
Run `make quality`, `make platform-verify` on native amd64 and arm64,
then `make coverage` on amd64. Shared CI extracts signed providers under
`build/sdk`. The `pkg.rpt-advanced-asl-gateway.sdk` build profile is only
for that staged SDK. Normal builds use installed headers and libraries.

For direct Cargo tests set `RPT_ADVANCED_LIBDIR` to the multiarch
`rpt_advanced` directory containing the jitter adapter. Use
`cargo test --workspace --locked -- --test-threads=1` with isolated
loopback. Tests use synthetic accounts and released network providers.
Package tests rerun control cases against the extracted binary and check
that both sockets remain inactive by default.

### Shared Rust PCM consumer SDK

All protocol hosts use the repository's `rptadv-gateway-pcm-sdk` Cargo
package. Pin it to the same reviewed release as the installed gateway PCM
package. This client dynamically opens the existing `librptadv_gateway_pcm.so.1`;
it does not link a second implementation. The v1 C header is the only ABI
definition. Use `RPTADV_GATEWAY_PCM_INCLUDE` to build against a specific
installed dev-package header; the default is the same checkout's public header.
The serial callback scheduler is host-only and uses this same SDK clock.

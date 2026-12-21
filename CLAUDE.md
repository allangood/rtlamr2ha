# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**rtlamr2ha** is a single Go binary that reads utility meters (electric, gas, water) over the air
with an RTL-SDR dongle and publishes the readings to Home Assistant through MQTT.

It replaces a three-process stack with one process:

| Old stack (`../rtlamr2mqtt`)          | rtlamr2ha                                         |
|---------------------------------------|---------------------------------------------------|
| `rtl_tcp` (C, librtlsdr) — USB → TCP  | `internal/sdr` — opens the dongle in-process      |
| `rtlamr` (Go) — TCP IQ → JSON lines   | `internal/decode` — decoders called as a library  |
| `rtlamr2mqtt` (Python) — parse → MQTT | `internal/mqtt` + `internal/ha` — typed readings → MQTT |

**This is a redesign, not a translation.** Do not port the Python app's subprocess management,
stdout parsing, `stdbuf`, ready-pattern detection, process-group killing, or `tickle_rtl_tcp`.
Those exist only because the old pieces were separate programs. Data flows through typed Go
values and channels from the USB samples to the MQTT publish.

**The dongle is the only sample source.** There is no rtl_tcp support, neither as a server nor
as a client for a remote rtl_tcp (`rtltcp_host` is dropped). The only other `Source` is the IQ
file replay used for tests and `--replay`. Do not add network sources back.

It must run as:
1. A **Home Assistant add-on** (primary target), amd64 and aarch64
2. A **standalone Docker container**
3. A **bare binary** (systemd or Raspberry Pi), which comes almost free with Go

## Reference Project

The old implementation is at `../rtlamr2mqtt` (Python, see its `CLAUDE.md`). Read it for
**behavior and lessons learned**, not structure. Key files:

- `rtlamr2mqtt-addon/app/helpers/config.py`: config fields, defaults, Supervisor MQTT discovery
- `rtlamr2mqtt-addon/app/helpers/ha_messages.py`: HA discovery payload (must match exactly)
- `rtlamr2mqtt-addon/app/mqtt_publisher.py`: topics, LWT, re-discovery rules
- `rtlamr2mqtt-addon/app/meter_reader.py`: sleep cycle, watchdog, recovery paths
- `rtlamr2mqtt-addon/app/helpers/read_output.py`: `format_number` semantics
- `rtlamr2mqtt-addon/config.yaml`: add-on options schema
- `docs/ideas/2026-11-05-go-single-binary.md`: original design notes for this project

**rtlamr2mqtt is our sibling project, and its issue tracker is a list of failure modes to avoid**
(decided with the user). Before designing or changing a behavior, check the sibling's open
and recent issues for that area (`gh issue list -R allangood/rtlamr2mqtt --state all`) and make
sure rtlamr2ha does not repeat them. The issues already checked, and how rtlamr2ha handles
them, are in *Sibling issues* below. Add a row when a new one is checked.

Upstream sources to vendor or study:
- rtlamr: https://github.com/bemasher/rtlamr. Vendor **v0.9.7**. It has decoder fixes (IDM
  copy bug, SCM+ struct tag) and float32 DSP that the v0.9.5 shipped by rtlamr2mqtt lacks.
  Upstream is active again, so watch for new fixes.
- librtlsdr: https://gitea.osmocom.org/sdr/rtl-sdr (pin **v2.0.3**, the version the old stack ships)

## License

**AGPL-3.0** (see `LICENSE`). rtlamr is AGPL-3.0 and librtlsdr is GPL-2.0+, both compatible.
Vendored code keeps its upstream copyright headers. Credit both projects in the README.

## Architecture

```
                ┌──────────── internal/sdr ────────────┐
RTL-SDR (USB) ─►│ Source interface                     │
                │  ├─ USBSource   (cgo + librtlsdr)    │
IQ file ───────►│  └─ FileSource  (replay, tests)      │
                └──────────────┬───────────────────────┘
                               │ IQ sample blocks (chan)
                ┌──────────────▼─── internal/decode ───┐
                │ protocol registry: scm, scm+, idm,   │
                │ netidm, r900, r900bcd                │
                └──────────────┬───────────────────────┘
                               │ meter.Reading (chan)
                ┌──────────────▼─── internal/app ──────┐
                │ filter by meter ID · dedupe          │
                │ listen mode · sleep cycle · watchdog │
                └──────────────┬───────────────────────┘
                               │ meter.Reading (chan)
                ┌──────────────▼─── internal/mqtt ─────┐
                │ connect/LWT/reconnect · discovery    │
                │ (internal/ha payloads) · state/attrs │
                └──────────────────────────────────────┘
```

### Layout (✓ = exists)

```
✓ cmd/rtlamr2ha/            main: --config, signal handling, wiring (MQTT not yet; --replay as source)
✓ internal/config/          load + validate config (add-on options.json / standalone YAML)
✓ internal/sdr/             Source interface, FileSource (replay)
✓ internal/sdr/usb/         dongle Source: librtlsdr read_async (cgo); cgo-free builds report "no USB"
✓ internal/decode/          wrapper: protocol selection, tuning, cross-block dedupe, Message → Reading
✓ internal/decode/rtlamr/   vendored upstream rtlamr v0.9.7 decoders (see its README; do not edit)
✓ internal/meter/           Reading type, protocol names, Format (format_number)
✓ internal/app/             Pipeline: rounds of source → decoder → (protocol, ID) filter → unique;
                            sleep cycle, watchdog, restart backoff, wedged-receiver detection
✓ internal/rtltcptest/      fake rtl_tcp server: TEST TOOLING ONLY (feeds upstream rtlamr)
✓ internal/testfiles/       locate local testdata/ captures, fail with instructions if missing
✓ internal/iqsynth/         synthetic IQ captures with chosen field values, for every protocol
✓ internal/ha/              topics + discovery/state/attributes payloads (pure; golden vs rtlamr2mqtt)
✓ internal/mqtt/            Publisher (autopaho, MQTT v5): discovery, LWT, reconnect, expire refresh
✓ internal/mqtt/mqtttest/   in-process mochi broker that records messages, for tests
✓ internal/supervisor/      HA Supervisor API client (MQTT service discovery)
✓ tools/iqserve/            serve an IQ file over rtl_tcp (feeds upstream rtlamr for references)
✓ tools/iqsynth/            write the synthetic golden captures
✓ testdata/iq/              captures + upstream rtlamr references; LOCAL ONLY, not in git
✓ addon/                    HA add-on: config.yaml (options schema, image), DOCS.md, CHANGELOG, icon
✓ repository.yaml           makes this GitHub repo an add-on repository
✓ Dockerfile                RELEASE image (cross-compiled, glibc-only binary); dev image is .devcontainer/
✓ scripts/image-smoke-test  release image end to end against a real Mosquitto (Docker or Podman)
✓ rtlamr2ha.example.yaml    documented example config (a test loads it, keep it warning-free)
```

Keep `internal/decode` and `internal/sdr` free of MQTT and HA knowledge. The decoder layer must
be reusable for a `--record` / `--replay` workflow and for future sinks.

### Core design rules

- **One `context.Context` tree.** `main` creates a root context cancelled on SIGTERM/SIGINT.
  Every goroutine takes a context and exits when it is cancelled. Use `errgroup` to run the
  pipeline stages so one fatal error stops all of them.
- **Channels between stages, bounded.** When the reading channel is full, drop the **oldest**
  reading and log a warning (same as the old app). Never block the SDR read loop on MQTT.
- **Typed readings.** Each decoder returns a common `meter.Reading` struct:
  `MeterID string`, `Protocol string`, `Consumption uint64`, `Time time.Time`, plus
  `Attributes map[string]any` for protocol-specific fields. This removes the Python
  `METER_ID_KEYS` / `CONSUMPTION_KEYS` guessing. Each decoder knows its own ID and consumption fields.
- **Pluggable protocol registry.** A protocol declares its data rate, preamble, packet length,
  center-frequency requirements, and a parse function. Adding a meter type means adding one
  registry entry plus golden tests, without touching the pipeline. Today this is upstream's
  `protocol.RegisterParser` registry. Our own protocols go in new packages that register the
  same way, never inside `internal/decode/rtlamr/`.
- **Meters are matched by (protocol, ID), never by ID alone.** IDM and NetIDM share a frame
  format and CRC, so every IDM packet also decodes as a garbage NetIDM message and vice versa.
  R900 and R900BCD both decode from every R900 packet. rtlamr2mqtt matched on ID only, so a
  user with meters of both protocols got bogus second readings. `app.MeterKey` fixes this.
- **Unique filter** (`unique`, default on, as rtlamr2mqtt always passed `-unique=true`):
  drop a reading whose checksum equals the previous one for the same (protocol, ID). When the
  sleep cycle exists, reset this state on every wake, because the old app restarted rtlamr
  after each sleep, which cleared it.
- **Graceful shutdown under 30s.** The add-on `timeout` is 30s. On shutdown: stop the SDR,
  publish `offline` to `{base_topic}/status`, then disconnect from MQTT cleanly.

### SDR source and the wedged-USB problem (highest risk)

Most bug fixes in the Python project came from hung or failing dongles. Back then the fix was to
kill `rtl_tcp`. In-process you cannot kill a blocked C call, so **design recovery in from day one**:

- Read samples with `rtlsdr_read_async` on a dedicated goroutine. Pin it with
  `runtime.LockOSThread` if needed. Stop it with `rtlsdr_cancel_async`.
- **Split of responsibilities (implemented in `internal/app`, #5):** the `Pipeline` runs the
  source in *rounds*. Each round is one `Source.Run`, which opens the device, and the device
  is closed when it returns. A round ends when:
  - every meter has reported (sleep cycle), or
  - the **watchdog** fires: no configured meter (any meter in listen mode) was *decoded* for
    `watchdog_timeout`. Repeats suppressed by the unique filter still count, since they prove
    reception. Meters that aren't configured don't count. Or
  - the source returns an error.

  Failed rounds (watchdog or error) are restarted after `[2, 5, 10, 20, 30]` s, then every
  30 s **forever** (logged as errors once the schedule is used up). A round that heard a meter
  starts the schedule again. **Never exit for a failure that can heal** (decided with the
  user): the HA Supervisor watchdog makes 10 restarts per 30 minutes and then leaves the
  add-on stopped for good, with no notification (home-assistant/supervisor#7190, sibling
  #441/#482). Retrying in-process recovers by itself once the dongle is replugged or the
  broker is back. The only fatal case is a source that does not return within `StopTimeout`
  (10 s) of being cancelled: it is **wedged** in a C call that cannot be interrupted, and only
  a new process helps.
- **Implemented (#7, validated on hardware 2026-12-20 with an R820T dongle):**
  `internal/sdr/usb`. The librtlsdr calls sit behind a small `device` interface
  (`rtlsdr_cgo.go`). The Go logic (`usb.go`) is tested with a fake device: tuning order, block
  assembly from uneven USB transfers, the 5 s no-samples error, a vanished device, and
  `cancel_async` not returning (→ `ErrWedged`, device left open). The C callback only copies
  and does a non-blocking send (drops are counted), because blocking it would block
  `cancel_async`. Without hardware, CI checks that the real librtlsdr finds no device and that
  the C trampoline → `//export` → `cgo.Handle` path works.
  **With a dongle**, run the hardware test:
  `scripts/dev env RTLSDR_HARDWARE=1 go test -v -run TestHardware ./internal/sdr/usb/`.
  At startup the CLI lists the dongles and waits **indefinitely** for `device_id` to appear,
  logging an error every 30 s. Dropped samples (the decoder falling behind a slow CPU) are
  logged as a warning at most every 30 s. Each round logs `receiving samples` (Info) on the
  first chunk, and the pipeline logs `receiver alive` (Info) every `Heartbeat` (5 min) while
  the receiver is open, with samples, decoded packets, configured meters heard and other
  meters. A silent log otherwise looked like a stuck receiver (first field report). The
  `[R82XX] PLL not locked!` that librtlsdr prints once per open is harmless: it comes from
  the filter calibration at 56 MHz in `r82xx_init`. A failed tune would print it a second
  time. No USB reset (`libusb_reset_device`) between
  restarts: the sibling's reset is the same call (pyusb `device.reset()`), and its #441 shows
  it does not clear the stall that needs a replug. Add it only if hardware shows it helps.
- cgo layout rule: the file with `//export` (`callback_cgo.go`) may only *declare* C
  functions, so the trampoline is defined in `rtlsdr_cgo.go`. Never add a `.c` file: it breaks
  `CGO_ENABLED=0` builds.
- **The USB source's own job:** return an error when no *samples* arrive for a few seconds
  (stuck USB read; the rtl_tcp client used 5 s). Then the pipeline restarts it. Inside one
  `Run`, it may also try to recover in place: re-tune → close/reopen → USB reset
  (`libusb_reset_device`). It must make `Run` return promptly when cancelled, or the pipeline
  declares it wedged.
- After a USB reset the device can drop out of enumeration for a moment. Retry the lookup
  for a few hundred ms before giving up (lesson from `usb_utils.reset_usb_device`).
- If `rtlsdr_cancel_async` itself hangs past a deadline, log it and exit. Do not leak a stuck thread.

### Sleep cycle (`general.sleep_for`)

When `sleep_for > 0`: once every configured meter has reported, **or after `MaxListen` (5
minutes)**, close the SDR device, wait `sleep_for` seconds (cancellable by context), then reopen
and tune. The cap is fixed (decided with the user, not a setting): without it one meter that
rarely transmits, or is out of range, keeps the receiver open forever (sibling #445, #252,
whose workaround was rtlamr's `-duration=300s` in the dropped `custom_parameters`). A round
that hits the cap logs the meters not heard. This replaces the old
"kill both processes, restart, tickle" sequence. Listen mode forces `sleep_for = 0`.
Implemented as pipeline rounds (see above). Each round starts with a fresh unique filter
(rtlamr2mqtt restarted rtlamr, which cleared it) and a fresh decoder (`Decoder.Reset`).

### Listen mode (`general.listen_mode`)

Decode `meter.ListenProtocols` (scm, scm+, idm, r900, the same set as rtlamr `-msgtype=all`)
with no ID filter. Log each newly seen (protocol, meter) once. Publish nothing. Its purpose is
to help users find their meter IDs, so the log line must be easy to read. Known gap: a NetIDM
meter shows up as `idm` with a garbage consumption, because the frames are identical.
Improving this (for example decoding both and flagging the ambiguity) is an open follow-up.

### Frequency planning

rtlamr chooses one center frequency and sample rate that cover all enabled protocols. Keep that
behavior: derive the tuning from the enabled protocols (configured meters, or all protocols in
listen mode). `decode.New` does this. Sample rate = 32768 × chip length. Center frequency is the
midpoint of the enabled protocols' frequencies (912.49 MHz when R900 at 912.38 MHz is mixed with
the ERT protocols at 912.60 MHz). Upstream picks whichever protocol it registered last, which is
random because it iterates a map. Do not assume one band forever. Protocols on other bands (for example wM-Bus at
868 MHz) will need time-slicing or a second dongle later.

## Compatibility Contract (drop-in for rtlamr2mqtt users)

Users must be able to switch from rtlamr2mqtt without losing HA entities or history. **The MQTT
output must be compatible**, and golden tests enforce this. `internal/ha/testdata/
rtlamr2mqtt_discovery.json` is the output of rtlamr2mqtt's *own* `meter_discover_payload`. It
was generated by running the Python code, not written by hand. Regenerate it only that way. JSON
key order may differ (HA does not care). Values and types may not differ: for example,
`serial_number` is a JSON number, and `reading` is a string when `format` is set, a number
otherwise.

### Topics

```
{base_topic}/status                       "online" / "offline" (LWT payload "offline", qos 1, not retained)
{base_topic}/{meter_id}/state             {"reading": "<formatted>", "lastseen": "<RFC3339 local, seconds>"}
{base_topic}/{meter_id}/attributes        decoder raw fields + "protocol"
{ha_autodiscovery_topic}/device/{meter_id}/config   HA device discovery payload
```

All publishes use qos 1 and are not retained (same as the old app).

### Discovery payload

Reproduce `ha_messages.meter_discover_payload` exactly: device block (`identifiers:
["meter_<id>"]`, name, manufacturer default `RTLAMR2MQTT`, model default `Smart Meter`,
serial_number), origin block, and two components, `<id>_reading` and `<id>_lastseen`, with the
same `unique_id`s. Optional meter keys (`unit_of_measurement`, `icon`, `device_class`,
`state_class`, `expire_after`, `force_update`) are merged into the reading component only when
set. `state_class` defaults to `total_increasing`. The origin `name` and `support_url` may change
to rtlamr2ha. `unique_id`s and `identifiers` must not change.

### Discovery timing rules (each one fixed a real bug)

- Publish discovery, then `online`, right after every (re)connect.
- Subscribe to `ha_status_topic`. When HA publishes `online`, **wait 2 seconds** and then
  re-publish discovery and `online`. HA drops discovery sent before it is ready.
- Re-publish discovery every `mqtt.discovery_interval` seconds (default 300). This covers HA and
  the broker restarting together, when the `online` message is missed.
- Publish `online` before each state update.
- New in rtlamr2ha: for meters with `expire_after`, re-send the last state every
  `expire_after/2`. Unique filtering suppresses unchanged readings, and without the re-send a
  flat meter (water at night) would turn unavailable.

### MQTT client pitfalls (found the hard way, see `internal/mqtt` tests)

- The client is `paho.golang/autopaho`, which speaks **MQTT v5 only**. Mosquitto has supported
  v5 since 1.6 (2019), and the HA Mosquitto add-on supports it. Brokers limited to 3.1.1 will
  not work. This is a deliberate choice.
- **Do not use autopaho's `AwaitConnection` to gate publishing.** It returns *before*
  `OnConnectionUp` runs (so a reading could precede discovery), and it keeps returning
  "connected" while a dead connection is being torn down (instant retries then fail and drop
  the reading). The publisher tracks connection *generations* itself (`ensureAnnounced`) and,
  after a failed publish, waits for a reconnection or `RetryDelay` before retrying.
- autopaho calls `ReconnectBackoff(0)` **before the first attempt**. Use
  `autopaho.NewConstantBackoff`, which is 0 for attempt 0. A plain constant function delays
  every startup.
- mochi v2.7.9 (test broker only) can deadlock in `Server.Close` while a client is
  disconnecting (recursive `RLock` in `Clients.GetByListener`). `mqtttest.Broker.Stop` waits for
  disconnects first and puts a deadline on `Close`.
- `mqtttest.Broker` installs its recording subscription **before** it starts listening. A
  publisher that reconnects every few ms can connect the moment the listener opens and
  publish discovery at once; a subscription made after `Serve` missed it (a flaky
  `TestReinstalledBrokerWithNewPasswordIsFound` in CI).
- These tests are timing-based. Before merging changes to `internal/mqtt`, run them repeatedly
  under the race detector: `go test -race -count=20 ./internal/mqtt/`.

### Value formatting

`format` (for example `"######.###"`): each `#` is one digit of the raw integer consumption,
zero-padded on the left. If the number has more digits than placeholders, the integer part grows
and the decimals stay in place. Without `format`, publish the raw integer. Port the existing test
cases from `../rtlamr2mqtt/rtlamr2mqtt-addon/tests/test_read_output.py`.

### Configuration

Keep the rtlamr2mqtt config shape (`general`, `mqtt`, `meters`) so existing add-on options and
YAML files load unchanged. Rules:

- Config lookup order: `--config` flag, then `/data/options.json` (add-on), then `/etc/rtlamr2ha.yaml`.
  Also accept `/etc/rtlamr2mqtt.yaml` as a fallback to ease migration.
- If `mqtt.host` is unset and `SUPERVISOR_TOKEN` is present, get the broker from
  `GET http://supervisor/services/mqtt` (host, port, username, password, ssl). `Load` only
  marks `MQTT.FromSupervisor`; `MQTT.Discover` asks after the logger exists, **retries
  forever** (2, 5, 10, then every 30 s) and logs the Supervisor's reason on each failure. At
  boot the Supervisor or the Mosquitto add-on may come up after us (sibling #482).
  The publisher then **asks again before every reconnection attempt** (`mqtt.Options.Lookup`,
  `MQTT.SupervisorLookup`), so a reinstalled Mosquitto (new `addons` password: it lives in the
  add-on's `/data/system_user.json`) or a replacement broker add-on (new host) is picked up. A
  failed lookup keeps the last known broker. Without this, never exiting would mean retrying a
  stale broker forever (sibling PR #485).
- Meter IDs are **strings** internally, even though the config holds them as ints.
- Validate at startup and fail fast with a clear message: no meters and no listen mode,
  unknown protocol, negative watchdog, TLS files that do not exist.
- **Radio settings are derived, not configured** (decided with the user). Protocols, ID filter,
  center frequency and sample rate all follow from the configured meters (`decode.New`).
  Symbol length is fixed at rtlamr's default of 72. Dedupe of identical repeats is always on.
  There is no ppm setting: these meters hop frequencies and the decoder's ~2.4 MHz window
  absorbs dongle drift.
- **Only hardware/setup settings are exposed:** `general.device_id` (which dongle; consider
  matching by serial too) and an optional `gain` (tenths of a dB is internal; the user gives
  dB). Automatic gain is the default.
- **Obsolete keys are tolerated, never fatal:** `custom_parameters` (the add-on's defaults
  include `custom_parameters: {}`, so every install has it) and `general.rtltcp_host`. Ignore
  them. Log one warning if they hold a non-empty value.
- Unknown keys (typos) are warnings, not errors. Every validation error is collected and
  reported at once, with its key path (`meters[2].protocol: ...`), and the process exits 2.
- `listen_mode: true` ignores `meters` (decode everything), forces `sleep_for` to 0, and needs
  no broker (nothing is published, and the broker is not resolved).
- `meters[].name` defaults to `Unknown Meter` (rtlamr2mqtt behavior). IDs may be numbers or
  numeric strings; they are normalized (no leading zeros) and must fit in 32 bits. **Each ID may
  appear once**, even under different protocols: MQTT topics and HA `unique_id`s are keyed by
  ID alone (rtlamr2mqtt compatibility), so two meters with one ID would collide.
- If the decoder cannot keep up with the sample rate, log a clear warning (implemented: the
  USB source logs dropped samples). That is the signal for whether a symbol-length setting is
  ever needed (rtlamr suggests lower values for weak CPUs). Do not add the setting
  preemptively. CPU on the dev machine: about 40% of one core for four protocols, the same as
  rtl_tcp + rtlamr.
- An old `device_id` of `"bus:device"` (e.g. `"003:007"`, from early rtlamr2mqtt) is a
  warning, and the first dongle is used (sibling #414).

## Sibling issues (rtlamr2mqtt)

Checked on 2026-12-20. Open issues first, then closed ones that still apply to a redesign.

| Sibling issue | What went wrong there | rtlamr2ha |
|---|---|---|
| #482 | Supervisor broker lookup failed silently; the add-on exited and stayed down | `MQTT.Discover` logs the reason and retries forever |
| PR #485 | Broker looked up only at startup: a reinstalled or replaced broker add-on was never found again | The publisher asks the Supervisor again before every reconnection attempt |
| #481 | `lastseen` was the publish time, so readings queued during a broker outage looked fresh | `lastseen` is the decode time (`Reading.Time`); the `expire_after` refresh re-sends the stored payload, unchanged |
| #445, #252 | Sleep only after *every* meter reported; one rare meter kept the receiver on | `MaxListen` caps a round at 5 minutes and logs the missing meters |
| #441, #436 | USB stream stalls; the libusb reset does not clear it; the add-on ends up stopped | Never exits on receiver failure, retries every 30 s; waits for a missing dongle indefinitely |
| supervisor#7190 | HA watchdog: 10 restarts per 30 min, then stopped for good | Only a wedged USB cancel exits |
| #415, #409 | High CPU, or a decoder that cannot keep up, with no sign in the log | Same decoder cost as rtlamr (no regression); dropped samples are logged |
| #414, #282 | `device_id` as `"bus:device"`, which also changes on re-enumeration | Index only; an old `bus:device` value is a warning |
| #312 | Fixed MQTT client ID: two instances kicked each other off, and the LWT went "offline" | Random client ID per process |
| #442 | `format` with too few `#`: readings past a rollover were wrong | Extra digits grow the integer part (tested); the decimals stay in place |
| #426, #428 | A stray quote in the formatted reading | Typed formatting, golden tests |
| #377 | Stale *retained* discovery from old versions | Nothing is retained (same as rtlamr2mqtt today) |
| #382, #340 | A planned sleep was taken as a crash, doubling the cycle | Rounds are explicit: sleep and failure are different results (tested) |
| #347 | Several dongles: choose by serial | Open (multi-dongle is out of scope for v1); the log lists each dongle's serial |

## Development Environment: everything runs in a container

**Never install tools on the host and never run `go`, linters or tests on the host.** All
development happens in the dev container defined in `.devcontainer/Dockerfile`. Run every command
through `scripts/dev`:

```bash
scripts/dev                         # interactive shell in the container
scripts/dev <command...>            # run one command in the container
scripts/dev build                   # force an image rebuild
scripts/dev clean-cache             # drop the Go module/build cache volume
```

- On this machine `docker` is **rootless Podman** (5.x). `scripts/dev` detects Podman or Docker
  and handles ownership, so files the container creates in the repo belong to the host user.
- The image rebuilds automatically when `.devcontainer/Dockerfile` changes. To add a tool, edit
  that Dockerfile with a pinned version. Do not install it in a running container or on the host.
- The repo is mounted at `/workspace`. `../rtlamr2mqtt` is mounted **read-only** at
  `/reference/rtlamr2mqtt`. Go caches live in the `rtlamr2ha-dev-cache` volume (`/cache`).
- `/dev/bus/usb` is passed through when the host has it, for testing with a real dongle. The
  current dev host has **no USB**, so hardware paths must be testable through fakes and IQ replay.
- `.devcontainer/devcontainer.json` uses the same image for VS Code.

What the image contains:

| Tool | Version | Purpose |
|---|---|---|
| Go (cgo enabled) | 1.27 (trixie) | build/test |
| librtlsdr (+ headers) | v2.0.3 from source | cgo `USBSource`; `rtl_tcp`, `rtl_test`, `rtl_sdr` for debugging and captures |
| libusb-1.0 | distro | USB access, `libusb_reset_device` |
| `rtlamr` / `rtlamr-v0.9.5` | v0.9.7 / v0.9.5 | golden-test reference output; parity checks against what users run today |
| golangci-lint | v2.16.0 | lint |
| gopls, dlv, goimports, gotestsum, govulncheck | pinned | editor, debugging, test output, vuln scan |
| mosquitto, mosquitto_sub/pub | distro | MQTT end-to-end checks |

## Commands

All of these run through `scripts/dev`:

```bash
scripts/dev go build ./cmd/rtlamr2ha
scripts/dev go test ./...
scripts/dev go test ./internal/decode -run TestSCM -v     # single test
scripts/dev go test -race ./...         # run before committing concurrency changes
scripts/dev go vet ./...
scripts/dev golangci-lint run           # lint (config in .golangci.yml)
scripts/dev govulncheck ./...

# With an RTL-SDR plugged in (scripts/dev passes /dev/bus/usb through)
scripts/dev env RTLSDR_HARDWARE=1 go test -v -run TestHardware ./internal/sdr/usb/

# Packages that need no hardware must also build and test without cgo:
scripts/dev env CGO_ENABLED=0 go test ./internal/config ./internal/ha ./internal/meter ./internal/mqtt

# Replay a recorded IQ file through the pipeline (no dongle needed); readings go to the
# config's MQTT broker (try: scripts/dev bash -c 'mosquitto -d && ...'), or only to the log in
# listen mode.
# Meters, listen mode and verbosity come from the config file. --symbol-length only describes
# the replay file (the product always uses 72).
scripts/dev go run ./cmd/rtlamr2ha --config rtlamr2ha.example.yaml \
    --replay testdata/iq/synth_mixed_cl32.bin --symbol-length 32

# Create/refresh the local testdata/ folder (required after a fresh clone: it is not in git)
scripts/dev scripts/golden-reference
```

The production/add-on image (`addon/Dockerfile`, multi-arch) is separate from the dev image.
Build it with `docker build` on the host, which is allowed because it only invokes the
container engine.

Put the cgo USB source behind a build tag (for example `//go:build cgo`) so that pure-Go
packages and their tests build without librtlsdr.

## Testing

Follow TDD. Every package except the cgo USB wrapper must be testable without hardware.

- **Decoders: golden tests.** `testdata/iq/<name>.bin` captures, each with
  `<name>.rtlamr-v0.9.7.jsonl` recorded from the **upstream rtlamr binary**. `tools/iqserve`
  serves the file over rtl_tcp to that binary, and `scripts/golden-reference` regenerates
  everything. `internal/decode` must match the reference exactly, compared as a multiset
  because upstream's message order is not deterministic. Parity with rtlamr is the acceptance
  bar. A `rtlamr-v0.9.5` reference is kept alongside to document what changes for upgrading
  rtlamr2mqtt users. **Policy: no new protocol and no decoder change without real captures in
  `testdata/`.** Details in `testdata/README.md`.
- **`testdata/` is local only** (git-ignored, by the user's decision). `scripts/golden-reference`
  rebuilds it from scratch: it downloads the upstream sample (pinned commit, SHA-256 checked)
  and regenerates the synthetic captures and references deterministically. Tests locate files
  through `internal/testfiles`, which fails with these instructions when a file is missing.
  Real captures added later exist only on the machine that has them. Note them in
  `testdata/README.md` and keep a copy outside the repo.
- The v0.9.5 references are **not reproducible**: its IDM attribute corruption is a data race
  and changes from run to run. Never assert on them. Only v0.9.7 references are test inputs.
- **Synthetic captures** (`internal/iqsynth`) encode packets of every protocol with chosen
  field values. Use them for pipeline tests and edge cases (block boundaries, end of stream,
  repeats). They complement real captures but do not replace them: the synthesizer and the
  decoder could share a misunderstanding of a protocol.
- **Decoder facts:** `Decoder.Reset` *rebuilds* the decoder. The R900 parser keeps its own
  sample history, and splicing it onto zeroed buffers decodes an all-zero frame, which is a
  valid R900 codeword. Readings with meter ID 0 are dropped (`decode.ErrNoMeterID`). The
  wrapped upstream `protocol.Decoder` is held by pointer and must never be copied, because
  parsers keep a pointer to it.
- **Flushing:** a packet is only reported once the longest enabled packet length has passed
  its preamble. Finite streams need `Decoder.FlushBytes()` of trailing silence
  (`FileSource.PadBytes`). Tests that build their own streams must pad the same way.
- **`--record FILE [--record-seconds N]`** (default 60 s, about 4.7 MB/s at chip length 72)
  saves the raw samples the receiver gets, plus `FILE.json` with sample rate, center
  frequency, chip length, gain and version. This is how users send captures of new or broken
  meters, and how real captures for golden tests are made. It records *everything*, not only
  stretches around decoded packets like rtlamr's `-samplefile`, because an unknown meter is
  never decoded. Use `listen_mode` while recording so every protocol is tuned for. Replay a
  capture with `--replay FILE --symbol-length <chip_length from the .json>`. `sdr.Recorder`
  wraps any `Source` and keeps recording across pipeline rounds until the limit.
- **Pipeline:** drive `internal/app` with a fake `Source` (IQ file or synthetic) and a fake sink.
  Test the sleep cycle, the watchdog triggers, drop-oldest backpressure and shutdown with
  short timeouts. Timing is tested with real time and short configurable durations (ms):
  `Backoff`, `StopTimeout`, `SleepFor`, `Watchdog`, `RetryDelay`. Tests wait for *events*
  (readings, messages, source runs) with deadlines, not fixed sleeps. Scripted fake sources
  (`internal/app/supervise_test.go`) cover each `Source.Run` outcome. Stress-run timing tests
  (`-race -count=15+`) before merging changes to them.
- **MQTT:** test payloads and topics as pure functions (golden JSON). Test connection behavior
  (LWT, reconnect, re-discovery on `homeassistant/status = online`) against an in-process
  broker (for example `mochi-mqtt/server`), not a mock.
- **Config:** port the cases from `../rtlamr2mqtt/rtlamr2mqtt-addon/tests/test_config.py`,
  including loading real add-on `options.json` files.
- An end-to-end test with Docker Compose (Mosquitto + replay source) replaces the old shell-script mocks.

## Code Style

- Standard Go: `gofmt`/`goimports`, `golangci-lint` clean, idiomatic error wrapping
  (`fmt.Errorf("open device %d: %w", idx, err)`).
- Logging: `log/slog`. Use structured fields (`slog.String("meter_id", id)`), not formatted
  strings. Map `general.verbosity` (`debug|info|warning|critical|none`) to slog levels.
  **Never log MQTT passwords or tokens.**
- Prefer the standard library. Each new dependency must be justified. Expected ones: an MQTT
  client (`github.com/eclipse/paho.golang` with `autopaho`, behind a small interface),
  `gopkg.in/yaml.v3`, `golang.org/x/sync/errgroup`.
- No package-level mutable state. Pass dependencies explicitly. Any goroutine you start must
  have an owner that waits for it to exit.
- Keep vendored rtlamr code in its own directory, with a `README` that names the upstream
  commit and lists every local change, so upstream fixes can still be merged. **Never run
  `gofmt -w` or `goimports -w` on `internal/`** as a whole: that rewrites vendored files.
  Format the packages you changed. CI verifies `internal/decode/rtlamr/UPSTREAM.sha256`.

## Versioning and Releases

Date-based `YYYY.M.D`, same as rtlamr2mqtt. The version lives in `addon/config.yaml` and is
injected at build time (`--build-arg VERSION` → `-ldflags "-X main.version=..."`).

**Release process:** bump `addon/config.yaml` `version` and add an `addon/CHANGELOG.md` entry
in a PR. After it merges, publish a GitHub release whose tag equals that version.
`.github/workflows/release.yml` then checks the tag, builds natively on amd64 and arm64
runners, runs `scripts/image-smoke-test`, and pushes to GHCR:
`ghcr.io/allangood/{amd64,aarch64}-rtlamr2ha:<version>` (what the add-on installs) and the
multi-arch `ghcr.io/allangood/rtlamr2ha:<version>` / `:latest`. Publishing is the user's
decision: never create a release or push images without being asked.

## Release Image

- `./Dockerfile` cross-compiles in a `$BUILDPLATFORM` stage. libusb (from source, **no
  udev**, checksum-pinned) and librtlsdr (`rtlsdr_static`) are built as static libraries and
  linked through `pkg-config --static`. The binary needs only glibc (verified: `NEEDED
  libc.so.6` only). The final stage on `debian:trixie-slim` has **no `RUN`**, so any arch
  builds on any host without emulation. The dev host has no binfmt/QEMU.
- CI builds and smoke-tests the image natively on `ubuntu-latest` (amd64) and
  `ubuntu-24.04-arm` (arm64), and cross-builds arm64 from amd64. The add-on is linted with
  `frenck/action-addon-linter`.
- `internal/config` tests check `addon/config.yaml`: every schema key must be understood by
  the loader (and none may be obsolete), and the default options must load cleanly.

## Open Decisions (resolve before the code they affect)

1. **HA REST API sink** (no broker needed), described in the design notes. Out of scope for v1.
   Keep the publisher behind an interface so it can be added later.
2. **Multiple dongles / multi-band** support. Out of scope for v1. Do not design it out.

## Status and Next Steps

Every increment is its own PR, merged when CI is green.

**Done (no USB needed):**
- #1: vendored rtlamr v0.9.7 decoders with golden parity against the upstream binary (all six
  protocols at chip lengths 32 and 72, plus the real upstream SCM capture), `FileSource`, the
  `Pipeline` ((protocol, ID) filtering, unique filter, drop-oldest backpressure), and a CLI that
  prints JSON lines.
- #2: remote rtl_tcp removed; USB is the only source.
- #3: `internal/config` + `internal/supervisor`: rtlamr2mqtt-compatible config with Supervisor
  broker discovery. The CLI takes `--config`.
- #4: `internal/ha` + `internal/mqtt`: Home Assistant discovery and publishing with the
  rtlamr2mqtt timing rules, plus the `expire_after` refresh. The binary publishes to MQTT
  (end-to-end tests go from an IQ file to MQTT messages). Checked against real Mosquitto,
  including the last will.
- #5: receiver supervision in `internal/app`: sleep cycle, watchdog, restart backoff with
  give-up, and wedged-receiver detection. Plus `Decoder.Reset` and the ID 0 guard.

- #6: `--record` (raw capture + metadata) for bug reports and golden tests.
- #7: `internal/sdr/usb`: the dongle source. Tested with a fake device plus the real librtlsdr
  without a dongle.

- #8: release image (cross-compiled, static libusb/librtlsdr), Home Assistant add-on
  (`addon/`, `repository.yaml`), user README, CI image smoke tests on amd64 + arm64, and an
  inert release workflow.
- #9: first hardware run (RTL2838 + R820T): `TestHardware` passes (2.40 MS/s for 2.36
  requested, no drops, clean cancel); its rate is now timed from the first block, because
  opening and tuning take a few hundred ms. Listen mode and `--record` work on the dongle.
  No meter was in range: upstream rtlamr via rtl_tcp heard none either in the same 90 s.
  Watchdog restarts on the dongle: six rounds of open → stream → close with the 2/5/10/20/30 s
  backoff, then a clean give-up (no hang, no wedged cancel).
- #10: docs: no compatible meter near the dev machine.
- #11: lessons from the sibling's issues (see *Sibling issues*): never exit on failures that
  can heal (receiver, missing dongle, Supervisor broker lookup), `MaxListen` for the sleep
  cycle, a dropped-samples warning, old `bus:device` `device_id` tolerated.

- #12: **first release, 2026.12.20** (2026-12-20). `release.yml` built, smoke-tested and pushed
  `ghcr.io/allangood/{amd64,aarch64}-rtlamr2ha:2026.12.20` and the multi-arch
  `rtlamr2ha:2026.12.20` / `:latest`. The GHCR packages are public (anonymous pulls work), so
  nothing needed changing by hand.

- #14: field report from the user's test HA: a silent log after `[R82XX] PLL not locked!`.
  The receiver was fine, but nothing said so. Added the `receiving samples` line, the
  `receiver alive` heartbeat and a DOCS.md troubleshooting entry for the PLL line.
  CI also caught a race in `usb.Source`: when the read failed, `select` could pick the error
  over chunks already queued and drop real samples. Those chunks are now handed on first.
- #15: release 2026.12.21 with #14, so the user's test HA shows the new log lines.
- #16: from sibling PR #485: the publisher asks the Supervisor for the broker again before
  every reconnection attempt (the new password after a Mosquitto reinstall, or a new host).
- #17: release 2026.12.22 with #16.

**Next (needs the user or hardware):**
1. **Real meter captures come from users.** The dev machine has a dongle but **no compatible
   meter in range** (checked with upstream rtlamr too), so real-meter golden tests wait for
   `--record` captures attached to bug reports. Decoding with real meters is covered only by
   the upstream SCM sample and the parity tests against the rtlamr binary. Add a USB reset
   only if a field report shows it is needed. Still testable here on request: unplugging the
   dongle while running (needs the user's hands).
2. Field reports from the first release: watch this repo's issues (and the sibling's) for
   hardware behavior the dev machine cannot show.

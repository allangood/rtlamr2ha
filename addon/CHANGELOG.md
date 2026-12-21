# Changelog

## Unreleased

- With the broker from the Supervisor (no `mqtt.host`), the add-on asks the Supervisor again
  before each reconnection. A reinstalled Mosquitto add-on (new password) or a different
  broker add-on is found without restarting this add-on.

## 2026.12.21

- The log shows `receiving samples` once the dongle streams, so a working receiver with no
  meter in range is no longer a silent log.
- A `receiver alive` line every 5 minutes reports samples, decoded packets, configured meters
  heard and other meters in range: it tells "nothing in range" from "wrong meter ID".
- Troubleshooting: the `[R82XX] PLL not locked!` line at startup is harmless.

## 2026.12.20

First release of rtlamr2ha, the single-program successor of rtlamr2mqtt.

- One process: dongle driver (librtlsdr), meter decoders (rtlamr v0.9.7) and MQTT publisher.
  There is no rtl_tcp or rtlamr subprocess anymore.
- Same MQTT topics, discovery and unique IDs as rtlamr2mqtt: existing entities carry over.
- Meters are matched by protocol *and* ID: an IDM meter no longer also produces a garbage
  NetIDM reading, and an R900 meter no longer also produces a garbage R900BCD reading.
- IDM attributes `TamperCounters` and `PowerOutageFlags` are correct. rtlamr v0.9.5, used by
  rtlamr2mqtt, corrupted them.
- New `gain` option. `custom_parameters` and `rtltcp_host` were removed: radio settings are
  derived from the configured meters.
- `expire_after` meters are refreshed, so unchanged meters do not turn unavailable.
- The receiver restarts when it stops delivering data and keeps retrying, so it recovers by
  itself when the dongle is replugged. The add-on does not exit (Home Assistant's watchdog
  would give up after 10 restarts). It also waits for a dongle that is not plugged in yet, and
  for the Mosquitto add-on at boot, logging why.
- With `sleep_for`, a meter that is not heard no longer keeps the receiver on: it sleeps after
  5 minutes of listening and logs the missing meters.
- A warning when the CPU is too slow to decode everything the dongle receives.
- `lastseen` is when the meter was heard, not when the reading was sent, so readings sent
  after a broker outage do not look fresh.
- Requires an MQTT 5 broker (the Mosquitto add-on is).

# Changelog

## 2026.12.19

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
- The receiver restarts when it stops delivering data, and the add-on stops cleanly if the
  dongle is wedged.
- Requires an MQTT 5 broker (the Mosquitto add-on is).

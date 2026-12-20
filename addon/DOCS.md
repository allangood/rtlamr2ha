# RTLAMR2HA

Reads water, gas and electric meters over the air with an RTL-SDR USB dongle and publishes
them to Home Assistant through MQTT, with automatic discovery.

rtlamr2ha replaces **rtlamr2mqtt**. It is a single program: the dongle driver, the meter
decoders (from [rtlamr](https://github.com/bemasher/rtlamr)) and the MQTT publisher run in
one process. There is no `rtl_tcp` or `rtlamr` underneath to restart.

## Requirements

- An RTL-SDR dongle (RTL2832U), plugged into the Home Assistant machine.
- The **Mosquitto broker** add-on, or another MQTT broker that supports MQTT 5.
- Meters that broadcast in the 900 MHz ISM band: ERT meters (SCM, SCM+, IDM, NetIDM) and
  Neptune R900. These are mostly found in North America.

## Finding your meters

1. Set `listen_mode: true` under **general**, and leave **meters** empty.
2. Start the add-on and watch the log. Every meter in range is logged once:
   `new meter meter_id=33333333 protocol=scm+ consumption=1234567`
3. Match the IDs to the serial numbers printed on your meters, then add them under
   **meters** and turn `listen_mode` off.

## Configuration

```yaml
general:
  sleep_for: 60          # pause after every meter has reported, or after 5 minutes of
                         # listening (0 = read continuously)
  watchdog_timeout: 0    # restart the receiver after this many seconds without your meters
  verbosity: info        # debug, info, warning, critical or none
  device_id: 0           # which dongle, when several are plugged in
  # gain: 19.7           # tuner gain in dB; leave out for automatic gain (recommended)
  listen_mode: false
mqtt:                    # leave the broker settings out to use the Mosquitto add-on
  base_topic: rtlamr
  discovery_interval: 300
meters:
  - id: 33333333
    protocol: scm+       # scm, scm+, idm, netidm, r900 or r900bcd
    name: Water
    format: "######.###" # each '#' is a digit: 001234567 is shown as 001234.567
    unit_of_measurement: "m³"
    device_class: water  # current, energy, gas, power or water
    state_class: total_increasing
    # expire_after: 900  # seconds without a reading before Home Assistant shows "unavailable"
    # force_update: true
```

Radio settings are derived from your meters: there is nothing to tune. Each meter ID can be
configured once.

### Entities

Each meter becomes a device with two sensors: **Reading**, with the protocol's raw fields as
attributes, and **Last Seen**. A reading that has not changed is not sent again. With
`expire_after`, the last reading is re-sent before it expires, so a meter that is not moving
(water at night) does not turn unavailable.

## Moving from rtlamr2mqtt

- Use the same `base_topic` (default `rtlamr`). Your existing entities, and their history,
  carry over: topics and unique IDs are the same.
- Copy your **general**, **mqtt** and **meters** options. `custom_parameters` and
  `rtltcp_host` no longer exist. Use `gain` and `device_id` for the dongle instead.
- Stop rtlamr2mqtt first: only one program can use the dongle.

## When something is wrong

- **"no RTL-SDR dongle found"**: is the dongle plugged in? Try another USB port. Unplug and
  replug it, then restart the add-on.
- **"device busy"**: another add-on or program is using the dongle, for example rtlamr2mqtt
  or rtl_tcp.
- **`[R82XX] PLL not locked!`** once at startup is normal. librtlsdr prints it while it
  calibrates the tuner, before tuning to the meter frequency. The next line,
  `receiving samples`, confirms that the dongle is streaming.
- **Nothing is received**: every 5 minutes the log has a `receiver alive` line. Read it like
  this:
  - `packets=0`: nothing decodable reaches the antenna. Check the antenna and its placement
    (a few metres closer to the meters can make the difference), and that your meter is an
    ERT (SCM, SCM+, IDM, NetIDM) or R900 type.
  - `other_meters` above 0 and `meters_heard=0`: reception works, but the configured ID or
    protocol does not match your meter. Use `listen_mode` to find the right one.
  - `meters_heard` equal to `meters_configured`: everything is working.
- The add-on restarts the receiver when it stops delivering data, and keeps retrying every
  30 seconds for as long as it fails. It does not exit, so it recovers by itself when the
  dongle is plugged back in. If it keeps logging `restarting receiver`, unplug and replug the
  dongle.
- **"samples dropped: the decoder cannot keep up"**: the CPU is too slow or too busy for the
  radio. Close other heavy add-ons, or use `sleep_for` so the receiver rests between readings.
- **"not every meter reported"**: with `sleep_for`, the receiver listens for at most 5 minutes
  per cycle. The log names the meters it did not hear: check their IDs and protocols, or
  that they are in range.

To report a decoding problem, a short recording of the radio signal helps a lot. See the
project README (`--record`).

## Support

- Repository and issues: https://github.com/allangood/rtlamr2ha

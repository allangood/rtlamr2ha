# rtlamr2ha

Read water, gas and electric meters over the air with an RTL-SDR dongle and publish them to
Home Assistant through MQTT, with automatic discovery.

rtlamr2ha is the successor of [rtlamr2mqtt](https://github.com/allangood/rtlamr2mqtt). It is a
single Go program: the dongle driver ([librtlsdr](https://gitea.osmocom.org/sdr/rtl-sdr)),
the meter decoders ([rtlamr](https://github.com/bemasher/rtlamr)) and the MQTT publisher run
in one process. There is no `rtl_tcp` and no `rtlamr` subprocess to start, parse and restart.

Supported meters: ERT **SCM**, **SCM+**, **IDM**, **NetIDM** and Neptune **R900** /
**R900BCD**, in the 900 MHz ISM band (mostly North America).

## Home Assistant add-on

[![Add repository](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2Fallangood%2Frtlamr2ha)

Add this repository to the add-on store, install **RTLAMR2HA**, and follow its
documentation tab ([addon/DOCS.md](addon/DOCS.md)). It also covers moving from rtlamr2mqtt:
entities and history carry over.

## Docker

```bash
docker run -d --name rtlamr2ha --restart unless-stopped \
  --device /dev/bus/usb \
  -v /path/to/rtlamr2ha.yaml:/etc/rtlamr2ha.yaml:ro \
  ghcr.io/allangood/rtlamr2ha:latest
```

Start from [rtlamr2ha.example.yaml](rtlamr2ha.example.yaml), which documents every option.
An existing rtlamr2mqtt config works as is: obsolete options are ignored with a warning.

## Command line

```
rtlamr2ha [--config FILE]            read meters from the dongle (default config: /data/options.json,
                                     /etc/rtlamr2ha.yaml or /etc/rtlamr2mqtt.yaml)
          [--record FILE]            also save the raw radio samples (+ FILE.json)
          [--record-seconds N]       how much to save (default 60 s, about 4.7 MB/s)
          [--replay FILE --symbol-length N]  decode a recording instead of the dongle
```

### Recording for bug reports

If a meter is not decoded, or is decoded wrong, a recording lets it be fixed and tested:

```bash
docker run --rm --device /dev/bus/usb -v "$PWD:/out" \
  -v /path/to/config.yaml:/etc/rtlamr2ha.yaml:ro \
  ghcr.io/allangood/rtlamr2ha:latest --record /out/capture.bin --record-seconds 60
```

Use `listen_mode: true` while recording. Attach `capture.bin` and `capture.bin.json` to the
issue, compressed, with the meter's ID and the value it showed.

## Development

Everything runs in a container. See [CLAUDE.md](CLAUDE.md) for the architecture, the
compatibility contract with rtlamr2mqtt, and how testing works without a dongle.

```bash
scripts/dev scripts/golden-reference   # create the local test data
scripts/dev go test ./...
```

## License

[AGPL-3.0](LICENSE). The meter decoders are vendored from
[rtlamr](https://github.com/bemasher/rtlamr) by Douglas Hall (AGPL-3.0). The dongle driver is
[librtlsdr](https://gitea.osmocom.org/sdr/rtl-sdr) (GPL-2.0+), linked statically together with
[libusb](https://libusb.info) (LGPL-2.1+) in the release images.

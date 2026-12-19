# Vendored rtlamr

Decoder packages from [bemasher/rtlamr](https://github.com/bemasher/rtlamr), AGPL-3.0
(see `LICENSE` here; `r900/gf/LICENSE` covers the Galois field package).

- **Upstream version:** v0.9.7, commit `a33b1e6c1ff5285037aec1e7681db5c2ae5319f9` (2026-11-07)
- **Copied:** `crc/`, `csv/`, `protocol/`, `scm/`, `scmplus/`, `idm/`, `netidm/`, `r900/` (incl. `gf/`), `r900bcd/`, and their tests.
- **Not copied:** `main.go`, `flags.go` (the rtl_tcp receiver, output encoders and filters; replaced by
  `internal/sdr`, `internal/decode` and `internal/app`), `vendor/` (rtltcp client), `assets/`
  (`assets/sample.bin` lives in `testdata/iq/scm_cl78_upstream_sample.bin`).

## Local changes

Keep this list complete. Upstream files must stay byte-identical except for the items listed here.

1. Import paths rewritten from `github.com/bemasher/rtlamr/...` to
   `github.com/allangood/rtlamr2ha/internal/decode/rtlamr/...` (all files).
2. Added `r900/local_synth.go`: `R900.WithChecksum()`, used by `internal/iqsynth` to build valid
   R900 packets. It is a new file, so it never conflicts with upstream.

Local additions go in new files named `local_*.go`. Do not edit upstream files, and **do not
run `gofmt -w`/`goimports -w` over this directory**: upstream `protocol/parse.go` is not
gofmt-clean. This directory is excluded from golangci-lint and formatting (`.golangci.yml`).

`UPSTREAM.sha256` lists the checksum of every upstream file, after the import-path rewrite. CI
runs `sha256sum -c UPSTREAM.sha256` here, so any accidental edit fails the build.

## Updating from upstream

```bash
# inside scripts/dev, with upstream cloned at $UP and checked out at the new tag
for p in crc csv protocol scm scmplus idm netidm r900 r900bcd; do
  rsync -a --delete --exclude 'local_*.go' "$UP/$p/" "internal/decode/rtlamr/$p/"
done
grep -rl 'github.com/bemasher/rtlamr/' internal/decode/rtlamr \
  | xargs sed -i 's#github.com/bemasher/rtlamr/#github.com/allangood/rtlamr2ha/internal/decode/rtlamr/#g'
( cd internal/decode/rtlamr && find . -type f ! -name README.md ! -name 'local_*.go' \
    ! -name UPSTREAM.sha256 | sort | xargs sha256sum > UPSTREAM.sha256 )
scripts/golden-reference   # after bumping the rtlamr version in .devcontainer/Dockerfile
go test ./...
```

Then update the version and commit above.

## Upstream changes after v0.9.7 not yet relevant

- `14c9b33` (2026-11-17) "flag: fix tunergainmode behavior when no flags provided". This is a
  `main.go` change. v0.9.7 sends *manual* gain to rtl_tcp when no gain flag is given.
  rtlamr2ha has no rtl_tcp path, but the lesson applies to the USB source: automatic gain must be
  the default.

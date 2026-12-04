# SHACL 1.0 results for 27d337a

Recorded locally on 2026-12-04 against `v0.7.0-alpha.2`, commit
`27d337adebbe3e8f8264902f380e4f54b0ccb116` (Python `0.7.0a2`). The pinned W3C
suite revision is `40231dfb97c5b606d22ae733947c0d14b4f45c07`.

- 119 approved cases and one proposed case passed.
- One approved SHACL-SPARQL case failed as expected. It rejects `VALUES` on
  an unrelated variable under SHACL 1.0, while Shifty applies the SHACL 1.2
  rule for potentially pre-bound variables.
- CLI and Python file-input results matched in all 121 cases.

| File | Contents |
| --- | --- |
| [shifty-earl.ttl](shifty-earl.ttl) | EARL implementation report |
| [results.json](results.json) | Per-test outcomes and source/build metadata |
| [parity.json](parity.json) | CLI/Python comparisons and binary hashes |

Verify the files with `sha256sum -c SHA256SUMS` in this directory. To
reproduce, check out the tag and run from the repository root.

```sh
cargo build --locked -p shifty-cli
cd python
uv sync --dev --frozen --reinstall-package pyshifty
uv run python -m conformance --include-unlisted \
  --baseline ../testdata/w3c-shacl/baseline.json
uv run python -m conformance.parity --cli ../target/debug/shifty
```

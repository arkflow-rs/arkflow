# Does the first useful SQL filter agree in the browser and the CLI?

This optional black-box check sends only the bundled synthetic ten-line dataset to a fresh, unsigned-in Chromium session on the published ArkFlow Playground; the CLI trial is local. It does not run by default in CI and does not deploy anything. Both runtimes receive the same YAML (memory input with JSON codec, SQL, stdout) and byte-identical input. A passing test does not imply equal batch boundaries or full SQL/connector parity.

Use Python 3.11+, Playwright for Python with Chromium installed, and an ArkFlow binary whose help lists the **test** subcommand. If using a published container, record the immutable platform manifest and OCI revision: the version string alone can be identical in different builds. The report records the binary SHA-256 and Chromium version. Each browser case uses a fresh context and fingerprints the loaded JS and WASM asset URLs (SHA-256 from its own browser cache); a missing asset or mismatched case fingerprint fails the check. On a controlled network, the optional ARKFLOW_TEST_BROWSER_PROXY must be an authorized endpoint; configure a trusted CA in your test profile as needed. Keep TLS verification on.

    python ci/quickstart-parity/parity.py --binary /absolute/path/to/arkflow --browser --out ./fresh-evidence

Omit either runtime flag to check only the other runtime. To use an already-installed Chromium add --chromium /absolute/path/to/chromium. The output directory must not exist. The native text reporter is intentionally used; no JSON report mode is required. Parity checks remain active under Python optimization. Run the offline checks with `python -O -m unittest discover -s ci/quickstart-parity`.

| Input | Predicate | Expected result |
| --- | --- | --- |
| ten.jsonl | value >= 10 | Exactly E03=10, E04=21, E06=22, E08=10, E09=12 (no order promise) |
| ten.jsonl | value >= 100 | Normal completion, zero rows; no rejected input |
| Same ten physical lines; line 7 deliberately truncated | value >= 100 | Not a normal zero: browser explicitly rejects physical line 7; native exits nonzero and identifies line 7 |

The last check is deliberately **not** a partial-output equivalence test. A browser can prevalidate its override; the CLI may process preceding rows before failing. This fixture includes neither credentials nor real customer data. Do not use it to infer a Workbench/Copilot, deployment or novice-user result.

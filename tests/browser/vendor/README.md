# Vendored axe-core

The browser tier injects `axe.min.js` into each page it checks (`run_axe` in
`tests/browser/checks.py`).
It is a test-only file: nothing the control plane serves loads it.

| | |
|---|---|
| Package | axe-core 4.14.1 (npm), by Deque Systems |
| License | MPL-2.0 (`axe-core-LICENSE.txt`); the bundled third-party code's licenses are in `axe-core-LICENSE-3RD-PARTY.txt` |
| Source | <https://registry.npmjs.org/axe-core/-/axe-core-4.14.1.tgz>, `package/axe.min.js`, `package/LICENSE` and `package/LICENSE-3RD-PARTY.txt`, unchanged |
| Tarball integrity (npm `dist.integrity`) | `sha512-FHfa+lmNjQZfJz1q8wKqIDwC6DExcHt/pkjNQb09a3NPjCKg2rhu5qb2S4r76ASyFNNtuFooJpZe37OgudVGtQ==` |
| `axe.min.js` sha256 | `29348999450cdf2849a8e70b7912fc2da85a849da39c0d0d5394f51d4a9ed95c` |

`tests/browser/test_vendor.py` checks the sha256 and the version banner, so a file
changed by hand fails the tier.

## Refreshing it

```bash
V=4.14.1   # the new version
cd "$(mktemp -d)"
curl -fsSLO https://registry.npmjs.org/axe-core/-/axe-core-$V.tgz
# Compare with the registry's dist.integrity for the version:
curl -s https://registry.npmjs.org/axe-core/$V | python3 -c 'import json,sys; print(json.load(sys.stdin)["dist"]["integrity"])'
echo "sha512-$(openssl dgst -sha512 -binary axe-core-$V.tgz | base64)"
tar -xzf axe-core-$V.tgz
cp package/axe.min.js            <repo>/tests/browser/vendor/axe.min.js
cp package/LICENSE               <repo>/tests/browser/vendor/axe-core-LICENSE.txt
cp package/LICENSE-3RD-PARTY.txt <repo>/tests/browser/vendor/axe-core-LICENSE-3RD-PARTY.txt
shasum -a 256 <repo>/tests/browser/vendor/axe.min.js
```

Then update the version, integrity and sha256 in this file. `test_vendor.py` reads
the sha256 and the version from it and holds no values of its own.

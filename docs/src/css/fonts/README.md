# ArkFlow website fonts

These WOFF2 files are distributed under the SIL Open Font License 1.1.
See [OFL.txt](../../../static/fonts/OFL.txt) for the original copyright and license. The IBM Plex
project reserves the font name “Plex”. The modified files use the family
names **ArkFlow Sans** and **ArkFlow Sans SC**; the byte-for-byte upstream
IBM Plex Mono Latin1 file retains its original name.

| File | Upstream release | Local changes |
| --- | --- | --- |
| `arkflow-sans-roman.woff2`, `arkflow-sans-italic.woff2` | [IBM Plex Sans Variable 1.0.0](https://registry.npmjs.org/@ibm/plex-sans-variable/-/plex-sans-variable-1.0.0.tgz), IBM commit `2e90fe366fdc27c12682db13e5aa20ded3d90908` | Start with upstream Roman/Italic Latin1. Pin the unused width axis at 100%, retain the 100–700 weight axis, and rename the fonts. |
| `arkflow-sans-sc-regular.woff2`, `arkflow-sans-sc-semibold.woff2` | [IBM Plex Sans SC 1.1.0](https://registry.npmjs.org/@ibm/plex-sans-sc/-/plex-sans-sc-1.1.0.tgz), IBM commit `222657a016f31e6d913ede88520de7dec84dc81b` | Subset the 400 and 600 faces to frequent glyphs and common labels/headings in the Simplified Chinese site. Remove hinting and rename the fonts. |
| `ibm-plex-mono-latin.woff2` | [IBM Plex Mono 2.5.0](https://registry.npmjs.org/@ibm/plex-mono/-/plex-mono-2.5.0.tgz) | Unmodified `fonts/split/woff2/IBMPlexMono-Regular-Latin1.woff2`. |

The Chinese faces are only in the Simplified Chinese stack. Rare and newly
added glyphs fall back to PingFang SC, Microsoft YaHei, Noto Sans CJK SC, or
the platform fallback. Browsers load Roman, Italic, Mono, and the two
Chinese weights only when the page uses them. No CDN or IBM npm runtime
dependency is used; Docusaurus fingerprints and serves the WOFF2 assets
with the site.

## Regeneration

Download the three pinned tarballs above. Verify the SHA-256 sums below
and extract the `package/` contents as sibling folders named `latin`,
`zh`, and `mono`. Do not install the packages; only the font files are
needed. With Python, FontTools 4.57.0 and Brotli 1.1.0, run from `docs/`:

```sh
python scripts/subset-site-fonts.py /path/to/unpacked-archives
```

| Archive | SHA-256 |
| --- | --- |
| Plex Sans Variable | `915523d6911c30751457257d0b410e6352491c89518a9354f453c4d7b493529d` |
| Plex Sans SC | `4805ae31af4b1dc68d80fd619de202b69cf1f18548a0c3a3e97286148a349131` |
| Plex Mono | `55b5ffcfcd5e9db36ef2070b2b07a573434ca02c6f3be2b921c0b88fff29acad` |

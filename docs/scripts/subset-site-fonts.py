#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Regenerate the local web subset from pinned IBM Plex archives; see src/css/fonts/README.md.

Not part of the site build. Requires Python with fonttools[brotli] and unpacked
upstream archives (the 'latin', 'zh', and 'mono' siblings).
"""

from collections import Counter
from pathlib import Path
import json
import re
import shutil
import sys

from fontTools import subset
from fontTools.ttLib import TTFont
from fontTools.varLib.instancer import instantiateVariableFont

SITE = Path(__file__).resolve().parents[1]
OUT = SITE / "src/css/fonts"
ZH = SITE / "i18n/zh-Hans"
CJK = re.compile(r"[\u3000-\u303f\u3400-\u9fff\uff01-\uff60]")
HAN = "零一二三四五六七八九十百千万亿〇"
PUNCTUATION = "、。〈〉《》「」『』【】〔〕（）！，：；？～％＋－＝"
ARCHIVES = Path(sys.argv[1])


def common(counter, cap):
    # Stable tie-breaker so filesystem order doesn't affect the subset.
    return "".join(sorted(counter, key=lambda ch: (-counter[ch], ch))[:cap])


def rename(font, family, style):
    """The upstream OFL reserves 'Plex' for the unmodified fonts."""
    slug = family.replace(" ", "")
    ps_name = f"{slug}-{style}"
    names = font["name"]
    names.names = [
        entry
        for entry in names.names
        if entry.nameID not in {1, 2, 3, 4, 6, 16, 17, 18, 20, 21, 22, 25}
    ]
    for entry in names.names:
        if entry.nameID > 255 and re.search("ibm.?plex|plex", entry.toUnicode(), re.I):
            value = re.sub("ibm.?plex|plex", "ArkFlow", entry.toUnicode(), flags=re.I)
            entry.string = value.encode(entry.getEncoding(), errors="replace")
    for name_id, value in {
        1: family,
        2: style,
        3: f"ArkFlow: {ps_name}",
        4: f"{family} {style}",
        6: ps_name,
        16: family,
        17: style,
        25: slug,
    }.items():
        names.setName(value, name_id, 3, 1, 0x409)


def write(font, filename, family, style, chars=None):
    rename(font, family, style)
    opts = subset.Options()
    opts.hinting = False  # Platform rasterizers handle these inexpensive outlines.
    opts.recalc_timestamp = False
    opts.name_IDs += [7, 13, 14, 16, 17, 25]
    opts.name_languages = ["*"]
    opts.layout_features = ["*"]
    sub = subset.Subsetter(options=opts)
    cmap = font.getBestCmap()
    selected = set(ord(c) for c in chars) if chars is not None else set(cmap)
    sub.populate(unicodes=selected)
    sub.subset(font)
    font.flavor = "woff2"
    font.save(OUT / filename)
    return selected & set(cmap)


def subset_latin():
    lib = ARCHIVES / "latin/fonts/split/woff2"
    for style, suffix in [("Roman", "roman"), ("Italic", "italic")]:
        src = lib / f"IBM Plex Sans Var-{style}-Latin1.woff2"
        font = TTFont(src, recalcTimestamp=False)
        # The site uses the default width. Removing the unused width axis
        # keeps the 100–700 variable weight axis without shipping unused data.
        instantiateVariableFont(font, {"wdth": 100}, inplace=True)
        rename(font, "ArkFlow Sans", "Regular" if style == "Roman" else style)
        font.flavor = "woff2"
        font.save(OUT / f"arkflow-sans-{suffix}.woff2")


def subset_chinese():
    lib = ARCHIVES / "zh/fonts/complete/woff2/hinted"
    files = [
        p for p in ZH.rglob("*")
        if p.suffix in {".json", ".md", ".mdx"} and not any(part.startswith("version-") for part in p.parts)
    ]
    texts = {p: p.read_text(encoding="utf-8") for p in sorted(files)}
    count = Counter(CJK.findall("\n".join(texts.values())))
    important = HAN + PUNCTUATION
    labels = json.loads((ZH / "code.json").read_text(encoding="utf-8"))
    # Prioritize the surfaces with independently designed headers, their
    # navigation, and translated buttons. Older snapshots still have system coverage.
    for k, v in labels.items():
        if k.startswith(("home.", "af.blog.", "theme.TOC", "af.docs")):
            important += "".join(CJK.findall(v.get("message", "")))
    for p, s in texts.items():
        is_intro = (
            "current/get-started/2-quickstart" in p.as_posix()
            or p.name.startswith("0-intro")
            or "theme-classic" in p.as_posix()
        )
        if is_intro:
            important += "".join(CJK.findall(s))
    headings = Counter()
    for p, s in texts.items():
        for line in s.splitlines():
            if re.match(r"^(?:#{1,4}\s+|title:\s*)", line):
                headings.update(CJK.findall(line))
                if "docusaurus-plugin-content-blog" in p.as_posix():
                    important += "".join(CJK.findall(line))
    key = set(important)
    regular = key | set(common(count, 800))
    # Semibold is used both for display headings and selected UI controls.
    semibold = set(HAN + PUNCTUATION)
    for k, v in labels.items():
        if k.startswith(("home.", "af.blog.", "theme.TOC", "af.docs")) and not re.search(
            r"(\bsub\b|foundation|description|lead|action$|detail|tip\.)", k
        ):
            semibold.update(CJK.findall(v.get("message", "")))
    semibold.update(common(headings, 440))
    semibold.update(common(count, 440))
    for p, s in texts.items():
        if "docusaurus-plugin-content-blog" in p.as_posix():
            for line in s.splitlines():
                if re.match(r"^(?:#\s+|title:\s*)", line):
                    semibold.update(CJK.findall(line))
    for style, chars in [("Regular", regular), ("SemiBold", semibold)]:
        font = TTFont(lib / f"IBMPlexSansSC-{style}.woff2", recalcTimestamp=False)
        name = "arkflow-sans-sc-" + ("regular" if style == "Regular" else "semibold") + ".woff2"
        actual = write(font, name, "ArkFlow Sans SC", style, chars)
        matched = sum(n for char, n in count.items() if ord(char) in actual)
        print(f"{name}: {len(actual)} glyphs; {matched/sum(count.values()):.1%} occurrence coverage; {(OUT/name).stat().st_size:,} bytes")


if __name__ == "__main__":
    subset_latin()
    subset_chinese()
    # Keep this upstream subset byte-for-byte unchanged under its original name.
    shutil.copyfile(ARCHIVES / "mono/fonts/split/woff2/IBMPlexMono-Regular-Latin1.woff2", OUT / "ibm-plex-mono-latin.woff2")

/*
 * ArkFlow docs site — UI break sweep (P0 gate).
 * Read-only against the served production build; all artifacts land in the
 * sweep output dir. Re-run after fixes; exit code 1 = P0/P1 findings remain.
 *
 * Usage:
 *   node sweep.mjs [--base http://127.0.0.1:4173] [--only quickstart,api] \
 *                  [--matrix full|fast] [--serve]
 *   --matrix full  : every page × en/zh × light/dark × 1440/1024/390 (default)
 *   --matrix fast  : base scan at 1440 only, interactions unchanged
 */
import {chromium} from 'playwright-core';
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {spawn} from 'node:child_process';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const SHOTS = path.join(ROOT, 'shots');
fs.mkdirSync(SHOTS, {recursive: true});

// ---------------------------------------------------------------- CLI ----
const args = process.argv.slice(2);
const opt = (name, dflt) => {
  const i = args.indexOf(name);
  return i >= 0 && i + 1 < args.length ? args[i + 1] : dflt;
};
const has = (name) => args.includes(name);
const BASE = opt('--base', 'http://127.0.0.1:4173');
const MATRIX = opt('--matrix', 'full');
const ONLY = has('--only') ? opt('--only', '').split(',').map((s) => s.trim()) : null;
const START_SERVE = has('--serve');

// ------------------------------------------------------------- pages ----
const PAGES = [
  {name: 'site-home', path: '/'},
  {name: 'docs-home', path: '/docs/'},
  // scrollytelling ×4 (docusaurus strips numeric file prefixes in routes)
  {name: 'quickstart', path: '/docs/get-started/quickstart', kind: 'scrolly'},
  {name: 'durable-pipeline', path: '/docs/get-started/durable-pipeline', kind: 'scrolly'},
  {name: 'architecture', path: '/docs/build/architecture', kind: 'scrolly'},
  {name: 'rollout', path: '/docs/operate/rollout', kind: 'scrolly'},
  // ConceptScope ×4
  {name: 'concept-watermarks', path: '/docs/concepts/event-time-and-watermarks', kind: 'scope'},
  {name: 'concept-dlq', path: '/docs/build/dead-letter-queues', kind: 'scope'},
  {name: 'concept-exactly-once', path: '/docs/build/exactly-once', kind: 'scope'},
  {name: 'concept-backpressure', path: '/docs/build/backpressure', kind: 'scope'},
  // API workbench (Stripe-style)
  {name: 'api-workbench', path: '/docs/reference/api', kind: 'api'},
  // playground
  {name: 'playground', path: '/playground', kind: 'playground'},
  // component explorer (53 components)
  {name: 'components-explorer', path: '/docs/components', kind: 'explorer'},
  // comparison matrix + deployment tiers
  {name: 'comparison', path: '/docs/about/comparison', kind: 'comparison'},
  {name: 'product-overview', path: '/docs/about/product-overview', kind: 'tiers'},
  {name: 'production-readiness', path: '/docs/operate/production-readiness'},
  // solutions / benchmark / blog
  {name: 'industrial-iot', path: '/docs/solutions/industrial-iot'},
  {name: 'benchmark', path: '/docs/develop/benchmark'},
  {name: 'blog', path: '/blog'},
  // S3a Top-20 remainder
  {name: 'install', path: '/docs/get-started/install'},
  {name: 'jobs', path: '/docs/build/jobs'},
  {name: 'streams', path: '/docs/build/streams'},
  {name: 'wal', path: '/docs/build/wal'},
  {name: 'c-in-generate', path: '/docs/components/inputs/generate'},
  {name: 'c-in-http', path: '/docs/components/inputs/http'},
  {name: 'c-in-kafka', path: '/docs/components/inputs/kafka'},
  {name: 'c-in-mqtt', path: '/docs/components/inputs/mqtt'},
  {name: 'c-buf-window', path: '/docs/components/buffers/tumbling_window'},
  {name: 'c-pr-json', path: '/docs/components/processors/json'},
  {name: 'c-pr-sql', path: '/docs/components/processors/sql'},
  {name: 'c-pr-vrl', path: '/docs/components/processors/vrl'},
  {name: 'c-out-http', path: '/docs/components/outputs/http'},
  {name: 'c-out-kafka', path: '/docs/components/outputs/kafka'},
  {name: 'docker', path: '/docs/operate/docker'},
  {name: 'kubernetes', path: '/docs/operate/kubernetes'},
  {name: 'observability', path: '/docs/operate/observability'},
  {name: 'tls-matrix', path: '/docs/operate/tls-matrix'},
  {name: 'sql-space', path: '/docs/sql'},
];
// P0-seed route variants for the api workbench (docs/sql.md + kafka.md embed
// ParamField too — already covered above).

// Endpoint ids to click on the API workbench (param-complex ones + the seed).
const API_TARGETS = [
  'post-streams-id-stop',
  'post-streams-id-start',
  'post-streams-id-restart',
  'put-jobs-id-desired-state',
  'post-jobs-id-actions-action-',
  'get-components-kind-name-',
];
const VIEWPORTS = [
  {w: 1440, h: 900},
  {w: 1024, h: 768},
  {w: 390, h: 844},
];
const LOCALES = ['en', 'zh-Hans'];
const THEMES = ['light', 'dark'];

const FINDINGS = process.env.FINDINGS_FILE || path.join(ROOT, 'findings.jsonl');
const RUNS = process.env.RUNS_FILE || path.join(ROOT, 'runs.jsonl');
fs.writeFileSync(FINDINGS, '');
fs.writeFileSync(RUNS, '');
const append = (file, obj) => fs.appendFileSync(file, JSON.stringify(obj) + '\n');

// ------------------------------------------------- browser-side scanner ----
// One evaluate() that runs the 5 hard checks + targeted probes. Returns
// findings[]; screenshots are taken node-side from returned selectors.
const SCAN_FN = (labels) => {
  const out = [];
  const seen = new Set();
  const vw = window.innerWidth;

  const visible = (el) => {
    const cs = getComputedStyle(el);
    if (cs.display === 'none' || cs.visibility === 'hidden' || parseFloat(cs.opacity) === 0) return false;
    const r = el.getBoundingClientRect();
    return r.width > 0.5 && r.height > 0.5;
  };
  const cssPath = (el) => {
    const parts = [];
    let e = el, depth = 0;
    while (e && e !== document.body && depth < 6) {
      let s = e.tagName.toLowerCase();
      if (e.id) { parts.unshift(s + '#' + e.id); return parts.join(' > '); }
      if (typeof e.className === 'string' && e.className.trim())
        s += '.' + e.className.trim().split(/\s+/).slice(0, 2).join('.');
      const p = e.parentElement;
      if (p) {
        const sib = Array.from(p.children).filter((c) => c.tagName === e.tagName);
        if (sib.length > 1) s += ':nth-of-type(' + (sib.indexOf(e) + 1) + ')';
      }
      parts.unshift(s);
      e = p; depth++;
    }
    return parts.join(' > ') || el.tagName.toLowerCase();
  };
  const push = (check, el, detail, sev) => {
    if (!el) return;
    const key = check + '|' + (detail.path || '') + '|' + JSON.stringify(detail.d || detail);
    if (seen.has(key)) return;
    seen.add(key);
    out.push({
      check,
      severity: sev,
      selector: detail.path || cssPath(el),
      tag: el.tagName,
      cls: typeof el.className === 'string' ? el.className.slice(0, 140) : '',
      text: (el.textContent || '').trim().slice(0, 90),
      detail: detail.d || detail,
      clip: (() => {
        const r = el.getBoundingClientRect();
        return {
          x: Math.max(0, Math.floor(r.left - 12)),
          y: Math.max(0, Math.floor(r.top - 12)),
          width: Math.min(vw, Math.ceil(r.width + 24)),
          height: Math.ceil(Math.min(window.innerHeight, r.height + 24)),
        };
      })(),
    });
  };

  // ---------- check 2: narrow column vertical text ----------
  for (const el of document.querySelectorAll('body *')) {
    if (el.children.length > 0) continue;
    if (!visible(el)) continue;
    const cs = getComputedStyle(el);
    if ((cs.writingMode || '').startsWith('vertical')) continue;
    if (el.closest('pre, code, .cm-editor, [class*="mono"]')) continue;
    const text = (el.textContent || '').trim();
    if (!text) continue;
    const r = el.getBoundingClientRect();
    if (r.width >= 56) continue;
    const fs_ = parseFloat(cs.fontSize) || 14;
    const lh = parseFloat(cs.lineHeight) || fs_ * 1.4;
    const lines = Math.max(1, Math.round(r.height / lh));
    const cpl = Math.floor(r.width / Math.max(fs_, 6));
    if (lines > 3 && cpl <= 2 && text.length >= lines)
      push('narrow-column', el, {path: cssPath(el), d: {width: Math.round(r.width), lines, charsPerLine: cpl, text: text.slice(0, 24)}}, 'P0');
    else if (lines >= 3 && cpl <= 1)
      push('narrow-column', el, {path: cssPath(el), d: {width: Math.round(r.width), lines, charsPerLine: cpl, text: text.slice(0, 24)}}, 'P1');
  }

  // ---------- check 1: overlap among chrome elements ----------
  const cands = [];
  document.querySelectorAll('button, a, [role="button"], [role="tab"], [role="cell"], input, select').forEach((el) => {
    if (visible(el)) cands.push(el);
  });
  document
    .querySelectorAll(
      '[class*="badge"], [class*="chip"], [class*="pill"], [class*="tabs__item"], [class*="apibadge"], [class*="Title"], [class*="codehead"], .theme-code-block span, .theme-code-block div[class]',
    )
    .forEach((el) => {
      if (el.children.length <= 1 && visible(el)) cands.push(el);
    });
  const uniq = [...new Set(cands)].filter((el) => {
    const r = el.getBoundingClientRect();
    return r.width > 0 && r.width < 320 && r.height > 0 && r.height < 140;
  });
  const chains = new Map();
  const upchain = (el) => {
    if (!chains.has(el)) {
      const arr = [];
      let e = el;
      while (e && e !== document.documentElement) { arr.push(e); e = e.parentElement; }
      chains.set(el, arr);
    }
    return chains.get(el);
  };
  for (let i = 0; i < uniq.length; i++) {
    for (let j = i + 1; j < uniq.length; j++) {
      const a = uniq[i], b = uniq[j];
      if (a.contains(b) || b.contains(a)) continue;
      const ca = upchain(a), cb = upchain(b);
      const setA = new Set(ca);
      let depthB = -1;
      for (let k = 0; k < cb.length; k++) if (setA.has(cb[k])) { depthB = k; break; }
      if (depthB < 0 || depthB > 4) continue;
      const ra = a.getBoundingClientRect(), rb = b.getBoundingClientRect();
      const ox = Math.min(ra.right, rb.right) - Math.max(ra.left, rb.left);
      const oy = Math.min(ra.bottom, rb.bottom) - Math.max(ra.top, rb.top);
      if (ox <= 1 || oy <= 1) continue;
      const area = ox * oy;
      const minA = Math.min(ra.width * ra.height, rb.width * rb.height);
      // both are small chrome elements, near-siblings, and the overlap
      // covers most of the smaller one — real button-on-label collisions,
      // not container/child rect containment noise.
      if (area > 0.45 * minA && area > 24 && Math.max(ra.width, rb.width) < 260 && depthB <= 2) {
        // skip by-design containment: smaller element fully inside the
        // larger one AND no content of the larger sits under it (e.g.
        // sidebar-collapse button inside the roomy logo header box)
        const big = ra.width * ra.height >= rb.width * rb.height ? a : b;
        const smallRect = ra.width * ra.height <= rb.width * rb.height ? ra : rb;
        const fullyInside =
          smallRect.left >= (ra.width * ra.height >= rb.width * rb.height ? ra.left : rb.left) - 1 &&
          smallRect.right <= (ra.width * ra.height >= rb.width * rb.height ? ra.right : rb.right) + 1;
        let contentUnder = false;
        if (fullyInside) {
          for (const d of big.querySelectorAll('*')) {
            const rd = d.getBoundingClientRect();
            if (
              rd.width > 2 && rd.height > 2 &&
              rd.left < smallRect.right - 2 && rd.right > smallRect.left + 2 &&
              rd.top < smallRect.bottom - 2 && rd.bottom > smallRect.top + 2
            ) { contentUnder = true; break; }
          }
        }
        if (fullyInside && !contentUnder) continue;
        push('overlap', a, {
          path: cssPath(a),
          d: {
            with: cssPath(b),
            overlapPx2: Math.round(area),
            a: [ra.left | 0, ra.top | 0, ra.width | 0, ra.height | 0].join(','),
            b: [rb.left | 0, rb.top | 0, rb.width | 0, rb.height | 0].join(','),
          },
        }, 'P1');
      }
    }
  }

  // ---------- check 3: code blocks ----------
  const inScroller = (el, r) => {
    let e = el.parentElement, d = 0;
    while (e && d < 8) {
      const csx = getComputedStyle(e);
      if (/(auto|scroll)/.test(csx.overflowX)) {
        const re = e.getBoundingClientRect();
        if (re.right <= r.right + 1) return true;
      }
      e = e.parentElement; d++;
    }
    return false;
  };
  for (const pre of document.querySelectorAll('pre')) {
    if (!visible(pre)) continue;
    const cs = getComputedStyle(pre);
    const rPre = pre.getBoundingClientRect();
    const code = pre.querySelector('code');
    const wsCode = code ? getComputedStyle(code).whiteSpace : null;
    const padL = parseFloat(cs.paddingLeft) || 0;
    const padR = parseFloat(cs.paddingRight) || 0;
    const contentRight = rPre.right - padR;
    const scrollable = /(auto|scroll)/.test(cs.overflowX);
    const base = {path: cssPath(pre), d: {whiteSpace: cs.whiteSpace + '/' + wsCode, overflowX: cs.overflowX}};
    if (wsCode && wsCode !== 'pre' && !pre.closest('.cm-editor'))
      push('code-whitespace', pre, {path: base.path, d: {...base.d, note: 'code white-space collapses wrapping'}}, 'P1');
    const ls = [...pre.querySelectorAll('[class*="token-line"], span.af-line')];
    let clipped = 0, leftClip = false, stick = 0;
    let maxRight = 0, minLeft = Infinity;
    const heights = ls.map((l) => l.getBoundingClientRect().height).sort((x, y) => x - y);
    const med = heights.length ? heights[Math.floor(heights.length / 2)] : 0;
    for (let i = 0; i < ls.length; i++) {
      const rl = ls[i].getBoundingClientRect();
      maxRight = Math.max(maxRight, rl.right);
      minLeft = Math.min(minLeft, rl.left);
      if (rl.right > contentRight + 1.5) clipped++;
      if (rl.left < rPre.left + padL - 1.5) leftClip = true;
      if (i > 0) {
        const rp = ls[i - 1].getBoundingClientRect();
        if (rp.bottom - rl.top > 1.5) stick++;
      }
    }
    if (leftClip)
      push('code-clip-left', pre, {path: base.path, d: {...base.d, minLeft: Math.round(minLeft), preLeft: Math.round(rPre.left)}}, 'P0');
    if (clipped > 0 && !scrollable && !inScroller(pre, rPre))
      push('code-clip-right', pre, {path: base.path, d: {...base.d, clippedLines: clipped, preRight: Math.round(rPre.right), contentRight: Math.round(contentRight)}}, 'P1');
    if (stick > 0)
      push('code-line-stick', pre, {path: base.path, d: {...base.d, stickingPairs: stick, lineHeight: cs.lineHeight}}, 'P0');
    if (med > 0 && heights.some((h) => h > med * 1.9))
      push('code-line-merge', pre, {path: base.path, d: {...base.d, medianLineH: Math.round(med * 10) / 10, tallest: Math.round(Math.max(...heights) * 10) / 10}}, 'P1');
    if (pre.scrollWidth > pre.clientWidth + 2 && !scrollable && cs.overflowX === 'hidden')
      push('code-hidden-overflow', pre, {path: base.path, d: {...base.d, scrollW: pre.scrollWidth, clientW: pre.clientWidth}}, 'P1');
  }

  // ---------- check 3b: code footer overlay (swizzled af-code-foot) ----------
  document.querySelectorAll('.af-code-foot').forEach((foot) => {
    const block = foot.closest('.theme-code-block');
    const pre = block && block.querySelector('pre');
    if (!pre || !visible(foot) || !visible(pre)) return;
    const rf = foot.getBoundingClientRect(), rp = pre.getBoundingClientRect();
    const ox = Math.min(rf.right, rp.right) - Math.max(rf.left, rp.left);
    const oy = Math.min(rf.bottom, rp.bottom) - Math.max(rf.top, rp.top);
    if (ox > 1 && oy > 1)
      push('code-foot-overlays-pre', pre, {
        path: cssPath(pre),
        d: {overlapH: Math.round(oy), footH: Math.round(rf.height), preBottom: Math.round(rp.bottom), footTop: Math.round(rf.top), preScrollW: pre.scrollWidth, preClientW: pre.clientWidth},
      }, 'P1');
  });

  // ---------- check 4: horizontal overflow ----------
  const docEl = document.documentElement;
  if (docEl.scrollWidth > window.innerWidth + 1) {
    // attribute: top-5 right-most visible elements feeding the overflow
    const rightmost = [];
    for (const el of document.querySelectorAll('body *')) {
      if (!visible(el)) continue;
      const r = el.getBoundingClientRect();
      if (r.width < 8) continue;
      if (rightmost.length < 5) rightmost.push({el, r});
      else {
        let mi = 0;
        for (let i = 1; i < rightmost.length; i++) if (rightmost[i].r.right < rightmost[mi].r.right) mi = i;
        if (r.right > rightmost[mi].r.right) rightmost[mi] = {el, r};
      }
    }
    push('page-hoverflow', docEl, {
      path: 'html',
      d: {
        scrollWidth: docEl.scrollWidth,
        innerWidth: window.innerWidth,
        culprits: rightmost
          .filter((x) => x.r.right > window.innerWidth - 20)
          .map((x) => cssPath(x.el) + ' r=' + Math.round(x.r.right)),
      },
    }, 'P1');
  }
  const pushed = [];
  // Decorative art never reaches the user as broken content — exempt only
  // when the page has no horizontal scroll (everything past the viewport
  // edge is visually clipped) and either:
  //   - the element is an svg-internal drawing node (clipped by its svg
  //     viewport), or
  //   - the site marks the region data-af-decorative (intentional bleed,
  //     e.g. the homepage artwork; see tools/ui-sweep in the repo and the
  //     #1475 UI reverify report §5).
  // Bare media tags (img/svg/canvas…) and text-free containers are NOT
  // exempt: a partially visible straddling content image or mermaid svg
  // gates on its own element.
  const decorativePast = (el) => {
    if (document.documentElement.scrollWidth > window.innerWidth + 1) return false;
    if (el.ownerSVGElement) return true;
    return !!el.closest('[data-af-decorative]');
  };
  for (const el of document.querySelectorAll('body *')) {
    if (!visible(el)) continue;
    const r = el.getBoundingClientRect();
    if (r.width < 24 || r.height < 6) continue;
    const cs = getComputedStyle(el);
    if (cs.position === 'fixed' || cs.position === 'sticky') continue;
    if (r.right > window.innerWidth + 2 && !inScroller(el, r)) {
      if (pushed.some((p) => p.contains(el))) continue;
      if (decorativePast(el)) continue;
      push('elem-past-right', el, {path: cssPath(el), d: {right: Math.round(r.right), vw, overflowPx: Math.round(r.right - window.innerWidth), width: Math.round(r.width)}}, 'P1');
      pushed.push(el);
      if (pushed.length >= 10) break;
    }
  }

  // ---------- check 5: zh bare english + dark border vanish ----------
  if (labels.zh) {
    const ALLOW = /^(learn|components|sql|operate|api\s*&\s*cli|api|cli|arkflow|github|next|playground|home|blog|all|get|post|put|patch|delete|curl|python|yaml|json|http|s3|wasm|kafka|mqtt|http\b.*|vllm|openai|duckdb|redis|iqm|greptime|lldp|opcua|modbus|sql\b.*|faq|todo|tbd|drop|arrow|flight|sql|udf|pyarrow|datafusion|orc|avacp|avro|csv|parquet|jsonl|prometheus|jaeger|grafana|v0\.\d+|0\.\d+\.\d+|.*v\d+.*|\d+.*|oltp|olap|iot|sed|tcp|udp|grpc|tls|mtls|jwt|oidc|sso|helm|kubectl|docker|yaml|toml)$/;
    const UI = document.querySelectorAll(
      '.navbar button, .navbar a, .navbar span, footer a, footer button, .af-spacebar__tab, [class*="palette"] button, .pagination-nav__link, .dropdown__link',
    );
    for (const el of UI) {
      if (!visible(el)) continue;
      if (el.closest('pre, code, .cm-editor')) continue;
      const t = (el.textContent || '').trim();
      if (!t || t.length > 28) continue;
      if (!/^[A-Za-z][A-Za-z0-9 .:\/&'+#-]*$/.test(t)) continue;
      if (ALLOW.test(t)) continue;
      if (el.closest('[class*="mono"], .af-apibadge')) continue;
      push('zh-bare-english', el, {path: cssPath(el), d: {text: t}}, 'P2');
    }
  }
  if (labels.dark) {
    const eqRgb = (a, b) => {
      const m1 = (a || '').match(/\d+(\.\d+)?/g), m2 = (b || '').match(/\d+(\.\d+)?/g);
      if (!m1 || !m2 || m1.length < 3 || m2.length < 3) return false;
      const al1 = m1.length > 3 ? +m1[3] : 1, al2 = m2.length > 3 ? +m2[3] : 1;
      if (al1 <= 0.03 || al2 <= 0.03) return false;
      return [0, 1, 2].every((i) => Math.abs(+m1[i] - +m2[i]) <= 2);
    };
    document
      .querySelectorAll(
        '.af-param, .af-apiwb, .af-apiwb__chip, .af-apiwb__treeitem, .af-cmp__cell, .af-cmp__prod, .af-scope, .af-scope__btn, .af-tutorial__panelsticky, .af-tutorial__codehead, .af-tutorial__pre, .af-explorer__card, .af-topology-card, .af-codegroup, .af-spacebar__tab, .af-playground__ghostbtn, .af-apibadge, .af-param__badge--pill, .af-cmp__chip, .af-deploytiers__tier, [class*="card"], [class*="badge"]',
      )
      .forEach((el) => {
        if (!visible(el)) return;
        const cs = getComputedStyle(el);
        if (cs.borderTopStyle === 'none' || parseFloat(cs.borderTopWidth) === 0) return;
        const bc = cs.borderTopColor;
        const selfBg = cs.backgroundColor;
        const parentBg = el.parentElement ? getComputedStyle(el.parentElement).backgroundColor : '';
        if (eqRgb(bc, selfBg) || eqRgb(bc, parentBg))
          push('dark-border-vanish', el, {path: cssPath(el), d: {border: bc, selfBg, parentBg}}, 'P2');
      });
  }

  // ---------- targeted probes appended by kind ----------
  if (labels.probe) {
    for (const item of labels.probe) out.push({...item, selector: item.selector || ''});
  }
  return out;
};

// -------------------------------------------------- targeted probes ----
// node-side helpers producing probe entries in browser terms
const API_PROBE_FN = (idMap) => {
  const res = [];
  // (a) ParamField squeeze probe (P0 seed #1) — aggregate + 3 worst rows
  const rows = [];
  document.querySelectorAll('.af-apiwb .af-param__row').forEach((row) => {
    const detail = row.querySelector('.af-param__detail');
    const name = row.querySelector('.af-param__name');
    if (!detail) return;
    const rd = detail.getBoundingClientRect();
    const rn = name ? name.getBoundingClientRect() : null;
    const grid = getComputedStyle(row).gridTemplateColumns;
    const twoCol = grid.trim().split(/\s+/).length >= 2;
    rows.push({
      row,
      detailW: Math.round(rd.width),
      nameW: rn ? Math.round(rn.width) : null,
      grid,
      text: (detail.textContent || '').trim().slice(0, 40),
    });
  });
  if (rows.length) {
    const widths = rows.map((r) => r.detailW).sort((a, b) => a - b);
    const squeezed = rows.filter((r) => r.detailW < 96);
    const worst = squeezed.sort((a, b) => a.detailW - b.detailW).slice(0, 3);
    res.push({
      check: 'api-param-squeeze',
      severity: squeezed.length ? 'P0' : 'OK',
      selector: '.af-param__detail',
      text: '',
      detail: {
        vw: window.innerWidth,
        wbW: Math.round((document.querySelector('.af-apiwb') || document.body).getBoundingClientRect().width),
        railW: Math.round((document.querySelector('.af-apiwb__rail') || document.body).getBoundingClientRect().width),
        contentW: Math.round((document.querySelector('.af-apiwb__content') || document.body).getBoundingClientRect().width),
        paramRows: rows.length,
        squeezedRows: squeezed.length,
        detailWmin: widths[0],
        detailWmedian: widths[Math.floor(widths.length / 2)],
        grid: rows[0].grid,
        worst: worst.map((w) => ({detailW: w.detailW, nameW: w.nameW, text: w.text})),
        // scroll position of the workbench content pane, so the shot pairs
        // with the visible section
        contentScrollTop: Math.round((document.querySelector('.af-apiwb__content') || {scrollTop: 0}).scrollTop),
      },
    });
  }
  // (b) scrollspy sync probe (P0 seed #1b)
  const content = document.querySelector('.af-apiwb__content');
  const active = document.querySelector('.af-apiwb__treeitem--active');
  if (content && active) {
    const cTop = content.getBoundingClientRect().top;
    let best = null, bestTop = Infinity;
    content.querySelectorAll('section[id]').forEach((s) => {
      const t = s.getBoundingClientRect().top - cTop;
      if (t >= -30 && t < bestTop) { bestTop = t; best = s; }
    });
    const activePath = (active.querySelector('.af-apiwb__treepath') || {}).textContent || '';
    const activeMethod = (active.querySelector('.af-apibadge') || {}).textContent || '';
    const expected = best ? idMap[best.id] : null;
    const synced = expected ? expected.method + expected.path === activeMethod + activePath : true;
    res.push({
      check: 'api-scrollspy',
      severity: synced ? 'OK' : 'P1',
      selector: '.af-apiwb__treeitem--active',
      text: activeMethod + ' ' + activePath,
      detail: {
        expected: expected ? expected.method + ' ' + expected.path : null,
        expectedId: best ? best.id : null,
        synced,
      },
    });
  }
  return res;
};

const SCROLLY_PROBE_FN = () => {
  const res = [];
  const panel = document.querySelector('.af-tutorial__panelsticky');
  const panelBox = document.querySelector('.af-tutorial__panel');
  const steps = document.querySelectorAll('.af-tutorial__step');
  const activeIdx = [...document.querySelectorAll('.af-tutorial__step')].findIndex((s) =>
    s.className.includes('af-tutorial__step--active'),
  );
  const panelVisible = panelBox ? getComputedStyle(panelBox).display !== 'none' : false;
  res.push({
    check: 'scrolly-state',
    severity: 'OK',
    selector: '.af-tutorial__panelsticky',
    text: '',
    detail: {
      activeStep: activeIdx,
      steps: steps.length,
      panelVisible,
      panelW: panel ? Math.round(panel.getBoundingClientRect().width) : null,
      preW: (() => { const p = document.querySelector('.af-tutorial__pre'); return p ? Math.round(p.getBoundingClientRect().width) : null; })(),
      vw: window.innerWidth,
    },
  });
  return res;
};

// --------------------------------------------------------- helpers ----
const routeFor = (page, locale) => (locale === 'en' ? page.path : '/zh-Hans' + page.path);
const safe = (s) => s.replace(/[^a-z0-9-]+/gi, '_').replace(/^_+|_+$/g, '');

async function shoot(browserPage, name, clip, fullPage = false) {
  const file = path.join(SHOTS, name + '.png');
  try {
    await browserPage.screenshot({path: file, clip, fullPage});
    return file;
  } catch {
    try {
      await browserPage.screenshot({path: file});
      return file;
    } catch (e) {
      return null;
    }
  }
}

// -------------------------------------------------------- interactions ----
async function runScrolly(page, ctx, runId, report) {
  const steps = await page.locator('.af-tutorial__step').count();
  if (!steps) { report.push('no .af-tutorial__step found'); return; }
  const n = Math.min(steps, 6);
  for (let i = 0; i < n; i++) {
    const step = page.locator('.af-tutorial__step').nth(i);
    await step.scrollIntoViewIfNeeded();
    await page.locator('.af-tutorial__step').nth(i).evaluate((el) => {
      const r = el.getBoundingClientRect();
      window.scrollBy(0, r.top - window.innerHeight * 0.45);
    });
    await page.waitForTimeout(420);
    const st = await page.evaluate(SCROLLY_PROBE_FN);
    const active = st[0] ? st[0].detail.activeStep : -1;
    const vw = ctx.viewport.w;
    const expectPanel = vw >= 1200;
    const stVisible = await page.evaluate(() => {
      const b = document.querySelector('.af-tutorial__panel');
      return b ? getComputedStyle(b).display !== 'none' : false;
    });
    if (expectPanel !== stVisible)
      st.push({
        check: 'scrolly-panel-visibility', severity: 'P1', selector: '.af-tutorial__panel',
        text: '', detail: {expectPanel, stVisible, vw},
      });
    if (active !== i && i > 0)
      st.push({
        check: 'scrolly-linkage', severity: 'P1', selector: '.af-tutorial__step--active',
        text: '', detail: {expectedStep: i, activeStep: active},
      });
    for (const f of st) {
      if (f.severity === 'OK') continue;
      f.route = ctx.route; f.locale = ctx.locale; f.theme = ctx.theme; f.viewport = `${ctx.viewport.w}x${ctx.viewport.h}`;
      f.shot = await shoot(page, `${runId}--step${i}--${f.check}`, null);
      append(FINDINGS, f);
      report.push(`${f.check}: ${JSON.stringify(f.detail).slice(0, 160)} [${f.shot}]`);
    }
    // the sticky code panel gets the seed checks via the generic scan below
    if (i === Math.floor(n / 2) && expectPanel) {
      const panelEl = await page.$('.af-tutorial__panelsticky');
      if (panelEl) {
        await panelEl.screenshot({path: path.join(SHOTS, `${runId}--sticky-panel.png`)});
        report.push(`sticky panel shot: ${runId}--sticky-panel.png`);
      }
    }
  }
}

async function runScope(page, ctx, runId, report) {
  const scopes = await page.locator('.af-scope').count();
  if (!scopes) { report.push('no .af-scope found'); return; }
  const inject = page.locator('.af-scope__btn--inject').first();
  await inject.scrollIntoViewIfNeeded();
  for (let k = 0; k < 3; k++) {
    await inject.click();
    await page.waitForTimeout(320);
  }
  const counters = await page.locator('.af-scope__counter').count();
  if (!counters)
    report.push(`inject clicked ×3 but no .af-scope__counter rendered (scopes=${scopes})`);
  else
    report.push(`inject ok: ${counters} counters rendered after ×3 inject`);
  await shoot(page, `${runId}--scope-after-inject`, null);
}

async function runApi(page, ctx, runId, report, idMap) {
  for (const id of API_TARGETS) {
    const target = page.locator('.af-apiwb__treeitem', {hasText: (idMap[id] ? idMap[id].path : id)});
    const use = (await target.count()) ? target.first() : null;
    if (!use) { report.push(`endpoint ${id}: tree item not found`); continue; }
    try {
      await use.scrollIntoViewIfNeeded();
      await use.click({timeout: 8000});
    } catch (e) {
      report.push(`endpoint ${id}: click failed (${String(e).split('\n')[0].slice(0, 90)}) — skipped`);
      continue;
    }
    await page.waitForTimeout(750); // mid smooth-scroll
    const probes1 = await page.evaluate(API_PROBE_FN, idMap);
    await page.waitForTimeout(900); // settled
    const probes2 = await page.evaluate(API_PROBE_FN, idMap);
    const emit = (f, stage, withShot) => {
      if (!f || f.severity === 'OK') return;
      f.route = ctx.route; f.locale = ctx.locale; f.theme = ctx.theme;
      f.viewport = `${ctx.viewport.w}x${ctx.viewport.h}`;
      f.endpoint = id;
      f.stage = stage;
      append(FINDINGS, f);
      report.push(`${id}@${stage} → ${f.check}: ${JSON.stringify(f.detail).slice(0, 200)}`);
      if (withShot) f.shot = 'captured';
    };
    emit(probes1.find((f) => f.check === 'api-scrollspy'), 'settle750', false);
    const sp2 = probes2.find((f) => f.check === 'api-scrollspy');
    if (sp2 && sp2.severity !== 'OK') {
      sp2.route = ctx.route; sp2.locale = ctx.locale; sp2.theme = ctx.theme;
      sp2.viewport = `${ctx.viewport.w}x${ctx.viewport.h}`;
      sp2.endpoint = id; sp2.stage = 'settle1600';
      sp2.shot = await shoot(page, `${runId}--${id}--scrollspy`, null);
      append(FINDINGS, sp2);
      report.push(`${id}@settle1600 → ${sp2.check}: active=${sp2.text} expected=${sp2.detail.expected} [${sp2.shot}]`);
    }
    const sq = probes2.find((f) => f.check === 'api-param-squeeze');
    if (sq && sq.severity !== 'OK') {
      sq.route = ctx.route; sq.locale = ctx.locale; sq.theme = ctx.theme;
      sq.viewport = `${ctx.viewport.w}x${ctx.viewport.h}`;
      sq.endpoint = id; sq.stage = 'settle1600';
      sq.shot = await shoot(page, `${runId}--${id}--param-squeeze`, null);
      append(FINDINGS, sq);
      report.push(`${id} → param squeeze: ${sq.detail.squeezedRows}/${sq.detail.paramRows} rows, minW=${sq.detail.detailWmin} grid=${sq.detail.grid} [${sq.shot}]`);
    }
    // visual evidence shots for the seed endpoints
    if (id === 'post-streams-id-stop' || id === 'get-components-kind-name-') {
      const sec = await page.$(`section[id="${id}"]`);
      if (sec) {
        await sec.scrollIntoViewIfNeeded();
        await page.waitForTimeout(250);
        await sec.screenshot({path: path.join(SHOTS, `${runId}--${id}--section.png`)});
      }
      const wb = await page.$('.af-apiwb');
      if (wb) await wb.screenshot({path: path.join(SHOTS, `${runId}--${id}--workbench.png`)});
    }
  }
}

async function runPlayground(page, ctx, runId, report) {
  // embedded shells on doc pages render a click-to-load shell; the
  // fullscreen page mounts directly.
  const cm = page.locator('.cm-content').first();
  if (!(await cm.count())) { report.push('no CodeMirror .cm-content found'); return; }
  await cm.click();
  // 1) broken YAML → error path
  await page.keyboard.press(process.platform === 'darwin' ? 'Meta+a' : 'Control+a');
  await page.keyboard.type('streams: [:::broken');
  const runBtn = page
    .locator('button', {hasText: /run|运行/i})
    .last();
  if (await runBtn.count()) {
    await runBtn.click();
    await page.waitForTimeout(1500);
    await shoot(page, `${runId}--error-state`, null);
    const errVisible = await page.evaluate(() => {
      const t = document.body.innerText;
      return /error|错误|fail|invalid|failed/i.test(t.slice(t.search(/result|结果|output|输出/) >= 0 ? t.search(/result|结果|output|输出/) : 0));
    });
    if (!errVisible) report.push('broken YAML produced no visible error result');
  }
  // 2) reset + run valid preset → DAG topology
  const reset = page.locator('button', {hasText: /reset|重置/i}).last();
  if (await reset.count()) {
    await reset.click();
    await page.waitForTimeout(400);
  }
  if (await runBtn.count()) {
    await runBtn.click();
    await page.waitForTimeout(2500);
    const dagTab = page.locator('[role="tab"], .af-playground__rstabs button', {hasText: /dag|topology|拓扑|图/i}).first();
    if (await dagTab.count()) {
      await dagTab.click();
      await page.waitForTimeout(700);
      await shoot(page, `${runId}--dag`, null);
      report.push('DAG tab shot captured');
    }
    await shoot(page, `${runId}--after-run`, null);
  }
  // 3) fullscreen toggle on embedded instances
  const fsBtn = page
    .locator('button[aria-label*="fullscreen" i], button[title*="fullscreen" i], button[aria-label*="全屏"], button[title*="全屏"], .af-playground__expand, button:has-text("↗")')
    .first();
  if (await fsBtn.count()) {
    await fsBtn.click();
    await page.waitForTimeout(600);
    await shoot(page, `${runId}--fullscreen`, null);
    report.push('fullscreen toggled; shot captured');
  }
}

async function runExplorer(page, ctx, runId, report) {
  const cards = await page.locator('.af-explorer__card').count();
  if (cards !== 53) report.push(`explorer card count = ${cards}, expected 53`);
  const search = page.locator('.af-explorer__search');
  if (await search.count()) {
    await search.fill('kafka');
    await page.waitForTimeout(300);
    const shown = await page.locator('.af-explorer__card').count();
    if (!shown) report.push('explorer search "kafka" filtered everything out');
    // open first card
    const head = page.locator('.af-explorer__cardhead').first();
    if (await head.count()) {
      await head.click();
      await page.waitForTimeout(300);
      await shoot(page, `${runId}--card-open`, null);
    }
    await search.fill('');
    await page.waitForTimeout(200);
  }
}

async function runComparison(page, ctx, runId, report) {
  const cells = page.locator('.af-cmp__cell');
  const n = await cells.count();
  if (!n) { report.push('no .af-cmp__cell found'); return; }
  // click a competitor cell with a source + an unverified one
  const picks = [Math.floor(n * 0.3), Math.floor(n * 0.6), n - 1];
  for (const idx of [...new Set(picks)]) {
    const cell = cells.nth(idx);
    await cell.scrollIntoViewIfNeeded();
    await cell.click();
    await page.waitForTimeout(300);
    const panelText = await page.evaluate(() => {
      const p = document.querySelector('.af-cmp__panel');
      return p ? p.innerText.slice(0, 200) : null;
    });
    if (!panelText || panelText.trim().length < 10) report.push(`cell #${idx} click → empty .af-cmp__panel`);
  }
  await shoot(page, `${runId}--panel`, null);
  // hovercard overlays if present
  const hover = page.locator('.af-hovercard-trigger').first();
  if (await hover.count()) {
    await hover.hover();
    await page.waitForTimeout(350);
    const open = await page.locator('.af-hovercard__panel, .af-hovercard-pop').count();
    await shoot(page, `${runId}--hovercard`, null);
    if (!open) report.push('hovercard trigger did not open a panel');
  }
}

async function runTiers(page, ctx, runId, report) {
  const btns = page.locator('.af-deploytiers button, .af-tiers button, [class*="deploytier"] button');
  const n = await btns.count();
  for (let i = 0; i < Math.min(n, 4); i++) {
    await btns.nth(i).click();
    await page.waitForTimeout(350);
  }
  if (n) await shoot(page, `${runId}--tiers`, null);
  else report.push('no deploy-tier buttons found (component may be static)');
}

async function runSpacesAndPalette(page, ctx, runId, report) {
  // five-space top bar: click each tab, confirm navigation
  const tabs = page.locator('.af-spacebar__tab');
  const n = await tabs.count();
  if (n !== 5) report.push(`spacebar tab count = ${n}, expected 5`);
  const seenUrls = new Set();
  for (let i = 0; i < n; i++) {
    const tab = tabs.nth(i);
    const label = (await tab.textContent() || '').trim();
    await tab.click();
    await page.waitForTimeout(900);
    const url = page.url();
    seenUrls.add(url);
    const isActive = await tab.evaluate((el) => el.className.includes('--active'));
    if (!isActive) report.push(`space tab "${label}" not active after click (url=${url})`);
  }
  if (seenUrls.size < n) report.push(`space tabs navigated to only ${seenUrls.size}/${n} distinct URLs`);
  // ⌘K palette + zh alias search
  await page.keyboard.press(process.platform === 'darwin' ? 'Meta+k' : 'Control+k');
  await page.waitForTimeout(450);
  const palette = page.locator('.af-palette, [class*="af-palette"]');
  if (!(await palette.count())) {
    report.push('⌘K did not open the command palette');
    return;
  }
  await shoot(page, `${runId}--palette`, null);
  const input = palette.locator('input').first();
  if (await input.count()) {
    await input.fill('stream');
    await page.waitForTimeout(450);
    const items = await palette.locator('button, [role="option"], li').count();
    if (!items) report.push('palette search "stream" returned no items');
    const zhTerm = ctx.locale === 'zh-Hans' ? '停' : '停'; // zh alias must work from both locales per spec
    await input.fill(zhTerm);
    await page.waitForTimeout(450);
    const zhItems = await palette.locator('button, [role="option"], li').count();
    report.push(`palette: "stream"→${items} items, "停"→${zhItems} items`);
    await shoot(page, `${runId}--palette-zh-alias`, null);
  }
  await page.keyboard.press('Escape');
}

// ------------------------------------------------------------- main ----
async function ensureServer() {
  if (!START_SERVE) return null;
  // anhinga workspace was wiped (disk cleanup 2026-12); point SWEEP_DOCS_DIR
  // at the current workspace's docs dir when auto-serving.
  const docsDir = process.env.SWEEP_DOCS_DIR || '/Users/chenquan/orca/workspaces/arkflow/anhinga/docs';
  const child = spawn('pnpm', ['exec', 'docusaurus', 'serve', '--port', '4173', '--dir', 'build'], {
    cwd: docsDir,
    stdio: 'ignore',
    detached: true,
  });
  child.unref();
  for (let i = 0; i < 40; i++) {
    try {
      const res = await fetch(BASE + '/');
      if (res.ok) return child;
    } catch {}
    await new Promise((r) => setTimeout(r, 500));
  }
  throw new Error('server did not come up on ' + BASE);
}

const colorMode = (page, theme) =>
  page.evaluate((t) => {
    document.documentElement.setAttribute('data-theme', t);
    try { localStorage.setItem('theme', t); } catch {}
    try { localStorage.setItem('docusaurus.theme.' + 'AGREE-to-' + 'use-this', 'ignored'); } catch {}
  }, theme);

async function main() {
  const server = await ensureServer();
  const pages = ONLY ? PAGES.filter((p) => ONLY.includes(p.name) || p.kind && ONLY.includes(p.kind)) : PAGES;
  const combos = [];
  const vpFilter = (process.env.SWEEP_VPS || '').split(',').filter(Boolean).map(Number);
  for (const locale of LOCALES) {
    for (const theme of THEMES) {
      for (const vp of VIEWPORTS) {
        if (MATRIX === 'fast' && vp.w !== 1440) continue;
        if (vpFilter.length && !vpFilter.includes(vp.w)) continue;
        combos.push({locale, theme, vp});
      }
    }
  }

  // endpoint id → {method, path} map for scrollspy + click targeting
  const apiJson = JSON.parse(
    fs.readFileSync(`${process.env.SWEEP_DOCS_DIR || '/Users/chenquan/orca/workspaces/arkflow/anhinga/docs'}/src/data/api-workbench.generated.json`, 'utf8'),
  );
  const idMap = {};
  for (const g of apiJson.groups)
    for (const e of g.endpoints) idMap[e.id] = {method: e.method, path: e.path};

  const browser = await chromium.launch({channel: 'chrome', headless: true});
  const t0 = Date.now();
  let pageRuns = 0, findingCount = 0;
  const shotBudget = new Map(); // routeKey -> shots taken

  for (const combo of combos) {
    const ctx = await browser.newContext({
      viewport: {width: combo.vp.w, height: combo.vp.h},
      deviceScaleFactor: combo.vp.w === 390 ? 2 : 1,
      locale: combo.locale === 'zh-Hans' ? 'zh-CN' : 'en-US',
    });
    const page = await ctx.newPage();
    let lastConsoleError = null, lastPageError = null;
    page.on('console', (msg) => {
      if (msg.type() === 'error') lastConsoleError = msg.text().slice(0, 200);
    });
    page.on('pageerror', (err) => { lastPageError = String(err).slice(0, 200); });

    for (const pg of pages) {
      const route = routeFor(pg, combo.locale);
      const runId = `${safe(pg.name)}--${combo.locale}--${combo.theme}--${combo.vp.w}`;
      const runKey = `${runId}`;
      const report = [];
      const url = BASE + route;
      let status = 'ok';
      try {
        const resp = await page.goto(url, {waitUntil: 'load', timeout: 20000});
        if (resp && resp.status() >= 400) {
          append(FINDINGS, {check: 'http-status', severity: 'P0', route, locale: combo.locale, theme: combo.theme, viewport: combo.vp.w + 'x' + combo.vp.h, detail: {status: resp.status(), url}});
          status = 'http ' + resp.status();
          continue;
        }
      } catch (e) {
        append(FINDINGS, {check: 'nav-timeout', severity: 'P0', route, locale: combo.locale, theme: combo.theme, viewport: combo.vp.w + 'x' + combo.vp.h, detail: {error: String(e).slice(0, 160)}});
        status = 'nav-timeout';
        continue;
      }
      await colorMode(page, combo.theme);
      await page.waitForTimeout(combo.vp.w === 390 ? 700 : 500);

      // always-keep full shot at 1440 (visual reference for the report)
      let fullShot = null;
      if (combo.vp.w === 1440) {
        fullShot = await shoot(page, `${runId}--full`, null);
      }

      // generic 5-check scan
      const labels = {zh: combo.locale === 'zh-Hans', dark: combo.theme === 'dark'};
      let findings = [];
      try {
        findings = await page.evaluate(SCAN_FN, labels);
      } catch (e) {
        status = 'scan-error: ' + String(e).slice(0, 120);
      }
      let shotCount = (shotBudget.get(runKey) || 0);
      for (const f of findings) {
        f.route = route;
        f.locale = combo.locale;
        f.theme = combo.theme;
        f.viewport = combo.vp.w + 'x' + combo.vp.h;
        f.pageFullShot = fullShot;
        if (shotCount < 16 && f.severity !== 'P2') {
          // scroll the element into view so the clip shot lands inside the
          // viewport (clip coords are viewport-relative)
          try {
            const el = await page.$(f.selector);
            if (el) await el.scrollIntoViewIfNeeded();
          } catch {}
          f.shot = await shoot(page, `${runId}--${f.check}--${shotCount}`, f.clip);
          shotCount++;
        } else if (shotCount < 20 && f.severity === 'P2') {
          try {
            const el = await page.$(f.selector);
            if (el) await el.scrollIntoViewIfNeeded();
          } catch {}
          f.shot = await shoot(page, `${runId}--${f.check}--${shotCount}`, f.clip);
          shotCount++;
        }
        append(FINDINGS, f);
        findingCount++;
      }
      if (lastConsoleError) {
        append(FINDINGS, {check: 'console-error', severity: 'P2', route, locale: combo.locale, theme: combo.theme, viewport: combo.vp.w + 'x' + combo.vp.h, text: lastConsoleError, detail: {}});
      }
      if (lastPageError) {
        append(FINDINGS, {check: 'page-error', severity: 'P1', route, locale: combo.locale, theme: combo.theme, viewport: combo.vp.w + 'x' + combo.vp.h, text: lastPageError, detail: {}});
        lastPageError = null;
      }
      shotBudget.set(runKey, shotCount);

      // interactions (depth passes; viewport/theme-conditional)
      const interactive = ['scrolly', 'scope', 'api', 'playground', 'explorer', 'comparison', 'tiers'].includes(pg.kind);
      const doInteract = interactive && (MATRIX === 'fast' || combo.vp.w === 1440 || (pg.kind === 'api' && combo.vp.w === 1024));
      if (doInteract) {
        try {
          if (pg.kind === 'scrolly') await runScrolly(page, {viewport: combo.vp, route, locale: combo.locale, theme: combo.theme}, runId, report);
          if (pg.kind === 'scope') await runScope(page, {...combo, route}, runId, report);
          if (pg.kind === 'api') await runApi(page, {...combo, viewport: combo.vp, route, locale: combo.locale, theme: combo.theme}, runId, report, idMap);
          if (pg.kind === 'playground') await runPlayground(page, combo, runId, report);
          if (pg.kind === 'explorer') await runExplorer(page, combo, runId, report);
          if (pg.kind === 'comparison') await runComparison(page, combo, runId, report);
          if (pg.kind === 'tiers') await runTiers(page, combo, runId, report);
        } catch (e) {
          report.push('interaction error: ' + String(e).slice(0, 160));
        }
      }

      pageRuns++;
      append(RUNS, {runId, route, ...combo, vp: combo.vp.w, status, findings: findings.filter((f) => f.severity !== 'P2').length, p2: findings.filter((f) => f.severity === 'P2').length, notes: report.slice(0, 12)});
    }

    // spaces + palette once per locale×theme at 1440 from a docs page
    if (combo.vp.w === 1440) {
      const page2 = await ctx.newPage();
      const runId = `spaces--${combo.locale}--${combo.theme}--1440`;
      const report = [];
      try {
        await page2.goto(BASE + (combo.locale === 'en' ? '/docs/build/streams' : '/zh-Hans/docs/build/streams'), {waitUntil: 'load', timeout: 20000});
        await colorMode(page2, combo.theme);
        await page2.waitForTimeout(600);
        await runSpacesAndPalette(page2, combo, runId, report);
      } catch (e) {
        report.push('spaces error: ' + String(e).slice(0, 160));
      }
      append(RUNS, {runId, route: 'spaces+palette', notes: report});
      await page2.close();
    }
    await ctx.close();
    const elapsed = Math.round((Date.now() - t0) / 1000);
    console.error(`[sweep] combo ${combo.locale}/${combo.theme}/${combo.vp.w} done — ${pageRuns} page-runs, ${findingCount} findings, ${elapsed}s`);
  }

  await browser.close();
  if (server) try { process.kill(-server.pid); } catch {}
  const blocking = fs.readFileSync(FINDINGS, 'utf8').split('\n').filter(Boolean).map((l) => JSON.parse(l));
  const p0 = blocking.filter((f) => f.severity === 'P0').length;
  const p1 = blocking.filter((f) => f.severity === 'P1').length;
  const p2 = blocking.filter((f) => f.severity === 'P2').length;
  console.log(`\n[sweep] DONE: ${pageRuns} page-runs; findings P0=${p0} P1=${p1} P2=${p2}`);
  console.log(`[sweep] gate: ${p0 + p1 === 0 ? 'PASS (0 blocking findings)' : 'FAIL'}`);
  process.exit(p0 + p1 === 0 ? 0 : 1);
}

main().catch((e) => {
  console.error(e);
  process.exit(2);
});

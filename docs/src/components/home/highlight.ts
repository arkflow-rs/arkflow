/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

// Lightweight syntax highlighting for the homepage code tabs, ported from
// the design prototype. Produces spans with tok-* class names that the CSS
// module colors through the --afh-syn-* tokens. Only the exact snippets on
// this page flow through it (YAML / Python / shell) — the docs code blocks
// keep Prism.

function esc(s: string): string {
  return s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
}

function paint(value: string, re: RegExp, classes: string[]): string {
  let out = '';
  let last = 0;
  let m: RegExpExecArray | null;
  re.lastIndex = 0;
  while ((m = re.exec(value)) !== null) {
    if (m.index < last) continue;
    out += esc(value.slice(last, m.index));
    let cls = '';
    for (let i = 1; i < m.length; i++) {
      if (m[i] !== undefined) {
        cls = classes[i - 1];
        break;
      }
    }
    out += `<span class="${cls}">${esc(m[0])}</span>`;
    last = m.index + m[0].length;
    if (m[0].length === 0) re.lastIndex++;
  }
  out += esc(value.slice(last));
  return out;
}

const YAML_VALUE =
  /("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')|(\b\d+(?:\.\d+)?\b)|(\b(?:true|false|null)\b)|(\s#.*$)/g;
const YAML_VALUE_CLASSES = ['tok-s', 'tok-n', 'tok-n', 'tok-c'];

function highlightYaml(src: string): string {
  return src
    .split('\n')
    .map((line) => {
      if (/^\s*#/.test(line)) return `<span class="tok-c">${esc(line)}</span>`;
      const m = line.match(/^(\s*)(- )?([A-Za-z0-9_.-]+):(.*)$/);
      if (m) {
        const dash = m[2] ? `<span class="tok-p">${esc(m[2])}</span>` : '';
        return (
          esc(m[1]) +
          dash +
          `<span class="tok-k">${esc(m[3])}</span>:` +
          paint(m[4], YAML_VALUE, YAML_VALUE_CLASSES)
        );
      }
      return paint(line, YAML_VALUE, YAML_VALUE_CLASSES);
    })
    .join('\n');
}

const PY_RE =
  /(#[^\n]*)|("""[\s\S]*?"""|'''[\s\S]*?'''|"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')|\b(\d+(?:\.\d+)?)\b|\b(import|from|as|def|return|if|else|elif|for|in|while|with|try|except|finally|class|pass|True|False|None|await|async|lambda|not|and|or|is)\b|([A-Za-z_]\w*)(?=\s*\()/g;
const PY_CLASSES = ['tok-c', 'tok-s', 'tok-n', 'tok-k', 'tok-f'];

const SH_RE = /(#[^\n]*)|("(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')|\b(--?[A-Za-z][\w-]*)\b|^([A-Za-z][\w-]*)/gm;
const SH_CLASSES = ['tok-c', 'tok-s', 'tok-k', 'tok-f'];

export type CodeLanguage = 'yaml' | 'python' | 'shell';

export function highlight(src: string, lang: CodeLanguage): string {
  if (lang === 'yaml') return highlightYaml(src);
  if (lang === 'python') return paint(src, PY_RE, PY_CLASSES);
  if (lang === 'shell') return paint(src, SH_RE, SH_CLASSES);
  return esc(src);
}

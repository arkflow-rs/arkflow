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

import {useCallback, useEffect, useRef, useState} from 'react';
import type {ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {useDoc} from '@docusaurus/plugin-content-docs/client';
import {useLocation} from '@docusaurus/router';
import {Check, Copy, MessageSquareDot, Sparkles} from 'lucide-react';

// AI Action Bar (SPEC §2.6): three ghost icon buttons to the right of the
// page h1 — Copy Markdown (clean body markdown with nav/overlay DOM
// stripped), Open in Claude, Open in ChatGPT (prefilled ?q= with page
// title + URL). Absolute-positioned next to the title so the prose column
// keeps its measure; below 768px it docks to a row under the header.

const SUCCESS_MS = 2000;

// Minimal DOM → Markdown serializer for the article body. Deliberately
// small: headings, paragraphs, lists, code, links, emphasis, blockquotes,
// admonitions (as blockquote notes) and tables — the shapes the docs use.
function domToMarkdown(article: HTMLElement, baseUrl: string): string {
  const clone = article.cloneNode(true) as HTMLElement;
  clone
    .querySelectorAll(
      '.hash-link, .af-aibar, button, .theme-edit-this-page, .theme-last-updated, .af-pipeline',
    )
    .forEach((node) => node.remove());

  const escapeAngle = (text: string) =>
    text.replace(/</g, '\\<').replace(/>/g, '\\>');

  const inline = (node: Node): string => {
    if (node.nodeType === Node.TEXT_NODE) {
      return escapeAngle(node.textContent ?? '');
    }
    if (node.nodeType !== Node.ELEMENT_NODE) {
      return '';
    }
    const el = node as HTMLElement;
    const children = Array.from(el.childNodes).map(inline).join('');
    switch (el.tagName) {
      case 'CODE':
        return el.closest('pre') ? children : `\`${children}\``;
      case 'STRONG':
        return `**${children}**`;
      case 'EM':
        return `*${children}*`;
      case 'A': {
        const href = el.getAttribute('href') ?? '';
        const absolute = href.startsWith('http') ? href : `${baseUrl}${href}`;
        return `[${children}](${absolute})`;
      }
      case 'BR':
        return '\n';
      case 'IMG':
        return `![${el.getAttribute('alt') ?? ''}](${el.getAttribute('src') ?? ''})`;
      default:
        return children;
    }
  };

  const blocks: string[] = [];
  const walk = (el: Element, depth: number): void => {
    for (const child of Array.from(el.children)) {
      const tag = child.tagName;
      if (/^H[1-6]$/.test(tag)) {
        blocks.push(`${'#'.repeat(Number(tag[1]))} ${inline(child)}`);
      } else if (tag === 'P') {
        const text = inline(child).trim();
        if (text) {
          blocks.push(text);
        }
      } else if (tag === 'PRE') {
        const codeEl = child.querySelector('code');
        const langClass = codeEl?.className?.match(/language-([\w-]+)/)?.[1] ?? '';
        const code = (codeEl?.textContent ?? '').replace(/\n$/, '');
        blocks.push(`\`\`\`${langClass}\n${code}\n\`\`\``);
      } else if (tag === 'UL' || tag === 'OL') {
        Array.from(child.children).forEach((li, i) => {
          const marker = tag === 'OL' ? `${i + 1}.` : '-';
          // Nested lists live inside the li; serialize flat with indent.
          const nested: string[] = [];
          const liText = Array.from(li.childNodes)
            .map((node) => {
              if (node.nodeType === Node.ELEMENT_NODE) {
                const childEl = node as HTMLElement;
                if (childEl.tagName === 'UL' || childEl.tagName === 'OL') {
                  Array.from(childEl.children).forEach((inner, j) => {
                    nested.push(
                      `  ${tag === 'OL' ? `${j + 1}.` : '-'} ${inline(inner).trim()}`,
                    );
                  });
                  return '';
                }
              }
              return inline(node);
            })
            .join('')
            .trim();
          if (liText) {
            nested.unshift(`${marker} ${liText}`);
          }
          blocks.push(nested.join('\n'));
        });
      } else if (tag === 'BLOCKQUOTE') {
        const text = inline(child).trim();
        if (text) {
          blocks.push(
            text
              .split('\n')
              .map((line) => `> ${line}`)
              .join('\n'),
          );
        }
      } else if (child.classList.contains('admonition')) {
        const kind = /admonition-(\w+)/.exec(child.className)?.[1] ?? 'note';
        const title = child.querySelector('.admonition-title')?.textContent?.trim() ?? kind;
        const body = Array.from(child.querySelectorAll('.admonition-content > *'))
          .map((node) => inline(node as HTMLElement).trim())
          .filter(Boolean)
          .join('\n\n');
        blocks.push(`> **${title}** (${kind})\n>\n> ${body.replace(/\n/g, '\n> ')}`);
      } else if (tag === 'TABLE') {
        const rows = Array.from(child.querySelectorAll('tr'));
        if (rows.length > 0) {
          const cellsOf = (row: Element) =>
            Array.from(row.querySelectorAll('th,td')).map(
              (cell) => inline(cell).trim().replace(/\|/g, '\\|'),
            );
          const head = cellsOf(rows[0]);
          blocks.push(
            `| ${head.join(' | ')} |`,
            `| ${head.map(() => '---').join(' | ')} |`,
            ...rows.slice(1).map((row) => `| ${cellsOf(row).join(' | ')} |`),
          );
        }
      } else if (tag === 'DIV' || tag === 'SECTION' || tag === 'ARTICLE' || tag === 'FIGURE') {
        walk(child, depth + 1);
      }
    }
  };
  walk(clone, 0);
  return blocks.join('\n\n').replace(/\n{3,}/g, '\n\n');
}

async function writeClipboard(text: string): Promise<boolean> {
  if (typeof navigator !== 'undefined' && navigator.clipboard) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // Fall through to the legacy path.
    }
  }
  try {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.top = '-9999px';
    textarea.style.opacity = '0';
    document.body.appendChild(textarea);
    textarea.select();
    const ok = document.execCommand('copy');
    textarea.remove();
    return ok;
  } catch {
    return false;
  }
}

export default function AIActionBar(): ReactNode {
  const {metadata} = useDoc();
  const {siteConfig} = useDocusaurusContext();
  const {pathname} = useLocation();
  const [copied, setCopied] = useState(false);
  const timeout = useRef<ReturnType<typeof setTimeout>>(undefined);
  useEffect(() => () => clearTimeout(timeout.current), []);

  const copyMarkdown = useCallback(() => {
    const article = document.querySelector('.theme-doc-markdown') as HTMLElement | null;
    if (!article) {
      return;
    }
    const markdown = `# ${metadata.title}\n\n${domToMarkdown(article, window.location.origin)}`;
    writeClipboard(`${markdown}\n`).then((ok) => {
      if (!ok) {
        return;
      }
      setCopied(true);
      clearTimeout(timeout.current);
      timeout.current = setTimeout(() => setCopied(false), SUCCESS_MS);
    });
  }, [metadata.title]);

  const pageUrl = `${siteConfig.url}${pathname}`;
  const q = encodeURIComponent(`${metadata.title}\n${pageUrl}`);
  const claudeHref = `https://claude.ai/new?q=${q}`;
  const chatgptHref = `https://chatgpt.com/?q=${q}`;

  const labels = {
    copy: translate({
      id: 'af.aibar.copy',
      message: 'Copy page as Markdown',
      description: 'AI action bar: copy clean page markdown',
    }),
    copied: translate({
      id: 'af.aibar.copied',
      message: 'Copied ✓',
      description: 'AI action bar: markdown copied state',
    }),
    claude: translate({
      id: 'af.aibar.claude',
      message: 'Open this page in Claude',
      description: 'AI action bar: open in Claude',
    }),
    chatgpt: translate({
      id: 'af.aibar.chatgpt',
      message: 'Open this page in ChatGPT',
      description: 'AI action bar: open in ChatGPT',
    }),
  };

  return (
    <div className="af-aibar">
      <button
        type="button"
        className="af-aibar__btn"
        onClick={copyMarkdown}
        aria-label={copied ? labels.copied : labels.copy}
        title={copied ? labels.copied : labels.copy}>
        {copied ? <Check size={15} strokeWidth={1.8} /> : <Copy size={15} strokeWidth={1.8} />}
      </button>
      <a
        className="af-aibar__btn"
        href={claudeHref}
        target="_blank"
        rel="noopener"
        aria-label={labels.claude}
        title={labels.claude}>
        <Sparkles size={15} strokeWidth={1.8} />
      </a>
      <a
        className="af-aibar__btn"
        href={chatgptHref}
        target="_blank"
        rel="noopener"
        aria-label={labels.chatgpt}
        title={labels.chatgpt}>
        <MessageSquareDot size={15} strokeWidth={1.8} />
      </a>
    </div>
  );
}

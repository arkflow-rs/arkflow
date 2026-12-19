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

import {Children, isValidElement, useCallback, useEffect, useRef, useState} from 'react';
import type {ReactElement, ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {useColorMode} from '@docusaurus/theme-common';
import {Highlight, themes} from 'prism-react-renderer';
import {Braces, FileCode2, ScrollText} from 'lucide-react';
import clsx from 'clsx';
import {attachOverflowFade} from '@site/src/components/overflowFade';
import {playgroundUrl} from '../playground/configHash';

// <CodeGroup> multi-file code card (SPEC §2.3): file tabs over one card,
// with optional diff highlighting (lines prefixed "+ "/"- ") and focused
// line emphasis. Children are ordinary fenced code blocks; each fence's
// `title=` meta names its tab. The rendered panes use prism-react-renderer
// directly (no extra runtime dependency). The `Try in Playground` action
// intentionally does not render in S1 — it ships with the wasm Playground
// (SPEC §6 S2).

interface CodeFile {
  name: string;
  language: string;
  code: string;
}

// MDX hands fenced blocks to JSX children as <pre><code class="language-x">
// (the theme's Pre passthrough wraps the CodeBlock element); dig through
// the wrapper so both shapes resolve to the code element.
function resolveCodeElement(
  node: ReactNode,
): ReactElement<{className?: string; metastring?: string; children?: ReactNode}> | null {
  if (!isValidElement(node)) {
    return null;
  }
  const element = node as ReactElement<{
    className?: string;
    metastring?: string;
    children?: ReactNode;
  }>;
  const source = element.props?.children;
  if (typeof source === 'string') {
    return element;
  }
  if (isValidElement(source)) {
    return resolveCodeElement(source);
  }
  return null;
}

function extractFiles(children: ReactNode): CodeFile[] {
  const files: CodeFile[] = [];
  Children.forEach(children, (child, i) => {
    if (typeof child === 'string' && !child.trim()) {
      return;
    }
    const element = resolveCodeElement(child);
    if (!element) {
      throw new Error(
        `<CodeGroup> children must be fenced code blocks (got a non-code child at position ${i + 1})`,
      );
    }
    const className = element.props?.className ?? '';
    const language = /language-([\w-]+)/.exec(className)?.[1] ?? 'text';
    const source = element.props?.children;
    const title =
      /(?:^|\s)title=([\w.\-/]+)/.exec(element.props?.metastring ?? '')?.[1] ??
      `file-${i + 1}.${language}`;
    files.push({name: title, language, code: (source as string).replace(/\n$/, '')});
  });
  if (files.length === 0) {
    throw new Error('<CodeGroup> needs at least one fenced code block child');
  }
  return files;
}

function fileIcon(name: string): ReactNode {
  const props = {size: 12, strokeWidth: 1.8, 'aria-hidden': true} as const;
  if (/\.(json|jsonl)$/i.test(name)) {
    return <Braces {...props} />;
  }
  if (/\.(log|txt)$/i.test(name)) {
    return <ScrollText {...props} />;
  }
  return <FileCode2 {...props} />;
}

async function writeClipboard(text: string): Promise<boolean> {
  if (typeof navigator !== 'undefined' && navigator.clipboard) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // Fall through to the legacy path (e.g. permission denied).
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

const SUCCESS_MS = 2000;

export interface CodeGroupProps {
  children: ReactNode;
  /** 1-based line numbers emphasized with an accent wash. */
  focusLines?: number[];
  /** Treat "+ "/"- " prefixed lines as diff additions/removals. */
  diff?: boolean;
  /** Render the `Try in Playground` action (SPEC §2.3/§4.1): opens the
   * fullscreen Playground with the active tab's code preloaded via the
   * URL hash. Opt-in per group — only single-stream runnable configs. */
  tryInPlayground?: boolean;
}

export default function CodeGroup({
  children,
  focusLines,
  diff,
  tryInPlayground = false,
}: CodeGroupProps): ReactNode {
  const files = extractFiles(children);
  const [active, setActive] = useState(0);
  const {colorMode} = useColorMode();
  const {siteConfig} = useDocusaurusContext();
  const [copyState, setCopyState] = useState<'idle' | 'copied' | 'failed'>('idle');
  const timeout = useRef<ReturnType<typeof setTimeout>>(undefined);
  // D7: the rendered pane's card shows edge fades only while the code
  // actually overflows the visible box.
  const codePreRef = useRef<HTMLPreElement | null>(null);
  useEffect(() => {
    const el = codePreRef.current;
    if (!el) {
      return undefined;
    }
    return attachOverflowFade(el);
  }, [active, files]);
  useEffect(() => () => clearTimeout(timeout.current), []);

  const file = files[active];
  const focus = new Set(focusLines ?? []);

  const copy = useCallback(() => {
    writeClipboard(file.code).then((ok) => {
      setCopyState(ok ? 'copied' : 'failed');
      clearTimeout(timeout.current);
      if (ok) {
        timeout.current = setTimeout(() => setCopyState('idle'), SUCCESS_MS);
      }
    });
  }, [file.code]);

  const copyLabel =
    copyState === 'copied'
      ? translate({
          id: 'af.codegroup.copied',
          message: 'Copied ✓',
          description: 'Label after a successful copy in a code group',
        })
      : copyState === 'failed'
        ? translate({
            id: 'af.codegroup.copyFailed',
            message: 'Copy failed',
            description: 'Label after a failed copy in a code group',
          })
        : translate({
            id: 'af.codegroup.copy',
            message: 'Copy',
            description: 'Copy button label in a code group',
          });

  return (
    <div className="af-codegroup">
      <div className="af-codegroup__tabs" role="tablist" aria-label="Files">
        {files.map((entry, i) => (
          <button
            key={entry.name}
            type="button"
            role="tab"
            id={`af-codegroup-tab-${i}`}
            aria-selected={active === i}
            aria-controls="af-codegroup-panel"
            tabIndex={active === i ? 0 : -1}
            className={clsx(
              'af-codegroup__tab',
              active === i && 'af-codegroup__tab--active',
            )}
            onClick={() => setActive(i)}>
            {fileIcon(entry.name)}
            {entry.name}
          </button>
        ))}
        <span className="af-codegroup__actions">
          {tryInPlayground && (
            <a
              className="af-codegroup__try"
              href={playgroundUrl(siteConfig.baseUrl, file.code)}
              title={translate({
                id: 'af.codegroup.tryTitle',
                message: 'Open this config in the browser Playground',
                description: 'Tooltip for the Try in Playground action',
              })}>
              {translate({
                id: 'af.codegroup.try',
                message: 'Try in Playground ↗',
                description: 'Opens the active code in the fullscreen Playground',
              })}
            </a>
          )}
          <button
            type="button"
            className="af-codegroup__copy"
            data-state={copyState}
            onClick={copy}>
            {copyLabel}
          </button>
        </span>
      </div>
      <div
        className="af-codegroup__card"
        role="tabpanel"
        id="af-codegroup-panel"
        aria-labelledby={`af-codegroup-tab-${active}`}>
        <Highlight
          theme={colorMode === 'dark' ? themes.dracula : themes.github}
          code={file.code}
          language={file.language}>
          {({tokens, getLineProps, getTokenProps}) => (
            <pre className="af-codegroup__pre" ref={codePreRef}>
              <code>
                {tokens.map((line, i) => {
                  const lineNo = i + 1;
                  let mark: string | undefined;
                  if (diff) {
                    if (line.map((t) => t.content).join('').startsWith('+')) {
                      mark = 'af-line--add';
                    } else if (
                      line.map((t) => t.content).join('').startsWith('-')
                    ) {
                      mark = 'af-line--del';
                    }
                  }
                  if (focus.has(lineNo)) {
                    mark = 'af-line--focus';
                  }
                  return (
                    <span
                      key={i}
                      {...getLineProps({line})}
                      className={clsx(getLineProps({line}).className, mark)}>
                      {line.map((token, key) => (
                        <span key={key} {...getTokenProps({token})} />
                      ))}
                    </span>
                  );
                })}
              </code>
            </pre>
          )}
        </Highlight>
      </div>
    </div>
  );
}

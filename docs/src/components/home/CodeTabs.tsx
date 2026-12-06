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

import type {KeyboardEvent, ReactNode} from 'react';
import {useEffect, useRef, useState} from 'react';
import Translate, {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {CopyButton, ReceiptLine, useReceipt, COPY_FAILED} from './CopyButton';
import {highlight, type CodeLanguage} from './highlight';
import styles from './home.module.css';

export type CodeTab = {
  id: string;
  label: string;
  language: CodeLanguage;
  file: string;
  /** Payload copied verbatim to the clipboard. */
  code: string;
  /** e.g. "27 lines · YAML" (values interpolated per locale). */
  meta: ReactNode;
  /** Receipt text, e.g. "Copied: examples/…". */
  receiptText: string;
  copyAriaLabel: string;
};

export function linesMeta(count: number, language: string): ReactNode {
  return (
    <Translate
      id="home.code.meta.lines"
      values={{count: String(count), language}}
      description="Code tab footer: line count and language">
      {'{count} lines · {language}'}
    </Translate>
  );
}

export function commandsMeta(count: number): ReactNode {
  return (
    <Translate
      id="home.code.meta.commands"
      values={{count: String(count)}}
      description="Code tab footer: command count">
      {'{count} commands · Shell'}
    </Translate>
  );
}

/**
 * The three-tab code viewer: YAML / Python / CLI. Height animates between
 * panels (measured), tabs are WAI-ARIA tabs with roving tabindex and
 * arrow-key navigation, and the copy button copies the active snippet
 * verbatim with an exact receipt.
 */
export function CodeTabs({tabs}: {tabs: CodeTab[]}): ReactNode {
  const [active, setActive] = useState(0);
  const [armed, setArmed] = useState(false);
  const [height, setHeight] = useState<number>(0);
  const panelRefs = useRef<Array<HTMLDivElement | null>>([]);
  const {receipt, show} = useReceipt();

  const syncHeight = (index: number) => {
    // Measure the panel's <pre>, not the absolutely-positioned panel — its
    // box fills the animated container and would echo the old height.
    const pre = panelRefs.current[index]?.querySelector('pre');
    if (pre) setHeight(Math.ceil(pre.getBoundingClientRect().height));
  };

  useEffect(() => {
    setArmed(true);
    syncHeight(active);
    // Measure again after the armed layout and webfonts settle; the first
    // pass can run before the active panel has its final box.
    const frame = requestAnimationFrame(() => syncHeight(active));
    const onResize = () => syncHeight(active);
    window.addEventListener('resize', onResize);
    let cancelled = false;
    document.fonts?.ready.then(() => {
      if (!cancelled) syncHeight(active);
    });
    return () => {
      cancelled = true;
      cancelAnimationFrame(frame);
      window.removeEventListener('resize', onResize);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [active]);

  const activate = (index: number, focus = false) => {
    setActive(index);
    if (focus) {
      (document.getElementById(`home-code-tab-${tabs[index].id}`) as HTMLButtonElement | null)?.focus();
    }
  };

  const onTablistKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    const index = tabs.findIndex(
      (tab) => document.getElementById(`home-code-tab-${tab.id}`) === document.activeElement,
    );
    if (index < 0) return;
    let next = -1;
    if (e.key === 'ArrowRight') next = (index + 1) % tabs.length;
    else if (e.key === 'ArrowLeft') next = (index - 1 + tabs.length) % tabs.length;
    else if (e.key === 'Home') next = 0;
    else if (e.key === 'End') next = tabs.length - 1;
    if (next >= 0) {
      e.preventDefault();
      activate(next, true);
    }
  };

  const current = tabs[active];

  return (
    <div className={styles.codeCol}>
      <div
        className={styles.tabs}
        role="tablist"
        aria-label={translate({
          id: 'home.code.tabs.label',
          message: 'Code examples',
          description: 'Aria label of the code tabs row',
        })}
        onKeyDown={onTablistKeyDown}>
        {tabs.map((tab, index) => (
          <button
            key={tab.id}
            id={`home-code-tab-${tab.id}`}
            type="button"
            role="tab"
            className={styles.tab}
            aria-selected={index === active}
            aria-controls={`home-code-panel-${tab.id}`}
            tabIndex={index === active ? 0 : -1}
            onClick={() => activate(index)}>
            {tab.label}
          </button>
        ))}
      </div>
      <div className={styles.codeCard}>
        <div className={styles.codeHead}>
          <span className={styles.dots} aria-hidden="true">
            <i />
            <i />
            <i />
          </span>
          <span className={styles.codeFile}>{current.file}</span>
          <CopyButton
            className={styles.codeCopy}
            text={current.code}
            ariaLabel={current.copyAriaLabel}
            onCopied={() => show(current.receiptText)}
            onFailed={() => show(COPY_FAILED)}
          />
        </div>
        <div
          className={clsx(styles.codeBody, armed && styles.codeBodyArmed)}
          style={armed ? {height: `${height}px`} : undefined}>
          {tabs.map((tab, index) => (
            <div
              key={tab.id}
              ref={(node) => {
                panelRefs.current[index] = node;
              }}
              id={`home-code-panel-${tab.id}`}
              role="tabpanel"
              tabIndex={0}
              aria-labelledby={`home-code-tab-${tab.id}`}
              className={clsx(styles.codePanel, index === active && styles.codePanelActive)}
              /* The highlighted HTML is generated from repository files by
               * docs/scripts/generate-homepage-data.mjs; content is trusted
               * repo text and the highlighter escapes everything else. */
              dangerouslySetInnerHTML={{
                __html: `<pre><code>${highlight(tab.code, tab.language)}</code></pre>`,
              }}
            />
          ))}
        </div>
        <div className={styles.codeFoot}>
          <span className={styles.codeMeta}>{current.meta}</span>
          <ReceiptLine receipt={receipt} className={styles.codeReceipt} />
        </div>
      </div>
    </div>
  );
}

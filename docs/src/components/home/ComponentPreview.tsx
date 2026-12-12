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

import type {ReactNode} from 'react';
import {useEffect, useRef} from 'react';
import {createPortal} from 'react-dom';
import Link from '@docusaurus/Link';
import Translate, {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {CopyButton, ReceiptLine, useReceipt, COPY_FAILED} from './CopyButton';
import {highlight} from './highlight';
import {KIND_LABELS} from './content';
import type {HomeComponent} from './homeData.generated';
import styles from './home.module.css';

export function capabilityLabel(capability: string): ReactNode {
  switch (capability) {
    case 'stream_ok':
      return translate({
        id: 'home.capability.streamOk',
        message: 'Stream ✓',
        description: 'Capability badge: usable in Stream configs',
      });
    case 'job_ok':
      return translate({
        id: 'home.capability.jobOk',
        message: 'Job DAG ✓',
        description: 'Capability badge: usable in Job DAG configs',
      });
    default:
      // eos / wal / tls / mtls are protocol-level identifiers; keep them verbatim.
      return capability;
  }
}

const SCENARIO_LABELS: Record<string, ReactNode> = {
  stream: translate({
    id: 'home.scenario.stream',
    message: 'Streaming',
    description: 'Scenario tag: streaming',
  }),
  batch: translate({
    id: 'home.scenario.batch',
    message: 'Batch',
    description: 'Scenario tag: batch',
  }),
  ai: translate({
    id: 'home.scenario.ai',
    message: 'AI',
    description: 'Scenario tag: AI',
  }),
  cdc: translate({
    id: 'home.scenario.cdc',
    message: 'CDC',
    description: 'Scenario tag: change data capture',
  }),
  timeseries: translate({
    id: 'home.scenario.timeseries',
    message: 'Time series',
    description: 'Scenario tag: time series',
  }),
};

function scenarioLabel(scenario: string): ReactNode {
  return SCENARIO_LABELS[scenario] ?? scenario;
}

/**
 * Read-only config preview for one catalog component: a centered overlay on
 * desktop, a full-screen bottom drawer below the 820px breakpoint (same DOM,
 * CSS only). Closes via the ✕ button, a mask click, or Escape, and returns
 * focus to the trigger that opened it (focus is trapped inside while open).
 * The YAML shown is the inventory's minimal fragment, schema-validated by
 * `pnpm docs:check` and engine-validated by the Rust CI gate.
 */
export function ComponentPreview({
  component,
  kind,
  onClose,
}: {
  component: HomeComponent;
  kind: string;
  onClose: () => void;
}): ReactNode {
  const panelRef = useRef<HTMLDivElement>(null);
  const {receipt, show} = useReceipt();

  useEffect(() => {
    const trigger = document.activeElement as HTMLElement | null;
    panelRef.current?.querySelector<HTMLElement>('button, a')?.focus();
    return () => {
      trigger?.focus();
    };
  }, []);

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        event.stopPropagation();
        onClose();
        return;
      }
      if (event.key !== 'Tab') return;
      // Focus trap: cycle Tab within the panel.
      const focusable = panelRef.current?.querySelectorAll<HTMLElement>(
        'button, a[href], input, [tabindex]:not([tabindex="-1"])',
      );
      if (!focusable || focusable.length === 0) return;
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener('keydown', onKeyDown);
    return () => document.removeEventListener('keydown', onKeyDown);
  }, [onClose]);

  const copiedPrefix = translate({
    id: 'home.receipt.prefix',
    message: 'Copied:',
    description: 'Receipt prefix before the copied payload',
  });

  const panel = (
    <div className={styles.previewRoot}>
      <div
        className={styles.previewMask}
        aria-hidden="true"
        onClick={onClose}
      />
      <div
        ref={panelRef}
        role="dialog"
        aria-modal="true"
        aria-labelledby="home-preview-title"
        className={styles.previewPanel}>
        <div className={styles.previewHead}>
          <span className={styles.previewKind}>{KIND_LABELS[kind]}</span>
          <h3 id="home-preview-title" className={styles.previewName}>
            {component.name}
          </h3>
          {component.feature && (
            <span className={styles.previewFeature} title={component.feature}>
              {component.feature}
            </span>
          )}
          {component.streamRejected && (
            <span className={clsx(styles.previewBadge, styles.previewBadgeDep)}>
              <Translate
                id="home.preview.deprecated"
                description="Badge for components rejected in Stream configs">
                {'Legacy — Job DAG only'}
              </Translate>
            </span>
          )}
          <button
            type="button"
            className={styles.previewClose}
            aria-label={translate({
              id: 'home.preview.close',
              message: 'Close preview',
              description: 'Aria label of the preview close button',
            })}
            onClick={onClose}>
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth={1.7} strokeLinecap="round" aria-hidden="true">
              <path d="M6 6l12 12M18 6 6 18" />
            </svg>
          </button>
        </div>
        {component.streamRejected && (
          <p className={styles.previewNotice}>
            <Translate
              id="home.preview.migration"
              values={{
                jobs: (
                  <Link className={styles.inlineLink} to="/docs/build/jobs">
                    <Translate
                      id="home.preview.migrationJobs"
                      description="Link text: Job DAG window operator docs">
                      {'Job DAG window operator'}
                    </Translate>
                  </Link>
                ),
                streams: (
                  <Link className={styles.inlineLink} to="/docs/build/streams">
                    <Translate
                      id="home.preview.migrationStreams"
                      description="Link text: the streams page carrying the migration note">
                      {'migration note'}
                    </Translate>
                  </Link>
                ),
              }}
              description="Deprecation notice body for sliding_window">
              {
                'The stream compiler rejects this buffer in Stream configs. Sliding windows are available through the {jobs}; details in the {streams}.'
              }
            </Translate>
          </p>
        )}
        <p className={styles.previewDesc}>{component.description}</p>
        <div className={styles.previewBadges}>
          {component.capabilities.map((capability) => (
            <span
              key={capability}
              className={clsx(
                styles.previewBadge,
                (capability === 'stream_ok' || capability === 'job_ok') &&
                  styles.previewBadgeMuted,
              )}>
              {capabilityLabel(capability)}
            </span>
          ))}
          {component.scenarios.map((scenario) => (
            <span key={scenario} className={clsx(styles.previewBadge, styles.previewBadgeScenario)}>
              {scenarioLabel(scenario)}
            </span>
          ))}
        </div>
        <div className={styles.previewCode}>
          <div className={styles.previewCodeHead}>
            <span className={styles.previewCodeFile}>
              <Translate
                id="home.preview.codeLabel"
                description="Label above the minimal YAML fragment">
                {'Minimal YAML · stream entry'}
              </Translate>
            </span>
            <CopyButton
              className={styles.previewCopy}
              text={component.minimalYaml}
              ariaLabel={translate(
                {
                  id: 'home.preview.copyLabel',
                  message: 'Copy the minimal YAML for {name}',
                  description: 'Aria label of the preview copy button',
                },
                {name: component.name},
              )}
              onCopied={() =>
                show(`${copiedPrefix} ${component.name} · YAML`)
              }
              onFailed={() => show(COPY_FAILED)}
            />
          </div>
          {/* Inventory fragments are repo truth (schema-checked offline and
           * engine-checked in CI); the highlighter escapes everything else. */}
          <pre className={styles.previewPre}>
            <code
              dangerouslySetInnerHTML={{
                __html: highlight(component.minimalYaml, 'yaml'),
              }}
            />
          </pre>
          <ReceiptLine receipt={receipt} className={styles.previewReceipt} />
        </div>
        <div className={styles.previewFoot}>
          <span className={styles.previewHint}>
            <Translate
              id="home.preview.hint"
              description="Hint that the fragment is a read-only slice">
              {'Read-only snippet — paste under a stream in your config.'}
            </Translate>
          </span>
          <Link className={styles.previewLink} to={component.route} onClick={onClose}>
            <Translate
              id="home.preview.reference"
              description="Link to the component's full reference page">
              {'View full reference'}
            </Translate>
            <span aria-hidden="true">→</span>
          </Link>
        </div>
      </div>
    </div>
  );

  // Portal to <body>: the catalog sits inside scroll-reveal wrappers whose
  // transform would otherwise become the containing block for the fixed
  // overlay mid-animation (and its stacking context would fight the nav).
  if (typeof document === 'undefined') return panel;
  return createPortal(panel, document.body);
}

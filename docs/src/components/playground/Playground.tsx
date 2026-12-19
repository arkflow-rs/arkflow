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

import {Children, isValidElement, lazy, useEffect, useRef, useState} from 'react';
import type {ReactElement, ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import type {PlaygroundInnerProps} from './PlaygroundInner';

// <Playground> MDX tag (SPEC §4.1 embedded form): the workbench right-panel
// sandbox. This shell is deliberately tiny and stays in the shared docs
// chunk; the editor + engine client (PlaygroundInner -> CodeMirror 6 +
// wasm loader) is a lazy chunk fetched only when the shell becomes visible
// or the reader clicks Load — pure reading pages never download it. The
// wasm module itself is fetched even later, on the first Run click.

const PlaygroundInner = lazy(() => import('./PlaygroundInner'));

// Same fenced-block extraction rule as <CodeGroup>: the child code fence
// is the initial config.
function extractConfig(children: ReactNode): string | null {
  let code: string | null = null;
  Children.forEach(children, (child) => {
    if (!isValidElement(child)) {
      return;
    }
    const element = child as ReactElement<{children?: ReactNode}>;
    const source = element.props?.children;
    if (typeof source === 'string') {
      code = source;
      return;
    }
    if (isValidElement(source)) {
      const inner = (source as ReactElement<{children?: ReactNode}>).props?.children;
      if (typeof inner === 'string') {
        code = inner;
      }
    }
  });
  return code?.replace(/\n$/, '') ?? null;
}

export interface PlaygroundProps {
  children?: ReactNode;
  /** Fixed editor min-height in px (default 320). */
  height?: number;
  /** Accessible name for the editor region. */
  label?: string;
}

export default function Playground({
  children,
  height = 320,
  label,
}: PlaygroundProps): ReactNode {
  const {siteConfig} = useDocusaurusContext();
  const config = extractConfig(children);
  const [activated, setActivated] = useState(false);
  const shellRef = useRef<HTMLDivElement>(null);

  // Load the editor chunk when the shell is close to the viewport (or on
  // click — keyboard / SR users may never intersect). Reading pages that
  // do not embed a Playground never trigger this.
  useEffect(() => {
    if (activated || typeof IntersectionObserver === 'undefined') {
      return undefined;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          setActivated(true);
          observer.disconnect();
        }
      },
      {rootMargin: '240px'},
    );
    if (shellRef.current) {
      observer.observe(shellRef.current);
    }
    return () => observer.disconnect();
  }, [activated]);

  const props: PlaygroundInnerProps = {
    initialConfig: config ?? '',
    height,
    label:
      label ??
      translate({
        id: 'af.playground.editorLabel',
        message: 'Pipeline configuration editor',
        description: 'Accessible name for the Playground YAML editor',
      }),
  };

  return (
    <div className="af-playground" ref={shellRef} data-state={activated ? 'active' : 'idle'}>
      {activated ? (
        <PlaygroundInner {...props} />
      ) : (
        <div className="af-playground__placeholder" style={{minHeight: Math.min(height, 220)}}>
          <span className="af-playground__placeholder-chip">wasm · in-browser</span>
          <button
            type="button"
            className="af-playground__placeholder-btn"
            onClick={() => setActivated(true)}>
            {translate({
              id: 'af.playground.load',
              message: 'Load Playground',
              description: 'Button that lazily loads the Playground editor chunk',
            })}
          </button>
        </div>
      )}
    </div>
  );
}

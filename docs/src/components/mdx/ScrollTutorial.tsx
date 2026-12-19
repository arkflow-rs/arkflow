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

import {Children, isValidElement, useEffect, useMemo, useRef, useState} from 'react';
import type {ReactElement, ReactNode} from 'react';
import {useColorMode} from '@docusaurus/theme-common';
import {Highlight, themes} from 'prism-react-renderer';
import clsx from 'clsx';
import {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {attachOverflowFade} from '@site/src/components/overflowFade';
import {TopologyCard} from './Topology';
import type {TopologyNode} from './Topology';
import {playgroundUrl} from '../playground/configHash';

// Scrollytelling split-screen tutorial (SPEC §4.2): ≥1200px the narrative
// steps flow in the left column while a sticky right panel shows the ONE
// shared code card + topology; a viewport reading line (last step whose
// top crossed 45% of the viewport height) drives which lines wash and
// which topology nodes stay lit. Below 1200px the
// panel inlines as a mini card after each step. Motion is 150ms
// opacity/transform only; prefers-reduced-motion kills it via the global
// sitewide net and the linkage stays reader-driven (never auto-advances).

export interface TutorialStepProps {
  title: string;
  /** 1-based code lines washed while this step is active. */
  focusLines?: number[];
  /** Indices (into `nodes`) of the topology cards that stay lit. */
  litNodes?: number[];
  children?: ReactNode;
}

export function TutorialStep(_props: TutorialStepProps): ReactNode {
  // Never rendered directly — <ScrollTutorial> digests its children.
  return null;
}

interface StepData {
  element: ReactElement<{title: string; focusLines?: number[]; litNodes?: number[]}> & {
    props: TutorialStepProps;
  };
  narrative: ReactNode;
}

function resolveCodeElement(node: ReactNode): ReactElement<{className?: string; children?: ReactNode}> | null {
  if (!isValidElement(node)) {
    return null;
  }
  const element = node as ReactElement<{className?: string; children?: ReactNode}>;
  const source = element.props?.children;
  if (typeof source === 'string') {
    return element;
  }
  if (isValidElement(source)) {
    return resolveCodeElement(source);
  }
  return null;
}

function CodeCard({
  title,
  code,
  language,
  focusLines,
  compact,
  action,
}: {
  title: string;
  code: string;
  language: string;
  focusLines: Set<number>;
  compact?: boolean;
  action?: ReactNode;
}): ReactNode {
  const {colorMode} = useColorMode();
  // D7: long lines scroll instead of silently clipping; the card shows an
  // edge fade only while content actually overflows.
  const preRef = useRef<HTMLPreElement | null>(null);
  useEffect(() => {
    const el = preRef.current;
    if (!el) {
      return undefined;
    }
    return attachOverflowFade(el);
  }, [code]);
  return (
    <div className={clsx('af-tutorial__code', compact && 'af-tutorial__code--mini')}>
      <div className="af-tutorial__codehead">
        {title}
        {action && <span className="af-tutorial__codeaction">{action}</span>}
      </div>
      <Highlight theme={colorMode === 'dark' ? themes.dracula : themes.github} code={code} language={language}>
        {({tokens, getLineProps, getTokenProps}) => (
          <pre className="af-tutorial__pre" ref={preRef}>
            <code>
              {tokens.map((line, i) => {
                const lineNo = i + 1;
                const mark = focusLines.has(lineNo) ? 'af-line--focus' : undefined;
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
  );
}

function NodeColumn({nodes, lit}: {nodes: TopologyNode[]; lit: Set<number>}): ReactNode {
  return (
    <div className="af-tutorial__nodes">
      {nodes.map((node, i) => (
        <div key={`${node.name}-${i}`} className="af-tutorial__nodewrap">
          {i > 0 && (
            <div className="af-topology-edge" aria-hidden="true">
              <span className="af-topology-edge__line" />
            </div>
          )}
          <div className={clsx('af-tutorial__node', !lit.has(i) && 'af-tutorial__node--dim')}>
            <TopologyCard node={node} />
          </div>
        </div>
      ))}
    </div>
  );
}

export interface ScrollTutorialProps {
  children: ReactNode;
  /** Sticky panel code card title (from the shared fence's title= meta). */
  nodes?: TopologyNode[];
  /** Render the `Try in Playground` action on the panel code card. */
  tryInPlayground?: boolean;
}

export default function ScrollTutorial({
  children,
  nodes = [],
  tryInPlayground = false,
}: ScrollTutorialProps): ReactNode {
  const {siteConfig} = useDocusaurusContext();
  const [active, setActive] = useState(0);

  const {code, language, codeTitle, steps} = useMemo(() => {
    let codeText = '';
    let lang = 'yaml';
    let title = '';
    const collected: StepData[] = [];
    Children.forEach(children, (child) => {
      const codeElement = resolveCodeElement(child);
      if (codeElement && !collected.length) {
        const className = codeElement.props?.className ?? '';
        lang = /language-([\w-]+)/.exec(className)?.[1] ?? 'yaml';
        title =
          /(?:^|\s)title=([\w.\-/]+)/.exec(codeElement.props?.metastring ?? '')?.[1] ?? 'config.yaml';
        codeText = (codeElement.props?.children as string).replace(/\n$/, '');
        return;
      }
      if (isValidElement(child) && child.type === TutorialStep) {
        collected.push({
          element: child as StepData['element'],
          narrative: (child as ReactElement<{children?: ReactNode}>).props?.children ?? null,
        });
      }
    });
    return {code: codeText, language: lang, codeTitle: title, steps: collected};
  }, [children]);

  const stepRefs = useRef<(HTMLElement | null)[]>([]);

  // Reader-driven linkage: the reading line sits at 45% of the viewport
  // height and the last step whose top has crossed it is active. A fixed
  // line works for tall and short steps alike — an IntersectionObserver
  // ratio threshold (SPEC §4.2 ≥50% visible) never fired for steps shorter
  // than half the viewport. Never auto-advances.
  useEffect(() => {
    const compute = () => {
      // +2px tolerates scroll-position rounding so a step scrolled with
      // its top exactly on the line counts as crossed.
      const line = window.innerHeight * 0.45 + 2;
      let best = 0;
      for (const [i, element] of stepRefs.current.entries()) {
        if (element && element.getBoundingClientRect().top <= line) {
          best = i;
        }
      }
      setActive(best);
    };
    compute();
    window.addEventListener('scroll', compute, {passive: true});
    window.addEventListener('resize', compute, {passive: true});
    return () => {
      window.removeEventListener('scroll', compute);
      window.removeEventListener('resize', compute);
    };
  }, [steps.length]);

  const step = steps[active];
  const focusLines = useMemo(
    () => new Set<number>(step?.element.props.focusLines ?? []),
    [step],
  );
  const litNodes = useMemo(
    () => new Set<number>(step?.element.props.litNodes ?? []),
    [step],
  );

  return (
    <div className="af-tutorial">
      {/* desktop sticky panel */}
      <div className="af-tutorial__panel">
        <div className="af-tutorial__panelsticky">
          <CodeCard
            title={codeTitle}
            code={code}
            language={language}
            focusLines={focusLines}
            action={
              tryInPlayground && code ? (
                <a
                  className="af-codegroup__try"
                  href={playgroundUrl(siteConfig.baseUrl, code)}>
                  {translate({
                    id: 'af.codegroup.try',
                    message: 'Try in Playground ↗',
                    description: 'Opens the active code in the fullscreen Playground',
                  })}
                </a>
              ) : null
            }
          />
          {nodes.length > 0 && <NodeColumn nodes={nodes} lit={litNodes} />}
        </div>
      </div>
      {/* narrative column */}
      <div className="af-tutorial__steps">
        {steps.map((entry, i) => {
          const stepFocus = new Set<number>(entry.element.props.focusLines ?? []);
          const stepLit = new Set<number>(entry.element.props.litNodes ?? []);
          return (
            <section
              key={i}
              className={clsx('af-tutorial__step', active === i && 'af-tutorial__step--active')}
              ref={(el) => {
                stepRefs.current[i] = el;
              }}>
              <h3 className="af-tutorial__steptitle">
                <span className="af-tutorial__stepnum">{i + 1}</span>
                {entry.element.props.title}
              </h3>
              {entry.narrative}
              {/* below 1200px: inline mini panel after each step */}
              <div className="af-tutorial__mini">
                <CodeCard title={codeTitle} code={code} language={language} focusLines={stepFocus} compact />
                {nodes.length > 0 && <NodeColumn nodes={nodes} lit={stepLit} />}
              </div>
            </section>
          );
        })}
      </div>
    </div>
  );
}

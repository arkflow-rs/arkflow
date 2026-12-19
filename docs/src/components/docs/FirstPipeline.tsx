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

import {useState, type ReactNode} from 'react';
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import CodeBlock from '@theme/CodeBlock';
import {ArrowRight, CircleAlert, CircleCheck, Play} from 'lucide-react';
import presets from '@site/src/data/playground-presets.json';
import {playgroundUrl} from '../playground/configHash';
import styles from './FirstPipeline.module.css';

// Read the same validated preset as the runner. Never embed pasted input
// in a link: the URL carries only the public example configuration.
export function QuickstartSql(): ReactNode {
  const {i18n} = useDocusaurusContext();
  const base = useBaseUrl('/');
  const sample = presets.find((preset) => preset.id === 'sql-select');
  if (!sample) throw new Error('Quickstart requires the sql-select preset');
  return (
    <p className={styles.actions}>
      <a className={styles.open} href={playgroundUrl(base, sample.yaml)} data-testid="quickstart-sql-open">
        <Play size={15} fill="currentColor" aria-hidden="true" />
        {i18n.currentLocale === 'zh-Hans' ? '在 Playground 打开 SQL 示例' : 'Open SQL example in Playground'}
      </a>
    </p>
  );
}

// One fixture for the landing page, the guide, the copy button and the
// Playground URL. The preview describes an expectation, not a local run.
const example = `streams:
  - id: readings
    input:
      type: memory
      messages:
        - '{"sensor":"north","value":21.5}'
        - 'not-a-reading'
        - '{"sensor":"south","value":14.2}'
    pipeline:
      processors:
        - type: json_to_arrow
    output:
      type: stdout
      codec:
        type: json
      append_newline: true
    error_output:
      type: drop
`;
const repaired = example.replace('not-a-reading', '{"sensor":"west","value":9.8}');

export default function FirstPipeline({guide = false}: {guide?: boolean}): ReactNode {
  const {i18n} = useDocusaurusContext();
  const zh = i18n.currentLocale === 'zh-Hans';
  const base = useBaseUrl('/');
  const [fixed, setFixed] = useState(false);
  const config = fixed ? repaired : example;
  const title = zh ? '跑通第一条数据流' : 'Run your first pipeline';
  const rows = [
    ['north', '21.5'],
    fixed ? ['west', '9.8'] : ['not-a-reading', 'DLQ'],
    ['south', '14.2'],
  ];

  return (
    <section className={clsx(styles.lesson, !guide && styles.launch)} aria-label={title}>
      <div className={clsx(styles.layout, !guide && 'af-reading-sky')}>
        <div className={styles.intro}>
          {!guide && (
            <h2><span className="af-reading-mark" aria-hidden="true" />{title}</h2>
          )}
          <p>{fixed
            ? (zh
                ? '第 2 条已换成 west 的有效读数。打开示例并点击「运行」，核对三条输出。'
                : 'Row 2 now contains a valid reading from west. Open the example and press Run to verify all three rows.')
            : (zh
                ? '三条传感器读数里，有一条不是 JSON。打开示例，点击「运行」，看看哪两条能到达输出。'
                : 'One of three readings isn’t JSON. Open the example and press Run to see which two reach the output.')}</p>
          <div className={styles.actions}>
            <a className={styles.open} href={playgroundUrl(base, config)} data-testid="first-pipeline-open">
              <Play size={15} fill="currentColor" aria-hidden="true" />
              {zh ? '打开 Playground' : 'Open Playground'}
            </a>
            {!guide && (
              <Link className={styles.guide} to="/docs/get-started/quickstart#repair">
                {zh ? '分步指南' : 'Step-by-step guide'} <ArrowRight size={15} aria-hidden="true" />
              </Link>
            )}
          </div>
        </div>
        <div className={styles.sample}>
          <div className={styles.summary} aria-live="polite" aria-atomic="true">
            <span>{zh ? '预期结果' : 'Expected result'}</span>
            <span>{fixed ? 3 : 2} {zh ? '条输出' : 'out'} · {fixed ? 0 : 1} DLQ</span>
          </div>
          <ol className={styles.rows}>
            {rows.map(([sensor, value]) => {
              const error = value === 'DLQ';
              const Icon = error ? CircleAlert : CircleCheck;
              return (
                <li key={sensor} className={error ? styles.error : undefined}>
                  <Icon size={15} aria-hidden="true" />
                  <span>{sensor}</span><span>{value}</span>
                </li>
              );
            })}
          </ol>
          <button className={styles.adjust} type="button" onClick={() => setFixed(!fixed)}>
            {fixed
              ? (zh ? '恢复第 2 条的错误' : 'Restore the invalid reading')
              : (zh ? '用有效 JSON 替换第 2 条' : 'Replace row 2 with valid JSON')}
            <ArrowRight size={14} aria-hidden="true" />
          </button>
        </div>
      </div>
      {guide && (
        <details className={styles.source}>
          <summary>{zh ? '查看和复制当前示例 YAML' : 'View and copy the current YAML'}</summary>
          <CodeBlock language="yaml" title="readings.yaml">{config}</CodeBlock>
        </details>
      )}
    </section>
  );
}

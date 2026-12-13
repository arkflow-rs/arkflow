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
import {useState} from 'react';
import Link from '@docusaurus/Link';
import {translate} from '@docusaurus/Translate';
import {ArrowRight, Check, ChevronDown, CodeXml, FileText, Minus} from 'lucide-react';
import clsx from 'clsx';
import {CopyButton, COPY_FAILED} from './CopyButton';
import styles from './landing.module.css';

// Same four requests as docs/get-started/quickstart. This is a local
// illustration of the WHERE predicate, not a simulated engine session.
const readings = [
  {sensor: 'temp_1', value: 21.5},
  {sensor: 'temp_2', value: 23.1},
  {sensor: 'temp_1', value: 9.8},
  {sensor: 'temp_2', value: 24.6},
];

function configFor(threshold: number): string {
  return [
    'streams:',
    '  - input:',
    '      type: http',
    '      address: "127.0.0.1:8080"',
    '      path: /data',
    '    pipeline:',
    '      thread_num: 4',
    '      processors:',
    '        - type: json_to_arrow',
    '        - type: sql',
    '          query: >-',
    '            SELECT sensor, value',
    '            FROM flow',
    '            WHERE value >= ' + threshold,
    '    output:',
    '      type: stdout',
    '      codec:',
    '        type: json',
  ].join('\n');
}

// Highlight only this fixed YAML/SQL document. Text stays React-escaped
// and the clipboard always receives the source, not rendered line numbers.
function highlight(line: string): ReactNode {
  const key = line.match(/^(\s*(?:- )?)(\w+):(.*)$/);
  if (key)
    return (
      <>
        {key[1]}
        <b>{key[2]}</b>:<em>{key[3]}</em>
      </>
    );
  const sql = line.match(/^(\s*)(SELECT|FROM|WHERE)(.*?)(\d+)?$/);
  if (sql)
    return (
      <>
        {sql[1]}
        <strong>{sql[2]}</strong>
        {sql[3]}
        <span className={styles.threshold}>{sql[4]}</span>
      </>
    );
  return line;
}

export function PipelineExample(): ReactNode {
  const [threshold, setThreshold] = useState(10);
  const [failed, setFailed] = useState(false);
  const yaml = configFor(threshold);
  const count = readings.filter((row) => row.value >= threshold).length;
  return (
    <section className={styles.sample} id="example" aria-labelledby="home-example-title">
      <div className={clsx(styles.wrap, styles.demoLayout)} id="code">
        <div>
          <div className={styles.kicker}>
            <CodeXml aria-hidden="true" />
            {translate({id: 'home.sample.kicker', message: 'Pipeline example'})}
          </div>
          <h2 id="home-example-title">
            {translate({id: 'home.sample.title', message: 'Filter events with SQL'})}
          </h2>
          <p className={styles.desc}>
            {translate({
              id: 'home.sample.body',
              message:
                'This pipeline takes JSON over HTTP, converts it to Arrow columns and prints matching rows to the terminal. Change the threshold to see which readings pass.',
            })}
          </p>
          <div className={styles.dataPreview}>
            <div className={styles.condition}>
              <label className={styles.sqlSelect} htmlFor="home-threshold">
                <span>WHERE</span> value &gt;={' '}
                <span className={styles.picker}>
                  <select
                    id="home-threshold"
                    value={threshold}
                    aria-label={translate({
                      id: 'home.sample.threshold',
                      message: 'Filter threshold',
                    })}
                    onChange={(event) => {
                      setThreshold(Number(event.target.value));
                      setFailed(false);
                    }}
                  >
                    {[0, 10, 22, 25].map((value) => (
                      <option key={value} value={value}>
                        {value}
                      </option>
                    ))}
                  </select>
                  <span className={styles.pickerIcon}>
                    <ChevronDown aria-hidden="true" />
                  </span>
                </span>
              </label>
              <span role="status" className={styles.resultCount}>
                {translate(
                  {id: 'home.sample.count', message: '{count} of {total} pass'},
                  {count: String(count), total: String(readings.length)},
                )}
              </span>
            </div>
            <table>
              <thead>
                <tr>
                  <th scope="col">sensor</th>
                  <th scope="col">value</th>
                  <th scope="col">
                    {translate({id: 'home.sample.output', message: 'Sample output'})}
                  </th>
                </tr>
              </thead>
              <tbody>
                {readings.map(({sensor, value}) => {
                  const keep = value >= threshold;
                  const Icon = keep ? Check : Minus;
                  return (
                    <tr key={sensor + value} className={clsx(!keep && styles.muted)}>
                      <td>{sensor}</td>
                      <td>{value}</td>
                      <td>
                        <span>
                          <Icon aria-hidden="true" />
                          {keep
                            ? translate({id: 'home.sample.keep', message: 'Keep'})
                            : translate({id: 'home.sample.drop', message: 'Drop'})}
                        </span>
                      </td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
          <Link className={styles.textlink} to="/docs/get-started/quickstart">
            {translate({id: 'home.sample.tutorial', message: 'Read the tutorial'})}
            <ArrowRight aria-hidden="true" />
          </Link>
        </div>
        <div className={styles.editor}>
          <div className={styles.editorTop}>
            <span>
              <FileText aria-hidden="true" />
              config.yaml
            </span>
            <CopyButton
              key={threshold}
              text={yaml + '\n'}
              className={styles.copy}
              ariaLabel={translate({
                id: 'home.sample.copyConfig',
                message: 'Copy full configuration',
              })}
              label={translate({id: 'home.sample.copy', message: 'Copy'})}
              copiedLabel={translate({id: 'home.sample.copied', message: 'Copied'})}
              onCopied={() => setFailed(false)}
              onFailed={() => setFailed(true)}
            />
          </div>
          {failed && (
            <p role="alert" className={styles.failed}>
              {COPY_FAILED}
            </p>
          )}
          <pre
            tabIndex={0}
            aria-label={translate({id: 'home.sample.yaml', message: 'YAML configuration'})}
          >
            <code>
              {yaml.split('\n').map((line, index) => (
                <span
                  key={index}
                  className={clsx(styles.line, line.includes('WHERE') && styles.keyline)}
                >
                  {highlight(line)}
                </span>
              ))}
            </code>
          </pre>
        </div>
      </div>
    </section>
  );
}

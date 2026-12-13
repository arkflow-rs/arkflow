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

import {useEffect, useState} from 'react';
import type {ReactNode} from 'react';
import Layout from '@theme/Layout';
import {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import PlaygroundInner from '../../components/playground/PlaygroundInner';
import type {PresetEntry} from '../../components/playground/PlaygroundInner';
import presetsJson from '@site/src/data/playground-presets.json';
import {decodeConfigHash, encodeConfigHash} from '../../components/playground/configHash';

// Fullscreen Playground (SPEC §4.1): the same engine surface as the
// embedded form, extended to the viewport with URL-hash sharing — the
// serialized config lives in `#config=<base64url>`, so a URL is a
// shareable pipeline. Wasm still loads on the first Run click only.

const presets = presetsJson as PresetEntry[];

export default function PlaygroundPage(): ReactNode {
  const {siteConfig} = useDocusaurusContext();
  // null until the hash is resolved client-side: SSR/prerender must never
  // bake a hash-derived config into the HTML.
  const [config, setConfig] = useState<string | null>(null);
  const [epoch, setEpoch] = useState(0);

  useEffect(() => {
    const fromHash = decodeConfigHash(window.location.hash);
    if (fromHash !== null) {
      setConfig(fromHash);
    } else {
      setConfig(presets[0]?.yaml ?? '');
    }
    const onHashChange = () => {
      const fromHash = decodeConfigHash(window.location.hash);
      if (fromHash !== null) {
        // External navigation to a shared URL remounts the editor.
        setConfig(fromHash);
        setEpoch((e) => e + 1);
      }
    };
    window.addEventListener('hashchange', onHashChange);
    return () => window.removeEventListener('hashchange', onHashChange);
  }, []);

  const syncHash = (yaml: string) => {
    window.history.replaceState(
      null,
      '',
      `${siteConfig.baseUrl}playground#config=${encodeConfigHash(yaml)}`,
    );
  };

  return (
    <Layout
      title={translate({id: 'af.playground.pageTitle', message: 'Playground', description: 'Fullscreen Playground page title'})}
      description={translate({
        id: 'af.playground.pageDesc',
        message: 'Validate ArkFlow configs and inspect their compiled DAG topology — real engine, in your browser.',
        description: 'Fullscreen Playground page description',
      })}>
      <main className="af-pgpage">
        <header className="af-pgpage__head">
          <div className="af-pgpage__titlewrap">
            <h1 className="af-pgpage__title">
              {translate({id: 'af.playground.pageTitle', message: 'Playground', description: 'Fullscreen Playground page title'})}
            </h1>
            <p className="af-pgpage__lead">
              {translate({
                id: 'af.playground.pageLead',
                message: 'The real engine, in your browser: validate a config, inspect its compiled DAG, and run it on real rows — dirty rows dead-letter while clean ones keep flowing. Nothing is faked and nothing leaves this page.',
                description: 'Fullscreen Playground lead sentence',
              })}
            </p>
          </div>
          <span className="af-playground__wasmchip af-pgpage__chip">
            {translate({
              id: 'af.playground.pageChip',
              message: 'L2 · validate + DAG + execute',
              description: 'Fullscreen Playground capability chip',
            })}
          </span>
        </header>
        {config !== null && (
          <PlaygroundInner
            key={epoch}
            initialConfig={config}
            presets={presets}
            fullscreen
            height={420}
            onConfigChange={syncHash}
            label={translate({id: 'af.playground.editorLabel', message: 'Pipeline configuration editor', description: 'Accessible name for the Playground YAML editor'})}
          />
        )}
        <p className="af-pgpage__note">
          {translate({
            id: 'af.playground.pageNote',
            message: 'L2 sandbox: the whitelisted subset (generate/memory → json_to_arrow/arrow_to_json → stdout/drop, linear pipelines) runs for real; window buffers, vrl and network components stay out of phase 1 and are rejected with a structured reason.',
            description: 'Fullscreen Playground honest scope note',
          })}
        </p>
      </main>
    </Layout>
  );
}

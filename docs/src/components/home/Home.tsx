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
import {useEffect, useState} from 'react';
import Link from '@docusaurus/Link';
import Translate, {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {ArrowRight, ArrowUpRight, CodeXml, Pause, Play} from 'lucide-react';
import clsx from 'clsx';

import {ComponentCatalog, type CatalogFilter} from './ComponentCatalog';
import {FlowArtwork, FooterWave} from './FlowArtwork';
import {Brand, GITHUB_URL, HomeNav} from './HomeNav';
import {PipelineExample} from './PipelineExample';
import {HERO_CTA_PRIMARY} from './content';
import type {HomeComponentKind} from './homeData.generated';
import styles from './landing.module.css';

const STAGES = [
  {
    kind: 'input',
    title: translate({id: 'home.flow.ingest', message: 'Ingest'}),
    detail: translate({id: 'home.flow.sources', message: 'Files, queues & APIs'}),
  },
  {
    kind: 'processor',
    title: translate({id: 'home.flow.process', message: 'Process'}),
    detail: translate({id: 'home.flow.compute', message: 'Arrow & SQL'}),
  },
  {
    kind: 'output',
    title: translate({id: 'home.flow.deliver', message: 'Deliver'}),
    detail: translate({id: 'home.flow.targets', message: 'Databases & queues'}),
  },
] as const;

type StageProps = {selectKind: (kind: HomeComponentKind) => void};

function FlowDiagram({selectKind}: StageProps): ReactNode {
  // Server rendering is still. Respect the OS preference on hydrate and
  // when it changes, while allowing an explicit play/pause choice.
  const [running, setRunning] = useState(false);
  useEffect(() => {
    const preference = window.matchMedia('(prefers-reduced-motion: reduce)');
    const sync = () => setRunning(!preference.matches);
    sync();
    preference.addEventListener('change', sync);
    return () => preference.removeEventListener('change', sync);
  }, []);
  return (
    <div className={styles.landscape}>
      <div className={clsx(styles.art, running && styles.moving)}>
        <FlowArtwork />
      </div>
      <div className={clsx(styles.wrap, styles.spec)}>
        {STAGES.map(({kind, title, detail}, i) => (
          <a href="#components" key={kind} onClick={() => selectKind(kind)}>
            <i aria-hidden="true">0{i + 1}</i>
            <strong>{title}</strong>
            <span>{detail}</span>
          </a>
        ))}
        <button
          type="button"
          className={styles.pause}
          onClick={() => setRunning((value) => !value)}
          aria-label={
            running
              ? translate({id: 'home.flow.pause', message: 'Pause animation'})
              : translate({id: 'home.flow.play', message: 'Play animation'})
          }
        >
          {running ? (
            <Pause aria-hidden="true" fill="currentColor" />
          ) : (
            <Play aria-hidden="true" fill="currentColor" />
          )}
        </button>
      </div>
    </div>
  );
}

function GetStarted({className}: {className: string}): ReactNode {
  return (
    <Link className={clsx(styles.btn, className)} to="/docs/get-started/quickstart">
      {HERO_CTA_PRIMARY}
      <ArrowRight aria-hidden="true" />
    </Link>
  );
}

function Hero({selectKind}: StageProps): ReactNode {
  return (
    <section className={styles.hero} aria-labelledby="home-hero-title">
      <div className={styles.heroText}>
        <h1 id="home-hero-title">
          {translate({id: 'home.hero.title.1', message: 'Stream processing.'})}
          <br />
          <Translate
            id="home.hero.title.2"
            values={{
              config: (
                <span className={styles.ink}>
                  {translate({id: 'home.hero.config', message: 'One config'})}
                </span>
              ),
            }}
          >
            {'{config} to start.'}
          </Translate>
        </h1>
        <p className={styles.lead}>
          <span className={styles.desktopLead}>
            <Translate id="home.hero.sub" values={{lineBreak: <br />}}>
              {
                'ArkFlow is an open-source stream processing engine built on Rust and Apache Arrow. Connect sources with YAML and transform events with SQL. No cluster required.'
              }
            </Translate>
          </span>
          <span className={styles.mobileLead}>
            <Translate id="home.hero.mobile" values={{lineBreak: <br />}}>
              {
                'ArkFlow is an open-source stream processing engine built on Rust and Apache Arrow. Connect sources with YAML and transform events with SQL. No cluster required.'
              }
            </Translate>
          </span>
        </p>
        <div className={styles.actions}>
          <GetStarted className={styles.primary} />
          <a className={clsx(styles.btn, styles.secondary)} href="#example">
            <CodeXml aria-hidden="true" />
            {translate({id: 'home.hero.example', message: 'View example'})}
          </a>
        </div>
      </div>
      <FlowDiagram selectKind={selectKind} />
    </section>
  );
}

function Closing(): ReactNode {
  return (
    <>
      <section id="start" className={styles.closing} aria-labelledby="home-cta-title">
        <div className={styles.wrap}>
          <div className={styles.ctaCopy}>
            <h2 id="home-cta-title">
              {translate({id: 'home.cta.title', message: 'Run your first pipeline'})}
            </h2>
            <p>
              {translate({
                id: 'home.cta.sub',
                message: 'Try ArkFlow in your browser or start locally with the quickstart.',
              })}
            </p>
            <div className={styles.actions}>
              <Link className={clsx(styles.btn, styles.white)} to="/playground">
                <Play aria-hidden="true" fill="currentColor" />
                {translate({id: 'home.cta.playground', message: 'Open Playground'})}
              </Link>
              <GetStarted className={styles.dark} />
            </div>
          </div>
          <FooterWave />
        </div>
      </section>
      <footer className={styles.footer}>
        <div className={styles.wrap}>
          <Brand />
          <a className={styles.license} href={GITHUB_URL + '/blob/main/LICENSE'}>
            Apache-2.0
          </a>
          <nav aria-label={translate({id: 'home.links.label', message: 'Footer'})}>
            <Link to="/docs/">{translate({id: 'home.nav.docs', message: 'Docs'})}</Link>
            <Link to="/docs/operate/control-plane">
              {translate({id: 'home.links.control', message: 'Control plane'})}
            </Link>
            <a href={GITHUB_URL + '/releases'}>
              {translate({id: 'home.links.releases', message: 'Releases'})}
            </a>
            <a href={GITHUB_URL}>
              GitHub <ArrowUpRight aria-hidden="true" />
            </a>
          </nav>
        </div>
      </footer>
    </>
  );
}

export default function Home(): ReactNode {
  const {i18n} = useDocusaurusContext();
  const [filter, setFilter] = useState<CatalogFilter>({kind: 'input', query: ''});
  useEffect(() => {
    document.documentElement.dataset.afHome = 'true';
    return () => {
      delete document.documentElement.dataset.afHome;
    };
  }, []);
  return (
    <div className={clsx(styles.page, 'af-home-page')} lang={i18n.currentLocale} id="top">
      <HomeNav />
      <main>
        <Hero selectKind={(kind) => setFilter({kind, query: ''})} />
        <PipelineExample />
        <ComponentCatalog filter={filter} setFilter={setFilter} />
        <Closing />
      </main>
    </div>
  );
}

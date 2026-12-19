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
import {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {ArrowRight, ArrowUpRight, Play} from 'lucide-react';
import clsx from 'clsx';

import {ComponentCatalog, type CatalogFilter} from './ComponentCatalog';
import {AuroraHero} from './AuroraHero';
import {FooterWave} from './FlowArtwork';
import {Brand, GITHUB_URL, HomeNav} from './HomeNav';
import {PipelineExample} from './PipelineExample';
import {HERO_CTA_PRIMARY} from './content';
import styles from './landing.module.css';

function GetStarted({className}: {className: string}): ReactNode {
  return (
    <Link className={clsx(styles.btn, className)} to="/docs/get-started/quickstart">
      {HERO_CTA_PRIMARY}
      <ArrowRight aria-hidden="true" />
    </Link>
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
        <AuroraHero selectKind={(kind) => setFilter({kind, query: ''})} />
        <PipelineExample />
        <ComponentCatalog filter={filter} setFilter={setFilter} />
        <Closing />
      </main>
    </div>
  );
}

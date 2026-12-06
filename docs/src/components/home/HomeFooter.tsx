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
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import Translate, {translate} from '@docusaurus/Translate';

import {CopyButton, ReceiptLine, useReceipt, COPY_FAILED} from './CopyButton';
import {LogoMark} from './icons';
import {BENCHMARK_COMMAND} from './content';
import {ARKFLOW_VERSION} from './homeData.generated';
import styles from './home.module.css';

/**
 * Site footer, shared by the homepage and (via the Footer swizzle) docs and
 * blog pages. On the homepage the components column jumps to in-page
 * anchors; elsewhere it opens the component catalog. Link localizes routes
 * per locale. The zh-Hans locale adds the WeChat community QR.
 */
export function HomeFooter({context = 'home'}: {context?: 'home' | 'docs'} = {}): ReactNode {
  const {i18n} = useDocusaurusContext();
  const zhHans = i18n.currentLocale === 'zh-Hans';
  const {receipt, show} = useReceipt();

  const docsLinks = [
    {label: translate({id: 'home.footer.quickstart', message: 'Quickstart', description: 'Footer docs column'}), to: '/docs/get-started/quickstart'},
    {label: translate({id: 'home.footer.buildStreams', message: 'Build streams', description: 'Footer docs column'}), to: '/docs/build/streams'},
    {label: translate({id: 'home.footer.jobDags', message: 'Job DAGs', description: 'Footer docs column'}), to: '/docs/build/jobs'},
    {label: translate({id: 'home.footer.exactlyOnce', message: 'Exactly-once', description: 'Footer docs column'}), to: '/docs/build/exactly-once'},
    {label: translate({id: 'home.footer.cliReference', message: 'CLI reference', description: 'Footer docs column'}), to: '/docs/reference/cli'},
  ];

  const projectLinks = [
    {label: translate({id: 'home.footer.github', message: 'GitHub', description: 'Footer project column'}), href: 'https://github.com/arkflow-rs/arkflow'},
    {label: translate({id: 'home.footer.discord', message: 'Discord', description: 'Footer project column'}), href: 'https://discord.gg/CwKhzb8pux'},
    {label: translate({id: 'home.footer.cncf', message: 'CNCF Landscape', description: 'Footer project column'}), href: 'https://landscape.cncf.io/?item=app-definition-and-development--streaming-messaging--arkflow'},
    {label: translate({id: 'home.footer.productHunt', message: 'Product Hunt', description: 'Footer project column'}), href: 'https://www.producthunt.com/posts/arkflow'},
    {label: translate({id: 'home.footer.pluginExamples', message: 'Plugin examples', description: 'Footer project column'}), href: 'https://github.com/arkflow-rs/arkflow-plugin-examples'},
  ];

  return (
    <footer className={styles.footer}>
      <div className={styles.container}>
        <div className={styles.footerGrid}>
          <div className={styles.footerBrand}>
            <a className={styles.brand} href="#top" aria-label="ArkFlow — back to top">
              <LogoMark className={styles.brandLogo} />
              <span>ArkFlow</span>
            </a>
            <p>
              <Translate
                id="home.footer.brandLine"
                description="Footer brand one-liner">
                {
                  'Columnar stream processing in Rust, built on Apache Arrow and DataFusion.'
                }
              </Translate>
            </p>
            <span className={styles.version}>v{ARKFLOW_VERSION} · Apache-2.0</span>
            {zhHans && (
              <figure className={styles.wxGroup}>
                <img
                  src="/img/wx-group.png"
                  alt={translate({
                    id: 'home.footer.wxAlt',
                    message: 'ArkFlow WeChat community group QR code',
                    description: 'Alt text of the WeChat community QR code',
                  })}
                  width={96}
                  height={96}
                  loading="lazy"
                />
                <figcaption>
                  <Translate
                    id="home.footer.wx"
                    description="WeChat community label in the zh-Hans footer">
                    {'WeChat community'}
                  </Translate>
                </figcaption>
              </figure>
            )}
          </div>
          <div className={styles.footerCol}>
            <h3>
              <Translate id="home.footer.col.docs" description="Footer column title: docs">
                {'Docs'}
              </Translate>
            </h3>
            {docsLinks.map((link) => (
              <Link key={link.to} to={link.to}>
                {link.label}
              </Link>
            ))}
          </div>
          <div className={styles.footerCol}>
            <h3>
              <Translate id="home.footer.col.components" description="Footer column title: components">
                {'Components'}
              </Translate>
            </h3>
            {COMPONENT_FOOTER_LINKS.map((link) =>
              context === 'home' ? (
                <a key={link.key} href="#components">
                  {link.label}
                </a>
              ) : (
                <Link key={link.key} to="/docs/components">
                  {link.label}
                </Link>
              ),
            )}
          </div>
          <div className={styles.footerCol}>
            <h3>
              <Translate id="home.footer.col.project" description="Footer column title: project">
                {'Project'}
              </Translate>
            </h3>
            {projectLinks.map((link) => (
              <a key={link.href} href={link.href} target="_blank" rel="noopener">
                {link.label}
              </a>
            ))}
          </div>
          <div className={styles.footerCol}>
            <h3>
              <Translate id="home.footer.col.benchmark" description="Footer column title: benchmark">
                {'Benchmark'}
              </Translate>
            </h3>
            <div className={styles.bench}>
              <code>{BENCHMARK_COMMAND}</code>
              <CopyButton
                className={styles.benchCopy}
                text={BENCHMARK_COMMAND}
                ariaLabel={translate({
                  id: 'home.footer.benchCopy',
                  message: 'Copy the benchmark command',
                  description: 'Aria label of the benchmark copy button',
                })}
                onCopied={() =>
                  show(
                    translate({
                      id: 'home.receipt.benchmark',
                      message: 'Copied: cargo run -p arkflow --release --example benchmark',
                      description: 'Receipt after copying the benchmark command',
                    }),
                  )
                }
                onFailed={() => show(COPY_FAILED)}
              />
            </div>
            <p className={styles.benchNote}>
              <Translate
                id="home.footer.benchNote"
                description="Honest benchmark note: run it yourself, no QPS claims">
                {'Run it yourself. The repo publishes no QPS claims.'}
              </Translate>
            </p>
            <ReceiptLine receipt={receipt} className={styles.footerReceipt} />
          </div>
        </div>
        <div className={styles.footerBottom}>
          <span>© {new Date().getFullYear()} ArkFlow</span>
          <span className={styles.sep} aria-hidden="true">
            ·
          </span>
          <span>Apache-2.0</span>
          <span className={styles.sep} aria-hidden="true">
            ·
          </span>
          <span>
            <Translate
              id="home.footer.adopter"
              description="Footer bottom: the only publicly declared adopter">
              {'Publicly adopted by Conalog (South Korea)'}
            </Translate>
          </span>
          <span className={styles.sep} aria-hidden="true">
            ·
          </span>
          <a
            href="https://landscape.cncf.io/?item=app-definition-and-development--streaming-messaging--arkflow"
            target="_blank"
            rel="noopener">
            CNCF Landscape
          </a>
          <span className={styles.sep} aria-hidden="true">
            ·
          </span>
          <a href="https://discord.gg/CwKhzb8pux" target="_blank" rel="noopener">
            Discord
          </a>
          <span className={styles.spacer} aria-hidden="true" />
          {context === 'home' ? (
            <a href="#top">
              <Translate id="home.footer.backToTop" description="Footer: back to top link">
                {'Back to top ↑'}
              </Translate>
            </a>
          ) : (
            <a
              href="#"
              onClick={(event) => {
                event.preventDefault();
                window.scrollTo({top: 0, behavior: 'smooth'});
              }}>
              <Translate id="home.footer.backToTop" description="Footer: back to top link">
                {'Back to top ↑'}
              </Translate>
            </a>
          )}
        </div>
      </div>
    </footer>
  );
}

const COMPONENT_FOOTER_LINKS = [
  {key: 'catalog', label: translate({id: 'home.footer.comp.catalog', message: 'Catalog', description: 'Footer components column'})},
  {key: 'inputs', label: translate({id: 'home.footer.comp.inputs', message: 'Inputs', description: 'Footer components column'})},
  {key: 'processors', label: translate({id: 'home.footer.comp.processors', message: 'Processors', description: 'Footer components column'})},
  {key: 'outputs', label: translate({id: 'home.footer.comp.outputs', message: 'Outputs', description: 'Footer components column'})},
  {key: 'codecs', label: translate({id: 'home.footer.comp.codecs', message: 'Codecs', description: 'Footer components column'})},
];

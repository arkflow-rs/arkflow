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
import Translate, {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {CopyButton, ReceiptLine, useReceipt, COPY_FAILED} from './CopyButton';
import {highlight} from './highlight';
import {ARKFLOW_VERSION} from './homeData.generated';
import styles from './home.module.css';

type InstallMethod = {
  id: string;
  label: string;
  commands: string[];
  hint: ReactNode;
};

/**
 * The hero install tabs: Docker / Binary / Cargo / Python. Every command is
 * runnable against published artifacts (the GHCR image built by
 * .github/workflows/docker.yml with the workspace version, the crates.io
 * crate, and the PyPI wheel). The Binary tab's pipeline downloads a real
 * repository example (generate → stdout, exits on its own after 10 rows),
 * so "get a running pipeline" is honest without a config detour.
 */
export function InstallTabs(): ReactNode {
  const [active, setActive] = useState(0);
  const {receipt, show} = useReceipt();

  const copiedPrefix = translate({
    id: 'home.receipt.prefix',
    message: 'Copied:',
    description: 'Receipt prefix before the copied payload',
  });

  const dockerCommand = `docker run -d --name arkflow -p 8080:8080 -v "$PWD/config.yaml:/app/etc/config.yaml:ro" ghcr.io/arkflow-rs/arkflow:${ARKFLOW_VERSION}`;
  const binaryOneLiner =
    'curl -sL https://raw.githubusercontent.com/arkflow-rs/arkflow/main/examples/generate_example.yaml | arkflow -c -';

  const tabs: InstallMethod[] = [
    {
      id: 'docker',
      label: 'Docker',
      commands: [dockerCommand],
      hint: (
        <Translate
          id="home.install.dockerHint"
          values={{
            guide: (
              <Link className={styles.inlineLink} to="/docs/operate/docker">
                <Translate
                  id="home.hero.dockerGuide"
                  description="Link text to the Docker operations guide">
                  {'Docker guide'}
                </Translate>
              </Link>
            ),
          }}
          description="Install tab hint: Docker (the image expects a mounted config)">
          {'The image reads /app/etc/config.yaml — the mount provides it. Steps in the {guide}.'}
        </Translate>
      ),
    },
    {
      id: 'binary',
      label: translate({
        id: 'home.install.binaryLabel',
        message: 'Binary',
        description: 'Install tab label: prebuilt binary',
      }),
      commands: [
        `# Releases: https://github.com/arkflow-rs/arkflow/releases`,
        binaryOneLiner,
      ],
      hint: (
        <Translate
          id="home.install.binaryHint"
          description="Install tab hint: binary one-liner (what the example does)">
          {
            'generate_example.yaml prints 10 sample rows and exits — no services, no config file.'
          }
        </Translate>
      ),
    },
    {
      id: 'cargo',
      label: 'Cargo',
      commands: ['cargo install arkflow', 'arkflow --version'],
      hint: (
        <Translate
          id="home.install.cargoHint"
          description="Install tab hint: cargo install (toolchain requirement)">
          {'Builds from the published crate — Rust 1.97+ toolchain.'}
        </Translate>
      ),
    },
    {
      id: 'python',
      label: 'Python',
      commands: ['pip install arkflow'],
      hint: (
        <Translate
          id="home.install.pythonHint"
          values={{
            sdk: (
              <Link className={styles.inlineLink} to="/docs/sdk/python/overview">
                <Translate
                  id="home.install.sdkLink"
                  description="Link text to the Python SDK docs">
                  {'SDK docs'}
                </Translate>
              </Link>
            ),
          }}
          description="Install tab hint: Python SDK (experimental status)">
          {'Embedded Python SDK — Experimental (Alpha); API may change. {sdk}.'}
        </Translate>
      ),
    },
  ];

  const current = tabs[active];
  const commandBlock = current.commands.join('\n');

  return (
    <div className={styles.installWrap}>
      <div className={clsx(styles.tabs, styles.installTabs)} role="tablist" aria-label={translate({
        id: 'home.install.tabsLabel',
        message: 'Install methods',
        description: 'Aria label of the install method tabs',
      })}>
        {tabs.map((tab, index) => (
          <button
            key={tab.id}
            type="button"
            role="tab"
            id={`home-install-tab-${tab.id}`}
            aria-selected={index === active}
            aria-controls="home-install-panel"
            className={styles.tab}
            tabIndex={index === active ? 0 : -1}
            onClick={() => setActive(index)}>
            {tab.label}
          </button>
        ))}
      </div>
      <div
        id="home-install-panel"
        role="tabpanel"
        aria-labelledby={`home-install-tab-${current.id}`}
        className={styles.cli}>
        <span className={styles.cliPrompt} aria-hidden="true">
          $
        </span>
        <code className={clsx(styles.cliCmd, styles.cliCmdBlock)}>
          {/* Static command text built from the generated version constant. */}
          {commandBlock}
        </code>
        <CopyButton
          text={commandBlock}
          ariaLabel={translate(
            {
              id: 'home.install.copyLabel',
              message: 'Copy the {method} install commands',
              description: 'Aria label of the install-tab copy button',
            },
            {method: current.label},
          )}
          onCopied={() => show(`${copiedPrefix} ${current.label}`)}
          onFailed={() => show(COPY_FAILED)}
        />
      </div>
      <ReceiptLine receipt={receipt} />
      <p className={styles.cliNote}>{current.hint}</p>
    </div>
  );
}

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

import type {KeyboardEvent, ReactNode} from 'react';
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

/** Install paths for published images and source builds. */
export function InstallTabs(): ReactNode {
  const [active, setActive] = useState(0);
  const {receipt, show} = useReceipt();

  const copiedPrefix = translate({
    id: 'home.receipt.prefix',
    message: 'Copied:',
    description: 'Receipt prefix before the copied payload',
  });

  const downloadExample = `curl -fLsS https://raw.githubusercontent.com/arkflow-rs/arkflow/v${ARKFLOW_VERSION}/examples/generate_example.yaml -o generate_example.yaml`;
  const dockerCommand = `docker run --rm --platform linux/amd64 -v "$PWD/generate_example.yaml:/app/etc/config.yaml:ro" ghcr.io/arkflow-rs/arkflow:v${ARKFLOW_VERSION}`;

  const tabs: InstallMethod[] = [
    {
      id: 'docker',
      label: 'Docker',
      commands: [`${downloadExample} &&`, dockerCommand],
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
          {'Runs a sample on the released Linux amd64 image (ARM64 needs Docker emulation). See the {guide}.'}
        </Translate>
      ),
    },
    {
      id: 'source',
      label: translate({
        id: 'home.install.sourceLabel',
        message: 'Source',
        description: 'Install tab label: build from source',
      }),
      commands: [
        `git clone --branch v${ARKFLOW_VERSION} https://github.com/arkflow-rs/arkflow.git`,
        'cd arkflow',
        'cargo build --release --locked -p arkflow',
        './target/release/arkflow --version',
      ],
      hint: (
        <Translate
          id="home.install.sourceHint"
          description="Install tab hint: source build">
          {'Builds the engine from the matching release tag. See the install guide for build prerequisites.'}
        </Translate>
      ),
    },
    {
      id: 'python',
      label: 'Python',
      commands: [
        'git clone https://github.com/arkflow-rs/arkflow.git',
        'cd arkflow',
        'python3 -m venv .venv',
        'source .venv/bin/activate',
        'python -m pip install maturin',
        'cd crates/arkflow-py',
        'maturin develop',
      ],
      hint: (
        <Translate
          id="home.install.pythonHint"
          values={{
            sdk: (
              <Link className={styles.inlineLink} to="/docs/sdk/python/install-and-wheels">
                <Translate
                  id="home.install.sdkLink"
                  description="Link text to the Python SDK docs">
                  {'SDK docs'}
                </Translate>
              </Link>
            ),
          }}
          description="Install tab hint: Python SDK (experimental status)">
          {'Builds the experimental SDK from source; it is not on PyPI. {sdk}.'}
        </Translate>
      ),
    },
  ];

  const current = tabs[active];
  const commandBlock = current.commands.join('\n');

  // WAI-ARIA tabs: roving tabindex plus arrow-key navigation (same pattern
  // as CodeTabs), so every method is keyboard-reachable.
  const activate = (index: number, focus: boolean) => {
    setActive(index);
    if (focus) {
      document.getElementById(`home-install-tab-${tabs[index].id}`)?.focus();
    }
  };

  const onTablistKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    const index = tabs.findIndex(
      (tab) =>
        document.getElementById(`home-install-tab-${tab.id}`) ===
        document.activeElement,
    );
    if (index < 0) return;
    let next = -1;
    if (event.key === 'ArrowRight') next = (index + 1) % tabs.length;
    else if (event.key === 'ArrowLeft') next = (index - 1 + tabs.length) % tabs.length;
    else if (event.key === 'Home') next = 0;
    else if (event.key === 'End') next = tabs.length - 1;
    if (next >= 0) {
      event.preventDefault();
      activate(next, true);
    }
  };

  return (
    <div className={styles.installWrap}>
      <div
        className={clsx(styles.tabs, styles.installTabs)}
        role="tablist"
        aria-label={translate({
          id: 'home.install.tabsLabel',
          message: 'Install methods',
          description: 'Aria label of the install method tabs',
        })}
        onKeyDown={onTablistKeyDown}>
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
            onClick={() => activate(index, false)}>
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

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

/**
 * The hero install tabs: Docker / Binary / Cargo / Python. Every command is
 * runnable against published artifacts (the GHCR image built by
 * .github/workflows/docker.yml with the workspace version — release images
 * carry the `v`-prefixed tag —, the crates.io crate, and the Python SDK from
 * source). The Binary tab's pipeline downloads a real repository example
 * (generate → stdout, exits on its own after 10 rows), so "get a running
 * pipeline" is honest without a config detour.
 */
export function InstallTabs(): ReactNode {
  const [active, setActive] = useState(0);
  const {receipt, show} = useReceipt();

  const copiedPrefix = translate({
    id: 'home.receipt.prefix',
    message: 'Copied:',
    description: 'Receipt prefix before the copied payload',
  });

  const dockerCommand = `docker run -d --name arkflow -p 8080:8080 -v "$PWD/config.yaml:/app/etc/config.yaml:ro" ghcr.io/arkflow-rs/arkflow:v${ARKFLOW_VERSION}`;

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
      // Download-then-run: published binaries load the profile from a file
      // path (stdin support ships with the release that carries it), so a
      // piped `arkflow -c -` would fail on today's releases.
      commands: [
        '# Releases: https://github.com/arkflow-rs/arkflow/releases',
        'curl -sL https://raw.githubusercontent.com/arkflow-rs/arkflow/main/examples/generate_example.yaml -o generate_example.yaml',
        'arkflow --config generate_example.yaml',
      ],
      hint: (
        <Translate
          id="home.install.binaryHint"
          description="Install tab hint: binary download-and-run (what the example does)">
          {
            'generate_example.yaml prints 10 sample rows and exits — no services, no config of your own.'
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
      // No PyPI package exists yet — the honesty gate (docs/scripts/
      // check-install-claims.mjs) rejects the bare PyPI claim. The
      // source build is the real install path; the SDK docs carry it.
      commands: [
        'pip install maturin',
        'git clone https://github.com/arkflow-rs/arkflow.git',
        'cd arkflow/crates/arkflow-py && maturin develop',
      ],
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
          description="Install tab hint: Python SDK (experimental status, source build)">
          {'Embedded Python SDK — Experimental (Alpha); API may change. Built from source. {sdk}.'}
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

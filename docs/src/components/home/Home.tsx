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
import clsx from 'clsx';

import {Reveal} from './Reveal';
import {CodeTabs, linesMeta, commandsMeta, type CodeTab} from './CodeTabs';
import {ComponentCatalog} from './ComponentCatalog';
import {InstallTabs} from './InstallTabs';
import {HeroConsoleWindow, HubWindow} from './windows';
import {
  HERO_CTA_GITHUB,
  HERO_CTA_PRIMARY,
  HERO_EYEBROW,
  KIND_LABELS,
  SCENARIO_TAB_META,
  TRUST_ITEMS,
} from './content';
import {
  ARKFLOW_VERSION,
  CODE_SCENARIOS,
  HOME_COMPONENT_GROUPS,
  HOME_COMPONENT_TOTAL,
  PYTHON_EXAMPLE,
  PYTHON_EXAMPLE_SOURCE,
  PYCAPSULE_EXAMPLE,
  RAW_EXAMPLES_BASE,
} from './homeData.generated';
import {HomeFooter} from './HomeFooter';
import {HomeNav} from './HomeNav';
import {
  IconApproval,
  IconArrowRight,
  IconCode,
  IconGithub,
  IconGrid,
  IconHa,
  IconHub,
  IconLayers,
  IconLock,
  IconMetrics,
  IconShield,
} from './icons';
import styles from './home.module.css';

const GITHUB_URL = 'https://github.com/arkflow-rs/arkflow';
const QUICKSTART_URL = '/docs/get-started/quickstart';

function useHomeCanvas(): void {
  // Paint the html/body canvas in the homepage palette while this page is
  // mounted (docs pages keep their own canvas); cleanup restores on route
  // change. See the matching rules in src/css/custom.css.
  useEffect(() => {
    document.documentElement.dataset.afHome = 'true';
    return () => {
      delete document.documentElement.dataset.afHome;
    };
  }, []);
}

function SectionHead({
  id,
  kickerNum,
  kickerText,
  title,
  sub,
  center,
}: {
  id: string;
  kickerNum: string;
  kickerText: ReactNode;
  title: ReactNode;
  sub?: ReactNode;
  center?: boolean;
}): ReactNode {
  return (
    <Reveal className={clsx(styles.sectionHead, center && styles.sectionHeadCenter)}>
      <p className={styles.kicker}>
        <span className={styles.knum}>{kickerNum}</span> {kickerText}
      </p>
      <h2 id={id}>{title}</h2>
      {sub && <p className={styles.sectionSub}>{sub}</p>}
    </Reveal>
  );
}

/* ============================================================
 * Hero
 * ============================================================ */

function Hero(): ReactNode {
  return (
    <section className={styles.hero} aria-labelledby="home-hero-title">
      <div className={styles.heroGlow} aria-hidden="true" />
      <div className={clsx(styles.container, styles.heroInner)}>
        <Reveal className={styles.heroCopy}>
          <p className={styles.eyebrow}>
            <span className={styles.eyebrowDot} aria-hidden="true" />
            {HERO_EYEBROW}
          </p>
          <h1 id="home-hero-title" className={styles.heroTitle}>
            <Translate id="home.hero.title.1" description="Hero title line 1">
              {'Stream processing,'}
            </Translate>
            <br />
            <span className={styles.grad}>
              <Translate id="home.hero.title.2" description="Hero title line 2 (gradient)">
                {'built on Arrow.'}
              </Translate>
            </span>
          </h1>
          <p className={styles.heroSub}>
            <Translate id="home.hero.sub" description="Hero subtitle">
              {
                'Define pipelines in YAML or Python. One Rust engine runs them on an Apache Arrow and DataFusion kernel — zero-cluster to start, a fleet when you scale.'
              }
            </Translate>
          </p>
          <div className={styles.heroCtas}>
            <Link className={clsx(styles.btn, styles.btnPrimary, styles.btnLg)} to={QUICKSTART_URL}>
              {HERO_CTA_PRIMARY}
            </Link>
            <a className={clsx(styles.btn, styles.btnGhost, styles.btnLg)} href={GITHUB_URL} target="_blank" rel="noopener">
              <IconGithub className={styles.btnIcon} />
              {HERO_CTA_GITHUB}
            </a>
          </div>
          <InstallTabs />
          <ul className={styles.facts} aria-label={translate({id: 'home.hero.factsLabel', message: 'ArkFlow at a glance', description: 'Aria label of the hero facts list'})}>
            <li>
              <b>{HOME_COMPONENT_TOTAL}</b>{' '}
              <span>
                <Translate id="home.hero.fact.components" description="Hero fact: component count">
                  {'components'}
                </Translate>
              </span>
            </li>
            <li>
              <b>SQL</b> <span className={styles.soft}>·</span> <b>VRL</b>{' '}
              <span className={styles.soft}>·</span> <b>Python</b>
            </li>
            <li>
              <b>
                <Translate id="home.hero.fact.exactlyOnce" description="Hero fact: exactly-once">
                  {'Exactly-once'}
                </Translate>
              </b>{' '}
              <span>
                <Translate id="home.hero.fact.optIn" description="Hero fact qualifier: opt-in">
                  {'opt-in'}
                </Translate>
              </span>
            </li>
            <li>
              <b>Hub</b>{' '}
              <span>
                <Translate id="home.hero.fact.controlPlane" description="Hero fact: control plane">
                  {'control plane'}
                </Translate>
              </span>
            </li>
          </ul>
        </Reveal>
        <Reveal delayMs={80}>
          <HeroConsoleWindow />
        </Reveal>
      </div>
    </section>
  );
}

/* ============================================================
 * Trust strip
 * ============================================================ */

function Trust(): ReactNode {
  return (
    <section className={styles.trust} aria-label={translate({id: 'home.trust.label', message: 'Trust and compatibility', description: 'Aria label of the trust strip'})}>
      <div className={styles.container}>
        <Reveal className={styles.trustInner}>
          <ul className={styles.trustList}>
            {TRUST_ITEMS.map((item) => (
              <li key={item.label} className={styles.trustItem}>
                <b>{item.label}</b>
                <span>{item.sub}</span>
              </li>
            ))}
          </ul>
        </Reveal>
      </div>
    </section>
  );
}

/* ============================================================
 * Capability grid (uneven card sizes)
 * ============================================================ */

function Capabilities(): ReactNode {
  const count = (kind: string) =>
    HOME_COMPONENT_GROUPS.find((group) => group.kind === kind)?.chips.length ?? 0;

  return (
    <section className={styles.section} id="kernel" aria-labelledby="home-kernel-title">
      <div className={styles.container}>
        <SectionHead
          id="home-kernel-title"
          kickerNum="01"
          kickerText={
            <Translate id="home.capabilities.kicker" description="Capabilities section kicker">
              {'One engine'}
            </Translate>
          }
          title={
            <Translate id="home.capabilities.title" description="Capabilities section heading">
              {'Built from the kernel outward.'}
            </Translate>
          }
          sub={
            <Translate id="home.capabilities.sub" description="Capabilities section lead">
              {
                'Streams and Jobs compile to the same JobSpec and run on one columnar engine. Reliability, the component catalog, the Python SDK — everything sits on that core.'
              }
            </Translate>
          }
        />
        <div className={styles.capabilityGrid}>
          <Reveal className={clsx(styles.card, styles.cardKernel)}>
            <div className={styles.cardTop}>
              <span className={styles.cardIcon} aria-hidden="true">
                <IconLayers />
              </span>
              <span className={styles.cardLabel}>Kernel</span>
            </div>
            <h3>
              <Translate id="home.capabilities.kernel.title" description="Kernel card heading">
                {'One columnar core'}
              </Translate>
            </h3>
            <div className={styles.cardBody}>
              <p>
                <Translate
                  id="home.capabilities.kernel.body"
                  values={{
                    jobspec: <code>JobSpec</code>,
                    flume: <code>flume</code>,
                    recordbatch: <code>RecordBatch</code>,
                  }}
                  description="Kernel card body">
                  {
                    'Streams and Jobs compile to the same {jobspec} and share one executor. Operator chains fuse; bounded {flume} channels apply backpressure; every batch is an Arrow {recordbatch}.'
                  }
                </Translate>
              </p>
              <div
                className={styles.flowline}
                aria-label={translate({
                  id: 'home.capabilities.kernel.flowLabel',
                  message: 'Streams and Jobs compile to JobSpec and run on the executor',
                  description: 'Aria label of the kernel compile-flow strip',
                })}>
                <span className={styles.flowPill}>streams.yaml</span>
                <span className={styles.flowPill}>jobs.yaml</span>
                <span className={styles.flowArrow} aria-hidden="true">
                  →
                </span>
                <span className={clsx(styles.flowPill, styles.flowPillAccent)}>JobSpec</span>
                <span className={styles.flowArrow} aria-hidden="true">
                  →
                </span>
                <span className={styles.flowPill}>executor</span>
              </div>
            </div>
            <div className={styles.tagrow}>
              <span className={styles.tag}>MessageBatch · Arrow</span>
              <span className={styles.tag}>flume = 0.11 · 1024</span>
              <span className={styles.tag}>__meta_* source columns</span>
            </div>
          </Reveal>

          <Reveal delayMs={60} className={clsx(styles.card, styles.cardReliability)}>
            <div className={styles.cardTop}>
              <span className={styles.cardIcon} aria-hidden="true">
                <IconShield />
              </span>
              <span className={styles.cardLabel}>
                <Translate id="home.capabilities.reliability.label" description="Reliability card label">
                  {'Reliability'}
                </Translate>
              </span>
            </div>
            <h3>
              <Translate id="home.capabilities.reliability.title" description="Reliability card heading">
                {'Reliability, spelled out'}
              </Translate>
            </h3>
            <div className={styles.cardBody}>
              <div className={styles.relItem}>
                <div className={styles.relHead}>
                  <h4>
                    <Translate id="home.capabilities.reliability.wal" description="WAL item title">
                      {'Opt-in WAL'}
                    </Translate>
                  </h4>
                  <span className={clsx(styles.badge, styles.badgeAmber)}>
                    <span className={styles.bdot} aria-hidden="true" />
                    <Translate id="home.badge.optIn" description="Badge: opt-in">
                      {'opt-in'}
                    </Translate>
                  </span>
                </div>
                <p>
                  <Translate
                    id="home.capabilities.reliability.walBody"
                    values={{
                      perEntry: <code>per_entry</code>,
                      groupCommit: <code>group_commit</code>,
                      periodic: <code>periodic</code>,
                    }}
                    description="WAL item body">
                    {
                      'Local disk or S3, Zstd-compressed. Flush {perEntry}, {groupCommit}, or {periodic}.'
                    }
                  </Translate>
                </p>
                <p className={styles.micro}>
                  <Translate id="home.capabilities.reliability.walMicro" description="WAL default delivery note">
                    {'Default delivery: at-least-once.'}
                  </Translate>
                </p>
              </div>
              <div className={styles.relItem}>
                <div className={styles.relHead}>
                  <h4>
                    <Translate id="home.capabilities.reliability.eos" description="Exactly-once item title">
                      {'End-to-end exactly-once'}
                    </Translate>
                  </h4>
                  <span className={clsx(styles.badge, styles.badgeAmber)}>
                    <span className={styles.bdot} aria-hidden="true" />
                    <Translate id="home.badge.optIn" description="Badge: opt-in">
                      {'opt-in'}
                    </Translate>
                  </span>
                </div>
                <p>
                  <Translate
                    id="home.capabilities.reliability.eosBody"
                    values={{
                      requirements: (
                        <Link
                          className={styles.inlineLink}
                          to="/docs/components/outputs/iceberg">
                          <Translate
                            id="home.eos.icebergRequirements"
                            description="Link text: the Iceberg output's documented exactly-once requirements">
                            {'documented requirements'}
                          </Translate>
                        </Link>
                      ),
                    }}
                    description="Exactly-once item body">
                    {
                      'Kafka L3 transactional offsets, or Iceberg atomic append with watermark dedup under its {requirements}. Other sinks stay at-least-once; absorb duplicates with an idempotent sink such as UPSERT. Iceberg writes existing tables; it does not create them.'
                    }
                  </Translate>
                </p>
              </div>
              <div className={styles.relItem}>
                <div className={styles.relHead}>
                  <h4>
                    <Translate id="home.capabilities.reliability.dlq" description="DLQ item title">
                      {'Structured DLQ'}
                    </Translate>
                  </h4>
                  <span className={clsx(styles.badge, styles.badgeBlue)}>
                    <Translate id="home.badge.schema" description="Badge: schema">
                      {'schema'}
                    </Translate>
                  </span>
                </div>
                <p>
                  <Translate
                    id="home.capabilities.reliability.dlqBody"
                    values={{
                      onError: <code>on_error: fail | dlq | drop | error_column</code>,
                      dlqCols: <code>__dlq_*</code>,
                      breaker: <code>max_consecutive_errors</code>,
                    }}
                    description="DLQ item body">
                    {
                      '{onError} · 7 {dlqCols} columns · 64 KiB payload truncation · {breaker} breaker.'
                    }
                  </Translate>
                </p>
                <p className={styles.micro}>
                  <Translate id="home.capabilities.reliability.dlqMicro" description="DLQ fatal-errors note">
                    {'Connection, auth, and timeout errors stay fatal.'}
                  </Translate>
                </p>
              </div>
            </div>
          </Reveal>

          <Reveal delayMs={120} className={clsx(styles.card, styles.cardComponents)}>
            <div className={styles.cardTop}>
              <span className={styles.cardIcon} aria-hidden="true">
                <IconGrid />
              </span>
              <span className={styles.cardLabel}>
                <Translate id="home.capabilities.ecosystem.label" description="Ecosystem card label">
                  {'Ecosystem'}
                </Translate>
              </span>
            </div>
            <h3>
              <Translate
                id="home.capabilities.ecosystem.title"
                values={{count: String(HOME_COMPONENT_TOTAL)}}
                description="Ecosystem card heading; count comes from the generated inventory data">
                {'{count} components, zero glue'}
              </Translate>
            </h3>
            <p>
              <Translate
                id="home.capabilities.ecosystem.body"
                values={{
                  inputs: String(count('input')),
                  outputs: String(count('output')),
                  processors: String(count('processor')),
                  buffers: String(count('buffer')),
                  codecs: String(count('codec')),
                  temporary: String(count('temporary')),
                }}
                description="Ecosystem card body; counts are interpolated from the generated inventory data">
                {
                  '{inputs} inputs, {outputs} outputs, {processors} processors, {buffers} buffers, {codecs} codecs, and {temporary} temporary store. AI/RAG ships in the same catalog.'
                }
              </Translate>
            </p>
            <div className={styles.compStats} aria-label={translate({id: 'home.capabilities.ecosystem.statsLabel', message: 'Component counts', description: 'Aria label of the component count grid'})}>
              {HOME_COMPONENT_GROUPS.map((group) => (
                <div key={group.kind} className={styles.compStat}>
                  <b>{group.chips.length}</b>
                  <span>{KIND_LABELS[group.kind]}</span>
                </div>
              ))}
            </div>
            <div className={styles.tagrow}>
              <span className={styles.tag}>embedding · llm · vector_search</span>
              <span className={styles.tag}>qdrant · milvus · pgvector · iceberg</span>
            </div>
            <a className={styles.cardLink} href="#components">
              <Translate id="home.capabilities.ecosystem.link" description="Ecosystem card link">
                {'Browse the catalog'}
              </Translate>
              <IconArrowRight />
            </a>
          </Reveal>

          <Reveal delayMs={180} className={clsx(styles.card, styles.cardPython)}>
            <div className={styles.cardTop}>
              <span className={styles.cardIcon} aria-hidden="true">
                <IconCode />
              </span>
              <span className={styles.cardLabel}>Python SDK</span>
              <span
                className={clsx(styles.badge, styles.badgeAmber, styles.badgeWrap)}
                title={translate({
                  id: 'home.badge.experimentalTitle',
                  message:
                    'Experimental (Alpha) — the API may change in any release.',
                  description: 'Tooltip of the Python SDK experimental badge',
                })}>
                <Translate id="home.badge.experimental" description="Python SDK status badge">
                  {'Experimental (Alpha) · API may change'}
                </Translate>
              </span>
            </div>
            <h3>
              <Translate id="home.capabilities.python.title" description="Python card heading">
                {'Python, embedded.'}
              </Translate>
            </h3>
            <div className={styles.cardBody}>
              <p>
                <Translate
                  id="home.capabilities.python.body"
                  values={{
                    arkflowPy: <code>arkflow-py</code>,
                    maturinDevelop: <code>maturin develop</code>,
                    toYaml: <code>to_yaml()</code>,
                  }}
                  description="Python card body">
                  {
                    '{arkflowPy} runs the Tokio + Arrow kernel inside your Python process (built from source with {maturinDevelop}). Arrow PyCapsule gives Polars and DuckDB zero-copy batches; connector-backed pipelines export with {toYaml} to run in the binary or Hub.'
                  }
                </Translate>
              </p>
              <pre
                className={styles.miniCode}
                aria-label={translate({
                  id: 'home.capabilities.python.codeLabel',
                  message: 'Zero-copy batch interchange with Polars and DuckDB',
                  description: 'Aria label of the PyCapsule mini code block',
                })}>
                <code>{PYCAPSULE_EXAMPLE}</code>
              </pre>
            </div>
            <div className={styles.tagrow}>
              <span className={styles.tag}>maturin develop</span>
              <span className={styles.tag}>Polars / DuckDB</span>
              <span className={styles.tag}>to_yaml()</span>
            </div>
            <Link className={styles.cardLink} to="/docs/sdk/python/overview">
              <Translate id="home.capabilities.python.link" description="Python card link">
                {'Read the SDK docs'}
              </Translate>
              <IconArrowRight />
            </Link>
          </Reveal>

          <Reveal delayMs={240} className={clsx(styles.card, styles.cardHub)}>
            <div className={styles.hubSplit}>
              <div className={styles.cardTop}>
                <span className={styles.cardIcon} aria-hidden="true">
                  <IconHub />
                </span>
                <span className={styles.cardLabel}>Hub</span>
                <span className={clsx(styles.badge, styles.badgeAmber)}>
                  <Translate id="home.window.hub.ai" description="AI Copilot status badge">
                    {'AI Copilot · Proposal-only'}
                  </Translate>
                </span>
              </div>
              <h3>
                <Translate id="home.capabilities.hub.title" description="Hub card heading">
                  {'The fleet is optional.'}
                </Translate>
              </h3>
              <p>
                <Translate
                  id="home.capabilities.hub.body"
                  values={{
                    arkn: <code>arkn_</code>,
                    aiCopilot: <code>ai_copilot</code>,
                  }}
                  description="Hub card body">
                  {
                    'An optional Hub–Agent control plane with PostgreSQL lease HA, mTLS, per-node {arkn} credentials, and opt-in two-person rollout approvals. The 11-view console includes an xyflow Job DAG editor and a proposal-only AI Copilot, visible only when the Hub enables {aiCopilot}.'
                  }
                </Translate>
              </p>
              <a className={styles.cardLink} href="#hub">
                <Translate id="home.capabilities.hub.link" description="Hub card link">
                  {'See the control plane'}
                </Translate>
                <IconArrowRight />
              </a>
            </div>
            <div className={styles.hubMiniGrid} aria-label={translate({id: 'home.capabilities.hub.gridLabel', message: 'Hub capabilities', description: 'Aria label of the hub mini grid'})}>
              <div className={styles.hubMini}>
                <span>
                  <Translate id="home.capabilities.hub.mini.ha" description="Hub mini grid: HA label">
                    {'HA'}
                  </Translate>
                </span>
                <b>PostgreSQL lease + epoch</b>
              </div>
              <div className={styles.hubMini}>
                <span>
                  <Translate id="home.capabilities.hub.mini.security" description="Hub mini grid: security label">
                    {'Security'}
                  </Translate>
                </span>
                <b>mTLS · arkn_ credentials</b>
              </div>
              <div className={styles.hubMini}>
                <span>
                  <Translate id="home.capabilities.hub.mini.change" description="Hub mini grid: change label">
                    {'Change'}
                  </Translate>
                </span>
                <b>
                  <Translate id="home.capabilities.hub.mini.changeValue" description="Hub mini grid: opt-in two-person approval">
                    {'Opt-in two-person approval'}
                  </Translate>
                </b>
              </div>
              <div className={styles.hubMini}>
                <span>
                  <Translate id="home.capabilities.hub.mini.console" description="Hub mini grid: console label">
                    {'Console'}
                  </Translate>
                </span>
                <b>
                  <Translate id="home.capabilities.hub.mini.consoleValue" description="Hub mini grid: console views">
                    {'11 views · xyflow DAG'}
                  </Translate>
                </b>
              </div>
            </div>
          </Reveal>
        </div>
      </div>
    </section>
  );
}

/* ============================================================
 * Code examples
 * ============================================================ */

function scenarioCodeTabs(scenarioId: string): CodeTab[] {
  const scenario =
    CODE_SCENARIOS.find((entry) => entry.id === scenarioId) ?? CODE_SCENARIOS[0];
  const copiedPrefix = translate({
    id: 'home.receipt.prefix',
    message: 'Copied:',
    description: 'Receipt prefix before the copied payload',
  });
  const fileName = scenario.file.split('/').pop() ?? scenario.file;

  const tabs: CodeTab[] = [
    {
      id: `${scenario.id}-yaml`,
      label: 'YAML',
      language: 'yaml',
      file: scenario.file,
      code: scenario.yaml,
      meta: linesMeta(scenario.yaml.split('\n').length, 'YAML'),
      receiptText: `${copiedPrefix} ${scenario.file}`,
      copyAriaLabel: translate({
        id: 'home.code.copy.yaml',
        message: 'Copy the YAML example',
        description: 'Aria label: copy YAML example',
      }),
    },
  ];
  if (scenario.id === 'dlq') {
    // The embedded Python SDK quickstart is the canonical Python sample.
    tabs.push({
      id: `${scenario.id}-python`,
      label: 'Python',
      language: 'python',
      file: PYTHON_EXAMPLE_SOURCE,
      code: PYTHON_EXAMPLE,
      meta: linesMeta(PYTHON_EXAMPLE.split('\n').length, 'Python'),
      receiptText: `${copiedPrefix} ${PYTHON_EXAMPLE_SOURCE}`,
      copyAriaLabel: translate({
        id: 'home.code.copy.python',
        message: 'Copy the Python example',
        description: 'Aria label: copy Python example',
      }),
    });
  }
  // CLI tab: download the real example, validate offline, and (when the
  // file needs no external services) run it.
  const cliLines = [
    `# ${scenario.file}`,
    `curl -sL ${RAW_EXAMPLES_BASE}/${scenario.file} -o ${fileName}`,
    '# Validate offline',
    `arkflow --config ${fileName} --validate`,
  ];
  if (scenario.standalone) {
    cliLines.push('# Run it (prints rows, Ctrl-C stops)', `arkflow --config ${fileName}`);
  }
  tabs.push({
    id: `${scenario.id}-cli`,
    label: 'CLI',
    language: 'shell',
    file: 'arkflow CLI',
    code: cliLines.join('\n'),
    meta: commandsMeta(cliLines.filter((line) => !line.startsWith('#')).length),
    receiptText: `${copiedPrefix} arkflow CLI · ${fileName}`,
    copyAriaLabel: translate({
      id: 'home.code.copy.cli',
      message: 'Copy the CLI commands',
      description: 'Aria label: copy CLI commands',
    }),
  });
  return tabs;
}

function CodeSection(): ReactNode {
  const [scenarioId, setScenarioId] = useState(CODE_SCENARIOS[0].id);
  const scenario =
    CODE_SCENARIOS.find((entry) => entry.id === scenarioId) ?? CODE_SCENARIOS[0];
  const meta = SCENARIO_TAB_META[scenario.id];

  return (
    <section className={styles.section} id="code" aria-labelledby="home-code-title">
      <div className={styles.container}>
        <SectionHead
          id="home-code-title"
          kickerNum="02"
          kickerText={
            <Translate id="home.code.kicker" description="Code section kicker">
              {'Read the config'}
            </Translate>
          }
          title={
            <Translate id="home.code.title" description="Code section heading">
              {'The claims are in the config.'}
            </Translate>
          }
          sub={
            <Translate id="home.code.sub" description="Code section lead">
              {
                'Every scenario below is a real repository example file. Pick one, switch YAML/Python/CLI, copy and run it.'
              }
            </Translate>
          }
        />
        <Reveal className={styles.codeLayout}>
          <div className={styles.codeCol}>
            <div className={styles.scenarioBar} role="group" aria-label={translate({
              id: 'home.code.scenarios.label',
              message: 'Example scenarios',
              description: 'Aria label of the scenario chip row',
            })}>
              {CODE_SCENARIOS.map((entry) => (
                <button
                  key={entry.id}
                  type="button"
                  className={clsx(
                    styles.scenarioChip,
                    entry.id === scenarioId && styles.scenarioChipActive,
                  )}
                  aria-pressed={entry.id === scenarioId}
                  onClick={() => setScenarioId(entry.id)}>
                  {SCENARIO_TAB_META[entry.id]?.label ?? entry.id}
                </button>
              ))}
            </div>
            <p className={styles.scenarioBlurb}>{meta?.blurb}</p>
            {/* Keyed by scenario: switching resets the tab index (scenarios
             * expose different tab sets — e.g. only Essentials has Python). */}
            <CodeTabs key={scenarioId} tabs={scenarioCodeTabs(scenarioId)} />
            <div className={styles.scenarioLinks}>
              <span className={styles.scenarioLinksLabel}>
                <Translate
                  id="home.code.scenarios.components"
                  description="Label above the scenario's component deep links">
                  {'Components in this example'}
                </Translate>
              </span>
              {scenario.components.map((component) => (
                <Link
                  key={component.name}
                  className={styles.scenarioLink}
                  to={component.route}>
                  {component.name}
                </Link>
              ))}
            </div>
          </div>
          <aside className={styles.notes} aria-labelledby="home-notes-title">
            <h3 id="home-notes-title">
              <Translate id="home.code.notes.title" description="Notes panel heading">
                {'Objective boundaries'}
              </Translate>
            </h3>
            <ol className={styles.notesList}>
              <li>
                <p>
                  <b>
                    <Translate id="home.code.notes.1Title" description="Note 1 title">
                      {'Streams reject sliding windows and joins.'}
                    </Translate>
                  </b>
                  <Translate
                    id="home.code.notes.1Body"
                    values={{sliding: <code>sliding_window</code>, join: <code>join</code>}}
                    description="Note 1 body">
                    {
                      'The stream compiler refuses {sliding} and {join} buffers in a Stream config — model the topology as a Job DAG with event time and keyed state instead.'
                    }
                  </Translate>
                </p>
              </li>
              <li>
                <p>
                  <b>
                    <Translate id="home.code.notes.2Title" description="Note 2 title">
                      {'Durability is opt-in.'}
                    </Translate>
                  </b>
                  <Translate
                    id="home.code.notes.2Body"
                    values={{
                      enabled: <code>durability.enabled: true</code>,
                      requirements: (
                        <Link
                          className={styles.inlineLink}
                          to="/docs/components/outputs/iceberg">
                          <Translate
                            id="home.eos.icebergRequirements"
                            description="Link text: the Iceberg output's documented exactly-once requirements">
                            {'documented requirements'}
                          </Translate>
                        </Link>
                      ),
                    }}
                    description="Note 2 body">
                    {
                      'WAL requires {enabled}; without it the default is at-least-once. Exactly-once is opt-in too: Kafka L3 transactional offsets, or Iceberg atomic append with watermark dedup under its {requirements}. Other sinks stay at-least-once; absorb duplicates with an idempotent sink such as UPSERT.'
                    }
                  </Translate>
                </p>
              </li>
              <li>
                <p>
                  <b>
                    <Translate id="home.code.notes.3Title" description="Note 3 title">
                      {'AI and Python have edges.'}
                    </Translate>
                  </b>
                  <Translate id="home.code.notes.3Body" description="Note 3 body">
                    {
                      'AI processors call an OpenAI-compatible HTTP API; no model weights are embedded. Iceberg writes existing tables only. The Python SDK is Experimental (Alpha), and its API may change in any release.'
                    }
                  </Translate>
                </p>
              </li>
            </ol>
            <p className={styles.notesFoot}>
              <Translate id="home.code.notes.foot" description="Notes footer: CI validation">
                {
                  'Every example config registered in the repository is deep-validated in CI.'
                }
              </Translate>
            </p>
          </aside>
        </Reveal>
      </div>
    </section>
  );
}

/* ============================================================
 * Component catalog
 * ============================================================ */

function ComponentsSection(): ReactNode {
  return (
    <section className={styles.section} id="components" aria-labelledby="home-components-title">
      <div className={styles.container}>
        <SectionHead
          id="home-components-title"
          kickerNum="03"
          kickerText={
            <Translate id="home.components.kicker" description="Components section kicker">
              {'Ecosystem'}
            </Translate>
          }
          title={
            <Translate
              id="home.components.title"
              values={{count: String(HOME_COMPONENT_TOTAL)}}
              description="Components section heading; count comes from the generated inventory data">
              {'{count} components. Six kinds. One config.'}
            </Translate>
          }
          sub={
            <Translate id="home.components.sub" description="Components section lead">
              {
                'Every ID below is registered in the engine and documented. Filter the catalog, then open any component reference page.'
              }
            </Translate>
          }
        />
        <Reveal>
          <ComponentCatalog />
        </Reveal>
      </div>
    </section>
  );
}

/* ============================================================
 * Hub
 * ============================================================ */

function HubSection(): ReactNode {
  const specs = [
    {
      icon: <IconHa />,
      title: <Translate id="home.hub.spec.ha" description="Hub spec: lease HA">{'PostgreSQL lease HA'}</Translate>,
      body: (
        <Translate
          id="home.hub.spec.haBody"
          description="Hub spec body: lease HA">
          {
            'Lease-based leader election with epoch write fencing — a standby takes over without double-writing.'
          }
        </Translate>
      ),
    },
    {
      icon: <IconLock />,
      title: (
        <Translate id="home.hub.spec.mtls" description="Hub spec: mTLS">
          {'mTLS and scoped credentials'}
        </Translate>
      ),
      body: (
        <Translate
          id="home.hub.spec.mtlsBody"
          values={{
            arkn: <code>arkn_</code>,
            matrix: (
              <Link className={styles.inlineLink} to="/docs/operate/tls-matrix">
                <Translate
                  id="home.hub.tlsMatrix"
                  description="Link text to the TLS matrix doc">
                  {'see the TLS matrix'}
                </Translate>
              </Link>
            ),
          }}
          description="Hub spec body: mTLS">
          {
            'Hub, Agent, and data-plane traffic can run over mTLS ({matrix}; Helm enables it by default). Each node gets an {arkn} credential with per-credential rate limits.'
          }
        </Translate>
      ),
    },
    {
      icon: <IconApproval />,
      title: (
        <Translate id="home.hub.spec.approvals" description="Hub spec: opt-in two-person approval">
          {'Two-person approval, opt-in'}
        </Translate>
      ),
      body: (
        <Translate
          id="home.hub.spec.approvalsBody"
          values={{
            flag: <code>ARKFLOW_APPROVAL_REQUIRED=true</code>,
            gate: (
              <Link
                className={styles.inlineLink}
                to="/docs/operate/control-plane/reconciliation">
                <Translate
                  id="home.hub.approvalGate"
                  description="Link text to the configuration approval-gate docs">
                  {'approval gate'}
                </Translate>
              </Link>
            ),
          }}
          description="Hub spec body: approvals (Hub env var)">
          {
            'Two-person approval is opt-in ({flag}). When enabled, config changes and rollouts pass an {gate}, with OIDC, RBAC, and an audit trail behind it.'
          }
        </Translate>
      ),
    },
    {
      icon: <IconMetrics />,
      title: (
        <Translate id="home.hub.spec.observability" description="Hub spec: observability">
          {'Prometheus, opt-in OTel'}
        </Translate>
      ),
      body: (
        <Translate
          id="home.hub.spec.observabilityBody"
          values={{ready: <code>/ready</code>, live: <code>/live</code>}}
          description="Hub spec body: observability">
          {
            'Text metrics plus {ready} and {live} probes. OpenTelemetry traces are opt-in.'
          }
        </Translate>
      ),
    },
  ];

  return (
    <section className={styles.section} id="hub" aria-labelledby="home-hub-title">
      <div className={styles.container}>
        <div className={styles.hubLayout}>
          <div className={styles.hubCopy}>
            <Reveal>
              <p className={styles.kicker}>
                <span className={styles.knum}>04</span>{' '}
                <Translate id="home.hub.kicker" description="Hub section kicker">
                  {'Control plane'}
                </Translate>
              </p>
              <h2 id="home-hub-title">
                <Translate id="home.hub.title" description="Hub section heading">
                  {'From one binary to a managed fleet.'}
                </Translate>
              </h2>
              <p className={styles.sectionSub}>
                <Translate id="home.hub.sub" description="Hub section lead">
                  {
                    'The Hub–Agent control plane is optional. When you need it: HA, mTLS, approvals, audit, and one console for the whole fleet.'
                  }
                </Translate>
              </p>
            </Reveal>
            <Reveal delayMs={60}>
              <ul className={styles.hubSpecs}>
                {specs.map((spec, index) => (
                  <li key={index} className={styles.hubSpec}>
                    <span className={styles.specIco} aria-hidden="true">
                      {spec.icon}
                    </span>
                    <div>
                      <h3>{spec.title}</h3>
                      <p>{spec.body}</p>
                    </div>
                  </li>
                ))}
              </ul>
            </Reveal>
            <Reveal delayMs={120}>
              <Link className={styles.cardLink} to="/docs/operate/overview">
                <Translate id="home.hub.link" description="Hub section link">
                  {'Read the control-plane docs'}
                </Translate>
                <IconArrowRight />
              </Link>
            </Reveal>
          </div>
          <Reveal delayMs={80} className={styles.hubWindowWrap}>
            <HubWindow />
          </Reveal>
        </div>
      </div>
    </section>
  );
}

/* ============================================================
 * CTA
 * ============================================================ */

function Cta(): ReactNode {
  return (
    <section className={styles.cta} id="start" aria-labelledby="home-cta-title">
      <div className={styles.ctaGlow} aria-hidden="true" />
      <div className={clsx(styles.container, styles.ctaInner)}>
        <Reveal>
          <p className={clsx(styles.kicker, styles.kickerCenter)}>
            <span className={styles.knum}>05</span>{' '}
            <Translate id="home.cta.kicker" description="CTA kicker">
              {'Start'}
            </Translate>
          </p>
          <h2 id="home-cta-title" className={styles.ctaTitle}>
            <Translate id="home.cta.title" description="CTA heading">
              {'Start with one binary.'}
            </Translate>
          </h2>
          <p className={styles.ctaSub}>
            <Translate id="home.cta.sub" description="CTA lead">
              {
                'Run a pipeline locally, validate the config, and only add a Hub when the fleet arrives.'
              }
            </Translate>
          </p>
          <div className={styles.ctaActions}>
            <Link className={clsx(styles.btn, styles.btnPrimary, styles.btnLg)} to={QUICKSTART_URL}>
              {HERO_CTA_PRIMARY}
            </Link>
            <a className={clsx(styles.btn, styles.btnGhost, styles.btnLg)} href={GITHUB_URL} target="_blank" rel="noopener">
              {HERO_CTA_GITHUB}
            </a>
          </div>
          <p className={styles.ctaNote}>
            Apache-2.0 ·{' '}
            <Translate id="home.cta.noAccount" description="CTA note: no account required">
              {'no account required'}
            </Translate>{' '}
            · ghcr.io/arkflow-rs/arkflow:v{ARKFLOW_VERSION}
          </p>
        </Reveal>
      </div>
    </section>
  );
}

/* ============================================================
 * Page
 * ============================================================ */

export default function Home(): ReactNode {
  useHomeCanvas();
  return (
    <div className={`${styles.afHome} af-home-page`}>
      <HomeNav />
      <main>
        <Hero />
        <Trust />
        <Capabilities />
        <CodeSection />
        <ComponentsSection />
        <HubSection />
        <Cta />
      </main>
      <HomeFooter />
    </div>
  );
}

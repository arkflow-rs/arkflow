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

import {readFileSync} from 'node:fs';
import {fileURLToPath} from 'node:url';

import {themes as prismThemes} from 'prism-react-renderer';
import type {Config} from '@docusaurus/types';
import type * as Preset from '@docusaurus/preset-classic';
import ConfigLocalized from './docusaurus.config.localized.json';

// This runs in Node.js - Don't use client-side code here (browser APIs, JSX...)

// Config-level strings (tagline, announcement bar) can't use the theme's
// <Translate> machinery: the config is loaded by jiti, outside the webpack
// alias space that provides @docusaurus/Translate. Same approach as the
// official Docusaurus site: per-locale values resolved through the
// DOCUSAURUS_CURRENT_LOCALE env var that buildLocale/start set per build.
const defaultLocale = 'en';

// The site chrome shows the engine version; read it from the workspace so the
// pill can never drift from Cargo.toml.
const workspaceVersion =
  /^version = "([^"]+)"/m.exec(
    readFileSync(fileURLToPath(new URL('../Cargo.toml', import.meta.url)), 'utf8'),
  )?.[1] ?? '0.0.0';
const baseUrl = '/';
const locales = ['en', 'zh-Hans'];

// Homepage routes, used by the pre-hydration script below.
const homePaths = locales.map((locale) =>
  locale === defaultLocale ? baseUrl : `${baseUrl}${locale}/`,
);

function getLocalizedConfigValue(key: keyof typeof ConfigLocalized): string {
  const currentLocale = process.env.DOCUSAURUS_CURRENT_LOCALE ?? defaultLocale;
  const values = ConfigLocalized[key] as Record<string, string>;
  if (!(currentLocale in values)) {
    throw new Error(
      `docusaurus.config.localized.json: key "${key}" is missing a "${currentLocale}" entry`,
    );
  }
  return values[currentLocale];
}

const config: Config = {
  title: 'ArkFlow',
  tagline: getLocalizedConfigValue('tagline'),
  favicon: 'img/favicon.svg',

  // Set the production url of your site here
  url: 'https://arkflow-rs.com',
  // Set the /<baseUrl>/ pathname under which your site is served
  // For GitHub pages deployment, it is often '/<projectName>/'
  baseUrl,

  // GitHub pages deployment config.
  // If you aren't using GitHub pages, you don't need these.
  organizationName: 'arkflow-rs', // Usually your GitHub org/user name.
  projectName: 'arkflow', // Usually your repo name.

  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',

  markdown: {
    mermaid: true,
    hooks: {
      onBrokenMarkdownLinks: 'throw',
    },
  },

  // The landing page carries its own nav/footer and hides the theme chrome
  // (see html[data-af-home] in src/css/custom.css). Mark the root before
  // first paint so the announcement bar never flashes on a cold load, and
  // so the no-JS rendering keeps a single header. The page's React effect
  // owns the attribute afterwards (adds it on route entry, removes it on
  // the way to docs).
  headTags: [
    {
      tagName: 'script',
      attributes: {},
      // No regex literals here: the head-tag serializer strips backslashes
      // from inline scripts, which previously broke the whole IIFE. Plain
      // indexOf/slice keeps the emitted source valid.
      innerHTML: `(function(){try{var p=location.pathname;var i=p.indexOf('/index.html');if(i!==-1){p=p.slice(0,i)+'/';}if(p.charAt(p.length-1)!=='/'){p=p+'/';}var homes=${JSON.stringify(
        homePaths,
      )};if(homes.indexOf(p)!==-1){document.documentElement.setAttribute('data-af-home','true');}}catch(e){}})();`,
    },
  ],

  // Even if you don't use internationalization, you can use this field to set
  // useful metadata like html lang. English is the canonical locale served at
  // the site root; Simplified Chinese is a progressive translation layer under
  // /zh-Hans/ (see docs/DOCUMENTATION.md).
  i18n: {
    defaultLocale,
    locales,
  },

  // Single source of truth for "what is released" is the workspace
  // Cargo.toml (it drives the nav badge and install commands); the Next
  // banner reads it from here so the stated relation can never drift.
  customFields: {
    latestStableVersion: workspaceVersion,
  },

  presets: [
    [
      'classic',
      {
        docs: {
          sidebarPath: './sidebars.ts',
          // The maintained (unversioned) tree is the primary docs served at
          // /docs/; released snapshots hang off /docs/0.5.x etc. and are
          // switched via the version dropdown. Version policy:
          // docs/DOCUMENTATION.md.
          lastVersion: 'current',
          versions: {
            '0.7.x': {label: '0.7.x (preview)'},
            current: {
              label: 'Next',
              // Surfaced by the swizzled DocVersionBanner with an
              // explicit statement of how Next relates to the latest
              // stable release (see customFields.latestStableVersion).
              banner: 'unreleased',
            },
          },
          // Please change this to your repo.
          // Remove this to remove the "edit this page" links.
          editUrl:
            'https://github.com/arkflow-rs/arkflow/tree/main/docs/',
        },
        blog: {
          showReadingTime: true,
          feedOptions: {
            type: ['rss', 'atom'],
            xslt: true,
          },
          // Please change this to your repo.
          // Remove this to remove the "edit this page" links.
          editUrl:
            'https://github.com/arkflow-rs/arkflow/tree/main/docs/',
          // Useful options to enforce blogging best practices
          onInlineTags: 'warn',
          onInlineAuthors: 'warn',
          onUntruncatedBlogPosts: 'ignore',
        },
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],

  themeConfig: {
    // Replace with your project's social card
    image: 'img/arkflow.svg',
    docs: {
      // Desktop sidebar can be collapsed to a rail and reopened (direction D).
      sidebar: {hideable: true},
    },
    navbar: {
      title: 'ArkFlow',
      hideOnScroll: true,
      logo: {
        alt: 'ArkFlow',
        src: 'img/logo.svg',
      },
      items: [
        {
          type: 'docSidebar',
          sidebarId: 'learn',
          position: 'left',
          label: 'Docs',
        },
        {to: '/docs/components', label: 'Components', position: 'left'},
        {to: '/docs/develop/benchmark', label: 'Benchmarks', position: 'left'},
        {to: '/blog', label: 'Blog', position: 'left'},
        {to: '/playground', label: 'Playground', position: 'left'},
        {
          // The semantic ⌘K command palette owns search (SPEC §3.2); the
          // stock search-local modal has no UI affordance anymore.
          type: 'html',
          position: 'right',
          value: `<button type="button" class="af-nav-kbtn" data-af-open-palette aria-label="${getLocalizedConfigValue('navbar.search.label')}"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="m21 21-4.3-4.3"/></svg><span>${getLocalizedConfigValue('navbar.search.text')}</span><kbd>⌘K</kbd></button>`,
        },
        {
          type: 'html',
          position: 'right',
          value: `<span class="af-nav-version">v${workspaceVersion} · Apache-2.0</span>`,
        },
        {
          type: 'localeDropdown',
          position: 'right',
        },
        {
          type: 'docsVersionDropdown',
          position: 'right',
        },
        {
          href: 'https://github.com/arkflow-rs/arkflow',
          position: 'right',
          className: 'header-github-link',
          'aria-label': getLocalizedConfigValue('navbar.github.label'),
        },
        {
          to: '/docs/get-started/quickstart',
          label: 'Get Started',
          position: 'right',
          className: 'af-nav-cta',
        },
      ],
    },
    footer: {
      style: 'dark',
      links: [
        {
          title: 'Learn',
          items: [
            {label: 'Get started', to: '/docs/get-started/install'},
            {label: 'Quickstart', to: '/docs/get-started/quickstart'},
            {label: 'Architecture', to: '/docs/build/architecture'},
            {label: 'Streaming jobs', to: '/docs/build/jobs'},
          ],
        },
        {
          title: 'Build',
          items: [
            {label: 'Components', to: '/docs/components'},
            {label: 'SQL reference', to: '/docs/sql'},
            {label: 'Recipes', to: '/docs/build/recipes'},
            {label: 'Examples', to: '/docs/reference/examples'},
          ],
        },
        {
          title: 'Operate',
          items: [
            {label: 'Kubernetes', to: '/docs/operate/kubernetes'},
            {label: 'Control plane', to: '/docs/operate/control-plane/overview'},
            {label: 'Web console', to: '/docs/operate/control-plane/console'},
            {label: 'Recovery runbook', to: '/docs/operate/recovery'},
          ],
        },
        {
          title: 'Reference',
          items: [
            {label: 'CLI', to: '/docs/reference/cli'},
            {label: 'HTTP API', to: '/docs/reference/api'},
            {label: 'Configuration', to: '/docs/reference/configuration'},
            {label: 'Compatibility', to: '/docs/reference/compatibility'},
          ],
        },
        {
          title: 'Community',
          items: [
            {label: 'GitHub', href: 'https://github.com/arkflow-rs/arkflow'},
            {label: 'Discord', href: 'https://discord.gg/CwKhzb8pux'},
            {label: 'Blog', to: '/blog'},
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} ArkFlow. Built with Docusaurus.`,
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
      additionalLanguages: ['rust', 'http'],
    },
    mermaid: {
      // 'base' + neutral themeVariables: the stock grey look is banned
      // (SPEC §1.4). Colors are re-mapped per color mode by the
      // .docusaurus-mermaid-container CSS overrides in custom.css using
      // the direction-D tokens; remaining fences that don't map to a
      // <Topology> model degrade to the styled frame + title bar.
      theme: {
        light: 'base',
        dark: 'base',
      },
      // Natural-width diagrams stay legible on phones; custom.css gives
      // .mermaid a horizontal scroll container (landing-page arch-diagram UX).
      options: {
        flowchart: {useMaxWidth: false},
        themeVariables: {
          fontSize: '13px',
          primaryColor: 'transparent',
          primaryBorderColor: '#d4d4d8',
          primaryTextColor: '#27272a',
          lineColor: '#8a8a95',
          secondaryColor: 'transparent',
          tertiaryColor: 'transparent',
        },
      },
    },
  } satisfies Preset.ThemeConfig,
  themes: [
    '@docusaurus/theme-mermaid',
    [
      '@easyops-cn/docusaurus-search-local',
      {
        // Docs + blog are indexed; the landing page stays out.
        indexDocs: true,
        indexBlog: true,
        indexPages: false,
        // Keep the full-text plugin from overwriting the command palette's
        // plain JSON fallback when DecompressionStream is unavailable.
        hashed: 'filename',
        highlightSearchTermsOnTargetPage: true,
        // English + Chinese tokenization; each locale build gets its own
        // index over its rendered content.
        language: ['en', 'zh'],
        // ⌘K / Ctrl+K opens (focuses) the search input, matching the ⌘K
        // affordances in the unified nav. On the landing page the theme
        // navbar is hidden; src/theme/Root.tsx carries the hotkey there
        // over to /docs and focuses the input on arrival.
        // The command palette owns ⌘K; the stock input (and its shortcut)
        // has no remaining UI affordance.
        searchBarShortcut: false,
      },
    ],
  ],
  plugins: [
    // Legacy routes live as build-time client redirects (meta-refresh HTML),
    // not as in-tree stub pages: the stub pages used to be indexed by
    // docusaurus-search-local and polluted results (e.g. searching `wal`
    // surfaced "Wal has moved" above the real page). The `from` values are
    // the served routes of the removed stub files.
    [
      '@docusaurus/plugin-client-redirects',
      {
        redirects: [
          {from: '/docs/operate', to: '/docs/operate/overview'},
          {from: '/docs/start-here', to: '/docs/'},
          {from: '/docs/configuration/top-level', to: '/docs/reference/configuration'},
          {from: '/docs/configuration/ide-schema', to: '/docs/reference/ide-schema'},
          {from: '/docs/deploy/k8s-deployment', to: '/docs/operate/kubernetes'},
          {from: '/docs/cases/telemetry-windows', to: '/docs/build/recipes/case-telemetry-windows'},
          {from: '/docs/cases/order-stream-sql', to: '/docs/build/recipes/case-order-stream-sql'},
          {from: '/docs/cases/webhook-durable', to: '/docs/build/recipes/case-webhook-durable'},
          {from: '/docs/how-to/http-ingestion', to: '/docs/build/recipes/http-ingestion'},
          {from: '/docs/how-to/control-plane-rollout', to: '/docs/operate/rollout'},
          {from: '/docs/how-to/windowed-aggregation', to: '/docs/build/recipes/windowed-aggregation'},
          {from: '/docs/how-to/kafka-to-sql', to: '/docs/build/recipes/kafka-to-sql'},
          {from: '/docs/how-to/cdc-debezium', to: '/docs/build/recipes/cdc-debezium'},
          {from: '/docs/getting-started/install', to: '/docs/get-started/install'},
          {from: '/docs/getting-started/quickstart', to: '/docs/get-started/quickstart'},
          {from: '/docs/concepts/wal-optimization', to: '/docs/build/wal'},
          {from: '/docs/concepts/distributed-jobs', to: '/docs/build/distributed-jobs'},
          {from: '/docs/concepts/metadata', to: '/docs/build/metadata'},
          {from: '/docs/concepts/exactly-once', to: '/docs/build/exactly-once'},
          {from: '/docs/concepts/delivery-semantics', to: '/docs/build/delivery-semantics'},
          {from: '/docs/concepts/backpressure-ordering', to: '/docs/build/backpressure'},
          {from: '/docs/concepts/architecture', to: '/docs/build/architecture'},
          {from: '/docs/control-plane/overview', to: '/docs/operate/control-plane/overview'},
          {from: '/docs/control-plane/deploy', to: '/docs/operate/control-plane/deploy'},
          {from: '/docs/control-plane/reconciliation-rollout', to: '/docs/operate/control-plane/reconciliation'},
          {from: '/docs/control-plane/http-api-v1', to: '/docs/reference/api'},
          {from: '/docs/control-plane/operations', to: '/docs/operate/control-plane/operations'},
          {from: '/docs/streaming-jobs', to: '/docs/build/jobs'},
          {from: '/docs/build-pipelines', to: '/docs/build/streams'},
          {from: '/docs/sdk/python-sdk', to: '/docs/sdk/python/overview'},
          {from: '/docs/tutorials/durable-pipeline', to: '/docs/get-started/durable-pipeline'},
          // S1 concept-page merges (Diátaxis): the concepts/ duplicates were
          // folded into their build/ canonical pages; the old URLs redirect.
          {from: '/docs/concepts/backpressure-and-buffering', to: '/docs/build/backpressure'},
          {from: '/docs/concepts/delivery-and-durability', to: '/docs/build/delivery-semantics'},
          {from: '/docs/concepts/distributed-execution', to: '/docs/build/distributed-jobs'},
        ],
        // A6: the one legacy blog post used a raw filename slug
        // (ArkFlow+Python-Easy-Real-time-AI); keep the dated URL alive.
        createRedirects: (existingPath: string) => {
          if (existingPath === '/blog/arkflow-python-easy-real-time-ai') {
            return ['/blog/2025/06/14/ArkFlow+Python-Easy-Real-time-AI'];
          }
          return undefined;
        },
      },
    ],
    function disableIncompatibleWebpackBar() {
      return {
        name: 'disable-incompatible-webpackbar',
        configureWebpack(config: any) {
          return {
            mergeStrategy: {plugins: 'replace'},
            plugins: config.plugins?.filter(
              (plugin) =>
                (plugin as {constructor?: {name?: string}})?.constructor?.name !==
                'WebpackBarPlugin',
            ),
          };
        },
      };
    },
  ],
};

export default config;

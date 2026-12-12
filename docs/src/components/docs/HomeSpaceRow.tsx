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
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {translate} from '@docusaurus/Translate';

import {SPACES} from './spaces';

// Docs Home second screen (SPEC §3.1): the five space entry pills (same
// capsules as the L2 segmented bar, with lucide icons) plus the quick
// links row (API reference / error codes / CLI cheat sheet / compatibility
// matrix). Rendered from the docs home index.md via MDXComponents.

const QUICK_LINKS = [
  {
    href: '/docs/reference/api',
    id: 'af.docsHome.quickApi',
    message: 'HTTP API reference',
    description: 'Quick link to the HTTP API reference',
  },
  {
    href: '/docs/reference/error-codes',
    id: 'af.docsHome.quickErrors',
    message: 'Error codes',
    description: 'Quick link to the error code table',
  },
  {
    href: '/docs/reference/cli',
    id: 'af.docsHome.quickCli',
    message: 'CLI cheat sheet',
    description: 'Quick link to the CLI cheat sheet',
  },
  {
    href: '/docs/reference/compatibility',
    id: 'af.docsHome.quickCompat',
    message: 'Compatibility matrix',
    description: 'Quick link to the compatibility matrix',
  },
];

export default function HomeSpaceRow(): ReactNode {
  const {i18n} = useDocusaurusContext();
  const prefix = i18n.currentLocale === 'en' ? '' : `/${i18n.currentLocale}`;
  return (
    <div className="af-homespaces">
      <div className="af-homespaces__row">
        {SPACES.map((space) => {
          const Icon = space.icon;
          return (
            <a
              key={space.id}
              className="af-homespaces__pill"
              href={`${prefix}${space.href}`}
              data-testid={`af-homespace-${space.id}`}>
              <Icon size={14} strokeWidth={1.8} aria-hidden="true" />
              {space.label}
            </a>
          );
        })}
      </div>
      <div className="af-homespaces__row af-homespaces__row--quick">
        {QUICK_LINKS.map((link) => (
          <a
            key={link.href}
            className="af-homespaces__quick"
            href={`${prefix}${link.href}`}>
            {translate({id: link.id, message: link.message, description: link.description})}
          </a>
        ))}
      </div>
    </div>
  );
}

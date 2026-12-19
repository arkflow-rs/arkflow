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
import {useDocsSidebar} from '@docusaurus/plugin-content-docs/client';
import {useLocation} from '@docusaurus/router';
import {translate} from '@docusaurus/Translate';
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {Search} from 'lucide-react';
import {openPalette} from './CommandPalette';

import {SPACES, spaceBySidebarId} from './spaces';

// L2 space segmented bar (SPEC §1.2): a 40px sticky strip between the
// global navbar (L1) and the doc shell. The active tab follows the sidebar
// the current doc belongs to, so switching space only swaps the L3 rail and
// the URL segment — L1/L2 never jump. Versioned (frozen) docs keep their
// legacy single sidebar, so the bar is hidden there.

// Static translate ids (one per space) so the zh-parity gate can verify
// each key; kept in sync with the SPACES registry.
function spaceDescription(id: string): string {
  switch (id) {
    case 'learn':
      return translate({
        id: 'docs.space.learn.description',
        message: 'Learn — guides, concepts and task recipes',
        description: 'L2 space bar description for the Learn space',
      });
    case 'components':
      return translate({
        id: 'docs.space.components.description',
        message: 'Components — inputs, processors, outputs and codecs',
        description: 'L2 space bar description for the Components space',
      });
    case 'sql':
      return translate({
        id: 'docs.space.sql.description',
        message: 'SQL — the streaming SQL language reference',
        description: 'L2 space bar description for the SQL space',
      });
    case 'operate':
      return translate({
        id: 'docs.space.operate.description',
        message: 'Operate — deployment, control plane and operations',
        description: 'L2 space bar description for the Operate space',
      });
    default:
      return translate({
        id: 'docs.space.reference.description',
        message: 'API & CLI — interface references and extension development',
        description: 'L2 space bar description for the API & CLI space',
      });
  }
}

function isVersionedDocsPath(pathname: string): boolean {
  // Versioned routes look like /docs/0.7.x/... (optionally locale-prefixed).
  return /\/docs\/\d/.test(pathname);
}

export default function SpaceBar(): ReactNode {
  const sidebar = useDocsSidebar();
  const zh = useDocusaurusContext().i18n.currentLocale === 'zh-Hans';
  const {pathname} = useLocation();
  const active = spaceBySidebarId(sidebar?.name);

  if (isVersionedDocsPath(pathname)) {
    return null;
  }

  return (
    <nav className="af-spacebar" aria-label={zh ? '文档分区' : 'Documentation spaces'}>
      <div className="af-spacebar__tabs">
        {SPACES.map((space) => {
          const isActive = active?.id === space.id;
          return (
            <Link
              key={space.id}
              to={space.href}
              data-testid={`af-space-${space.id}`}
              className={clsx('af-spacebar__tab', isActive && 'af-spacebar__tab--active')}
              aria-current={isActive ? 'page' : undefined}>
              {space.label()}
            </Link>
          );
        })}
      </div>
      {active && (
        <span className="af-spacebar__hint">{spaceDescription(active.id)}</span>
      )}
      <button type="button" className="af-spacebar__search" onClick={openPalette}
        aria-haspopup="dialog" aria-label={zh ? '搜索文档' : 'Search documentation'}>
        <Search size={19} aria-hidden="true" />
      </button>
    </nav>
  );
}

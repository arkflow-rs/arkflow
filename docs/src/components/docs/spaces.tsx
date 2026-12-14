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

import type {ComponentType} from 'react';
import {translate} from '@docusaurus/Translate';
import {
  BookOpen,
  Boxes,
  Database,
  ServerCog,
  TerminalSquare,
} from 'lucide-react';

// The five documentation spaces (SPEC §1.2). The L2 segmented bar renders
// one tab per space; the L3 rail renders the subtree of the active space
// only. `sidebarId` must match a top-level key in docs/sidebars.ts — the
// active tab is derived from the sidebar the current doc belongs to, so
// L1/L2 stay put while only L3 + the URL segment change.

export interface DocSpace {
  /** Registry id, also used as the L2 test id. */
  id: string;
  /** Top-level key in sidebars.ts. */
  sidebarId: string;
  /** Route of the space home (the tab target). */
  href: string;
  /** Shared by the space bar, reference links and search filters. */
  label: () => string;
  icon: ComponentType<{size?: number | string; strokeWidth?: number}>;
}

export const SPACES: DocSpace[] = [
  {
    id: 'learn',
    sidebarId: 'learn',
    href: '/docs/',
    label: () => translate({id: 'af.palette.chip.learn', message: 'Learn', description: 'Command palette chip: Learn space'}),
    icon: BookOpen,
  },
  {
    id: 'components',
    sidebarId: 'components',
    href: '/docs/components',
    label: () => translate({id: 'af.palette.chip.components', message: 'Components', description: 'Command palette chip: Components space'}),
    icon: Boxes,
  },
  {
    id: 'sql',
    sidebarId: 'sql',
    href: '/docs/sql',
    label: () => translate({id: 'af.palette.chip.sql', message: 'SQL', description: 'Command palette chip: SQL space'}),
    icon: Database,
  },
  {
    id: 'operate',
    sidebarId: 'operate',
    href: '/docs/operate/overview',
    label: () => translate({id: 'af.palette.chip.operate', message: 'Operate', description: 'Command palette chip: Operate space'}),
    icon: ServerCog,
  },
  {
    id: 'reference',
    sidebarId: 'reference',
    href: '/docs/reference/cli',
    label: () => translate({id: 'af.palette.chip.api', message: 'API & CLI', description: 'Command palette chip: API & CLI space'}),
    icon: TerminalSquare,
  },
];

export function spaceBySidebarId(sidebarId: string | undefined): DocSpace | undefined {
  return SPACES.find((space) => space.sidebarId === sidebarId);
}

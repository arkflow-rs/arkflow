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

import type {ComponentProps, MouseEvent, ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import clsx from 'clsx';
import {ChevronDown, ListTree} from 'lucide-react';
import TOCItems from '@theme-original/TOCItems';
import './reading.css';

function followHeading(event: MouseEvent<HTMLDetailsElement>) {
  if (
    event.defaultPrevented ||
    event.button !== 0 ||
    event.metaKey ||
    event.ctrlKey ||
    event.shiftKey ||
    event.altKey
  ) {
    return;
  }
  const target = event.target;
  const link = target instanceof Element ? target.closest('a[href^="#"]') : null;
  const hash = link?.getAttribute('href');
  if (!hash || hash === '#') return;
  let id = hash.slice(1);
  try {
    id = decodeURIComponent(id);
  } catch {
    // An explicit id may contain a literal percent character.
  }
  const heading = document.getElementById(id) ?? document.getElementById(hash.slice(1));
  if (!heading) return;
  // Collapse before the browser follows the native fragment. Leave history and
  // scrolling to the browser; move keyboard focus out of the closed outline.
  event.currentTarget.open = false;
  requestAnimationFrame(() => {
    if (!heading.isConnected) return;
    if (!heading.hasAttribute('tabindex')) {
      heading.tabIndex = -1;
      heading.addEventListener('blur', () => heading.removeAttribute('tabindex'), {
        once: true,
      });
    }
    heading.focus({preventScroll: true});
  });
}

function outlineLabel() {
  return translate({
    id: 'theme.TOCCollapsible.toggleButtonLabel',
    message: 'On this page',
    description: 'The label used by the button on the collapsible TOC component',
  });
}

export function DesktopOutline({children}: {children: ReactNode}): ReactNode {
  const label = outlineLabel();
  return (
    <nav className="af-reading-outline" aria-label={label}>
      <div className="af-reading-outline__heading" aria-hidden="true">
        <ListTree size={16} />
        <span>{label}</span>
      </div>
      {children}
    </nav>
  );
}

type OutlineProps = Pick<
  ComponentProps<typeof TOCItems>,
  'toc' | 'minHeadingLevel' | 'maxHeadingLevel'
> & {className?: string};

export function MobileOutline({className, ...props}: OutlineProps): ReactNode {
  const label = outlineLabel();
  return (
    <details
      className={clsx('af-reading-disclosure', className)}
      onClick={followHeading}>
      <summary>
        <ListTree size={17} aria-hidden="true" />
        <span>{label}</span>
        <ChevronDown className="af-reading-disclosure__chevron" size={17} aria-hidden="true" />
      </summary>
      <nav aria-label={label}>
        <TOCItems {...props} />
      </nav>
    </details>
  );
}

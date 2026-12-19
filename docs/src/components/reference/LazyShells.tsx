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

import {lazy, useEffect, useRef, useState} from 'react';
import type {ReactNode} from 'react';

// Viewport-gated lazy shells for the two S2-B2 page-level blocks. The
// shells are what MDXComponents registers, so pages without the block
// never download the workbench/explorer chunks (same pattern as
// ConceptScopeTag). `minHeight` reserves space to avoid layout shift.

function makeLazyShell(
  loader: () => Promise<{default: React.ComponentType}>,
  className: string,
  minHeight: number,
) {
  const Inner = lazy(loader);
  return function LazyShell(): ReactNode {
    const [visible, setVisible] = useState(false);
    const hostRef = useRef<HTMLDivElement>(null);
    useEffect(() => {
      if (visible || typeof IntersectionObserver === 'undefined') {
        return undefined;
      }
      const observer = new IntersectionObserver(
        (entries) => {
          if (entries.some((entry) => entry.isIntersecting)) {
            setVisible(true);
            observer.disconnect();
          }
        },
        {rootMargin: '300px'},
      );
      if (hostRef.current) {
        observer.observe(hostRef.current);
      }
      return () => observer.disconnect();
    }, [visible]);
    return (
      <div ref={hostRef} className={className} style={visible ? undefined : {minHeight}} data-state={visible ? 'active' : 'idle'}>
        {visible ? <Inner /> : null}
      </div>
    );
  };
}

export const ApiWorkbenchTag = makeLazyShell(
  () => import('./ApiWorkbench'),
  'af-lazy-apiwb',
  640,
);

export const ComponentExplorerTag = makeLazyShell(
  () => import('./ComponentExplorer'),
  'af-lazy-explorer',
  560,
);

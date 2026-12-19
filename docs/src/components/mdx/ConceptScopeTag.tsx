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
import type {ConceptScopeProps} from './ConceptScope';

// Light registration shell for <ConceptScope> (SPEC §4.3): this file is
// what MDXComponents imports, so pages without a microscope never
// download the scene machinery — it lazy-loads on first viewport entry.

const ConceptScope = lazy(() => import('./ConceptScope'));

export default function ConceptScopeTag(props: ConceptScopeProps): ReactNode {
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
      {rootMargin: '200px'},
    );
    if (hostRef.current) {
      observer.observe(hostRef.current);
    }
    return () => observer.disconnect();
  }, [visible]);

  return (
    <div ref={hostRef} data-state={visible ? 'active' : 'idle'}>
      {visible ? (
        <ConceptScope {...props} />
      ) : (
        <div className="af-scope af-scope--pending" aria-hidden="true" />
      )}
    </div>
  );
}

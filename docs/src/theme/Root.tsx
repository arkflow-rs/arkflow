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
import {useEffect} from 'react';

import {consumeFocusSearchFlag, handleSearchHotkey} from '../components/home/openSearch';

/**
 * Site wrapper: owns the ⌘K/Ctrl+K fallback for the landing page (where the
 * theme navbar — and with it the search input — is hidden; see
 * openSearch.ts) and the cross-route focus handoff. On docs pages the
 * search-local plugin's own shortcut handles the key and this does nothing.
 */
export default function Root({children}: {children: ReactNode}): ReactNode {
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      handleSearchHotkey(event);
    };
    document.addEventListener('keydown', onKeyDown);
    consumeFocusSearchFlag();
    return () => document.removeEventListener('keydown', onKeyDown);
  }, []);
  return children;
}

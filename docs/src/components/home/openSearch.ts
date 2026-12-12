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

// ⌘K / search-trigger plumbing shared by the homepage nav button and the
// site-wide hotkey root (src/theme/Root.tsx).
//
// The Docusaurus navbar — and with it the search-local input — is hidden on
// the landing page, so pressing ⌘K there cannot focus anything. The intent
// is carried across the route change with a sessionStorage flag; Root
// consumes it on the docs page and focuses the (now visible) input. On docs
// pages the search-local plugin's own shortcut focuses the input directly
// and this module stays out of the way.

const FLAG = 'afFocusSearch';

export function searchInputVisible(): boolean {
  const input = document.querySelector<HTMLInputElement>('input.navbar__search-input');
  return input !== null && input.offsetParent !== null;
}

export function focusSearchInput(): void {
  const input = document.querySelector<HTMLInputElement>('input.navbar__search-input');
  input?.focus();
}

/** Navigate to the docs and focus the search input on arrival. */
export function openSearchFromHome(): void {
  try {
    sessionStorage.setItem(FLAG, '1');
  } catch {
    // Storage unavailable (private mode) — navigation still happens.
  }
  window.location.assign('/docs/');
}

/** Site-wide ⌘K handler: defer to the plugin input when visible. */
export function handleSearchHotkey(event: KeyboardEvent): void {
  if (!(event.metaKey || event.ctrlKey) || event.altKey || event.shiftKey) return;
  if (event.key.toLowerCase() !== 'k') return;
  if (searchInputVisible()) return; // the plugin's own shortcut focuses it
  event.preventDefault();
  openSearchFromHome();
}

/** Consume the cross-route flag once a search input is on screen. */
export function consumeFocusSearchFlag(): void {
  let flagged = false;
  try {
    flagged = sessionStorage.getItem(FLAG) === '1';
    if (flagged) sessionStorage.removeItem(FLAG);
  } catch {
    flagged = false;
  }
  if (!flagged) return;
  // The navbar renders after hydration; retry briefly before giving up.
  let attempts = 0;
  const tryFocus = () => {
    if (searchInputVisible()) {
      focusSearchInput();
      return;
    }
    if (attempts++ < 20) window.setTimeout(tryFocus, 100);
  };
  tryFocus();
}

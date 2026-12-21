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

// Playground config <-> URL hash contract (SPEC §4.1 fullscreen form):
// `#config=` + base64url(UTF-8 yaml). Shared by the /playground page
// (encode + decode) and the CodeGroup `Try in Playground` action (encode).

export function encodeConfigHash(yaml: string): string {
  const bytes = new TextEncoder().encode(yaml);
  let binary = '';
  for (const byte of bytes) {
    binary += String.fromCharCode(byte);
  }
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export function decodeConfigHash(hash: string): string | null {
  const match = /(?:^|&)config=([^&]*)/.exec(hash.replace(/^#/, ''));
  if (!match || /[^A-Za-z0-9_-]/.test(match[1])) {
    return null;
  }
  try {
    const base64 = match[1].replace(/-/g, '+').replace(/_/g, '/');
    const binary = atob(base64 + '='.repeat((4 - (base64.length % 4)) % 4));
    const bytes = Uint8Array.from(binary, (char) => char.charCodeAt(0));
    return new TextDecoder('utf-8', {fatal: true}).decode(bytes);
  } catch {
    return null;
  }
}

/** Config to load for an external hash change, or null to leave the editor alone. */
export function resolveConfigNavigation(oldHash: string, newHash: string, defaultConfig: string): string | null {
  const shared = decodeConfigHash(newHash);
  if (shared !== null) return shared;
  // Returning from a shared config to the plain page must match a reload.
  // Moving to ordinary anchors (e.g. Skip to main content) is not a reset.
  if (newHash === '' && decodeConfigHash(oldHash) !== null) return defaultConfig;
  return null;
}

/** URL (including hash) of the fullscreen Playground for a given config. */
export function playgroundUrl(baseUrl: string, yaml: string): string {
  return `${baseUrl}playground#config=${encodeConfigHash(yaml)}`;
}

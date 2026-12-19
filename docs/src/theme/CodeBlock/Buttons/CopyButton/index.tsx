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
import {useCallback, useEffect, useRef, useState} from 'react';
import clsx from 'clsx';
import {translate} from '@docusaurus/Translate';
import {useCodeBlockContext} from '@docusaurus/theme-common/internal';
import Button from '@theme/CodeBlock/Buttons/Button';
import IconCopy from '@theme/Icon/Copy';
import IconSuccess from '@theme/Icon/Success';
import styles from './styles.module.css';

// Replacement swizzle of the code-block CopyButton. The built-in one flips
// to a success icon inside the clipboard promise's `.then`, so a denied
// clipboard (kiosk browsers, HTTP origins, hardened profiles) fails
// silently — the auditor's "button never changes" finding. This version
// keeps the homepage CopyButton semantics (C2): the legacy execCommand
// fallback, a 2s success window, and an explicit failure state on the
// button itself.

async function writeClipboard(text: string): Promise<boolean> {
  if (typeof navigator !== 'undefined' && navigator.clipboard) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // Fall through to the legacy path (e.g. permission denied).
    }
  }
  return legacyCopy(text);
}

function legacyCopy(text: string): boolean {
  try {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.top = '-9999px';
    textarea.style.opacity = '0';
    document.body.appendChild(textarea);
    textarea.select();
    const ok = document.execCommand('copy');
    textarea.remove();
    return ok;
  } catch {
    return false;
  }
}

const SUCCESS_MS = 2000;

export default function CopyButton({className}: {className?: string}): ReactNode {
  const {
    metadata: {code},
  } = useCodeBlockContext();
  const [state, setState] = useState<'idle' | 'copied' | 'failed'>('idle');
  const timeout = useRef<ReturnType<typeof setTimeout>>(undefined);
  useEffect(() => () => clearTimeout(timeout.current), []);

  const copyCode = useCallback(() => {
    writeClipboard(code).then((ok) => {
      setState(ok ? 'copied' : 'failed');
      clearTimeout(timeout.current);
      if (ok) {
        timeout.current = setTimeout(() => setState('idle'), SUCCESS_MS);
      }
    });
  }, [code]);

  const ariaLabel =
    state === 'copied'
      ? translate({
          id: 'theme.CodeBlock.copied',
          message: 'Copied',
          description: 'The copied button label on code blocks',
        })
      : translate({
          id: 'theme.CodeBlock.copyButtonAriaLabel',
          message: 'Copy code to clipboard',
          description: 'The ARIA label for copy code blocks button',
        });

  return (
    <Button
      aria-label={
        state === 'failed'
          ? translate({
              id: 'theme.CodeBlock.copyFailed',
              message: 'Copy failed — select the text and copy it manually',
              description:
                'ARIA label when the code-block copy button could not copy',
            })
          : ariaLabel
      }
      title={translate({
        id: 'theme.CodeBlock.copy',
        message: 'Copy',
        description: 'The copy button label on code blocks',
      })}
      data-copy-state={state}
      className={clsx(
        className,
        styles.copyButton,
        state === 'copied' && styles.copyButtonCopied,
        state === 'failed' && styles.copyButtonFailed,
      )}
      onClick={copyCode}>
      <span className={styles.copyButtonIcons} aria-hidden="true">
        <IconCopy className={styles.copyButtonIcon} />
        <IconSuccess className={styles.copyButtonSuccessIcon} />
        {state === 'failed' && (
          <span className={styles.copyButtonFailedMark} aria-hidden="true">
            !
          </span>
        )}
      </span>
    </Button>
  );
}

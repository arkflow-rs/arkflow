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
import {useEffect, useRef, useState} from 'react';
import {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {IconCheck, IconCopy} from './icons';
import styles from './home.module.css';

const COPY_FAILED = translate({
  id: 'home.copy.failed',
  message: 'Copy failed — select the text and copy it manually.',
  description: 'Receipt shown when copying to the clipboard fails',
});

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
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.top = '-9999px';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    const ok = document.execCommand('copy');
    ta.remove();
    return ok;
  } catch {
    return false;
  }
}

/**
 * Copy-to-clipboard button with a check-mark receipt state. On success the
 * parent's receipt element (see useReceipt) shows the exact copied payload;
 * the button itself flips to a check mark for 2 seconds.
 */
export function CopyButton({
  text,
  onCopied,
  onFailed,
  ariaLabel,
  label,
  copiedLabel,
  className,
}: {
  text: string;
  onCopied?: () => void;
  onFailed?: () => void;
  ariaLabel: string;
  label?: string;
  copiedLabel?: string;
  className?: string;
}): ReactNode {
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined);
  useEffect(() => () => clearTimeout(timer.current), []);

  const handleCopy = () => {
    writeClipboard(text).then((ok) => {
      if (ok) {
        setCopied(true);
        onCopied?.();
        clearTimeout(timer.current);
        timer.current = setTimeout(() => setCopied(false), 2000);
      } else {
        onFailed?.();
      }
    });
  };

  return (
    <button
      type="button"
      className={clsx(styles.copyBtn, copied && styles.copyBtnCopied, className)}
      aria-label={ariaLabel}
      onClick={handleCopy}>
      <IconCopy className={styles.iconCopy} />
      <IconCheck className={styles.iconCheck} />
      {label && <span role="status">{copied ? copiedLabel ?? label : label}</span>}
    </button>
  );
}

/** Receipt line state: exact copied text, auto-clears on failure timeout. */
export function useReceipt(): {
  receipt: string;
  show: (text: string) => void;
} {
  const [receipt, setReceipt] = useState('');
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined);
  useEffect(() => () => clearTimeout(timer.current), []);
  return {
    receipt,
    show: (text) => {
      setReceipt(text);
      clearTimeout(timer.current);
      timer.current = setTimeout(() => setReceipt(''), 2000);
    },
  };
}

export function ReceiptLine({
  receipt,
  className,
  id,
}: {
  receipt: string;
  className?: string;
  id?: string;
}): ReactNode {
  return (
    <p
      id={id}
      role="status"
      aria-live="polite"
      className={clsx(styles.receipt, receipt && styles.receiptVisible, className)}>
      {receipt}
    </p>
  );
}

export {COPY_FAILED};

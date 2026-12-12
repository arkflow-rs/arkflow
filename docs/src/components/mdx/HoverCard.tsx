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

import {lazy, Suspense, useCallback, useEffect, useRef, useState} from 'react';
import type {ReactNode} from 'react';

import {hoverCardEntry, type HoverCardEntry} from '@site/src/data/hovercards';

// Trigger for the inline hover card (SPEC §2.5). Registered site-wide as
// <HoverCard k="..."> via MDXComponents; children override the label.
// Hover intent: 150ms open / 100ms close; keyboard: Enter/Space opens,
// Esc closes with focus returned to the trigger; touch: tap toggles,
// tap-outside closes. The 320px card is a separate lazy chunk so plain
// reading pages do not carry it (SPEC §5.6).

const HoverCardContent = lazy(() => import('./HoverCardContent'));

const OPEN_DELAY_MS = 150;
const CLOSE_DELAY_MS = 100;

export interface HoverCardProps {
  /** Vocabulary key from src/data/hovercards.ts. */
  k: string;
  /** Optional custom trigger label (defaults to the entry term). */
  children?: ReactNode;
}

export default function HoverCard({k, children}: HoverCardProps): ReactNode {
  const [open, setOpen] = useState(false);
  const [triggerRect, setTriggerRect] = useState<DOMRect | null>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const timer = useRef<ReturnType<typeof setTimeout>>(undefined);
  useEffect(() => () => clearTimeout(timer.current), []);
  const entry = hoverCardEntry(k, navigatorLanguage());

  const clearTimer = () => {
    clearTimeout(timer.current);
    timer.current = undefined;
  };
  const openCard = useCallback(() => {
    clearTimer();
    const rect = triggerRef.current?.getBoundingClientRect();
    if (rect) {
      setTriggerRect(rect);
      setOpen(true);
    }
  }, []);
  const scheduleOpen = useCallback(() => {
    clearTimer();
    timer.current = setTimeout(openCard, OPEN_DELAY_MS);
  }, [openCard]);
  const closeCard = useCallback(() => {
    clearTimer();
    setOpen(false);
  }, []);
  const scheduleClose = useCallback(() => {
    clearTimer();
    timer.current = setTimeout(closeCard, CLOSE_DELAY_MS);
  }, [closeCard]);

  // Tap-outside closes (pointer events cover touch + mouse).
  useEffect(() => {
    if (!open) {
      return undefined;
    }
    const onPointerDown = (e: PointerEvent) => {
      const target = e.target as Node;
      if (
        !triggerRef.current?.contains(target) &&
        !cardContains(target)
      ) {
        closeCard();
      }
    };
    document.addEventListener('pointerdown', onPointerDown);
    return () => document.removeEventListener('pointerdown', onPointerDown);
  }, [open, closeCard]);

  const label = children ?? entry?.term ?? k;

  return (
    <>
      <button
        ref={triggerRef}
        type="button"
        className="af-hovercard-trigger"
        data-open={String(open)}
        aria-expanded={open}
        onMouseEnter={scheduleOpen}
        onMouseLeave={scheduleClose}
        onFocus={openCard}
        onBlur={scheduleClose}
        onClick={(e) => {
          e.preventDefault();
          clearTimer();
          setOpen((value) => !value);
        }}>
        {label}
      </button>
      {open && entry && triggerRect && (
        <Suspense fallback={null}>
          <HoverCardContent
            entry={entry}
            triggerRect={triggerRect}
            onClose={() => {
              closeCard();
              triggerRef.current?.focus();
            }}
          />
        </Suspense>
      )}
    </>
  );
}

// The portal mounts into document.body, so containment checks walk the
// real DOM rather than the React tree.
function cardContains(target: Node): boolean {
  return Boolean(document.querySelector('.af-hovercard')?.contains(target));
}

function navigatorLanguage(): string {
  // The site locale is what matters here; the hover-card entries only
  // distinguish the two shipped locales. Read from the html lang so the
  // trigger stays independent of any provider.
  if (typeof document === 'undefined') {
    return 'en';
  }
  return document.documentElement.lang ?? 'en';
}

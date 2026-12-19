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

import {useEffect, useRef, useState} from 'react';
import type {ReactNode} from 'react';
import {createPortal} from 'react-dom';
import {translate} from '@docusaurus/Translate';
import {ArrowRight} from 'lucide-react';

import type {HoverCardEntry} from '@site/src/data/hovercards';

// Card body for <HoverCard> (SPEC §2.5) — lazily imported by the trigger
// on first open, so reading pages do not pay for it upfront. Portaled to
// <body>, z-70, 320px; flips inside a 16px viewport margin (vertical
// first, then horizontal); Esc closes and returns focus to the trigger.

const VIEWPORT_MARGIN = 16;
const WIDTH = 320;

export default function HoverCardContent({
  entry,
  triggerRect,
  onClose,
}: {
  entry: HoverCardEntry;
  triggerRect: DOMRect;
  onClose: () => void;
}): ReactNode {
  const cardRef = useRef<HTMLDivElement>(null);
  const [pos, setPos] = useState<{top: number; left: number}>(() => ({
    top: triggerRect.bottom + 8,
    left: triggerRect.left,
  }));

  useEffect(() => {
    const el = cardRef.current;
    if (!el) {
      return;
    }
    const height = el.offsetHeight;
    const vh = window.innerHeight;
    const vw = document.documentElement.clientWidth;
    let top = triggerRect.bottom + 8;
    if (top + height > vh - VIEWPORT_MARGIN) {
      // Vertical flip first (SPEC §2.5).
      top = Math.max(VIEWPORT_MARGIN, triggerRect.top - height - 8);
    }
    let left = triggerRect.left;
    if (left + WIDTH > vw - VIEWPORT_MARGIN) {
      left = vw - VIEWPORT_MARGIN - WIDTH;
    }
    if (left < VIEWPORT_MARGIN) {
      left = VIEWPORT_MARGIN;
    }
    setPos({top, left});
    el.focus({preventScroll: true});
  }, [triggerRect]);

  return createPortal(
    <div
      ref={cardRef}
      className="af-hovercard"
      role="dialog"
      aria-label={entry.term}
      tabIndex={-1}
      style={{top: pos.top, left: pos.left}}
      onKeyDown={(e) => {
        if (e.key === 'Escape') {
          e.stopPropagation();
          onClose();
        }
      }}>
      <div className="af-hovercard__term">{entry.term}</div>
      <div className="af-hovercard__def">{entry.def}</div>
      {entry.snippet && (
        <pre className="af-hovercard__snippet">
          <code>{entry.snippet}</code>
        </pre>
      )}
      {entry.link && (
        <a className="af-hovercard__link" href={entry.link} onClick={onClose}>
          {translate({
            id: 'af.hovercard.viewReference',
            message: 'View reference →',
            description: 'Deep-link label inside a hover card',
          })}
          <ArrowRight size={12} strokeWidth={1.8} aria-hidden="true" />
        </a>
      )}
    </div>,
    document.body,
  );
}

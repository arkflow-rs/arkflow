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

import type {CSSProperties, ReactNode} from 'react';
import {useEffect, useRef} from 'react';
import styles from './home.module.css';

const REDUCED_MOTION_QUERY = '(prefers-reduced-motion: reduce)';

function prefersReducedMotion(): boolean {
  return (
    typeof window !== 'undefined' &&
    window.matchMedia(REDUCED_MOTION_QUERY).matches
  );
}

/**
 * Scroll reveal, once: content starts visible (SSR/no-JS safe), JS arms it
 * below the fold and fades it in (translateY only) on first intersection.
 * The cascade delay rides the `--d` custom property.
 */
export function useReveal<T extends HTMLElement>() {
  const ref = useRef<T>(null);
  useEffect(() => {
    const el = ref.current;
    if (!el || prefersReducedMotion()) return;
    if (typeof IntersectionObserver === 'undefined') return;
    // Construct the observer FIRST: adding the hidden class before a
    // throwing constructor (missing API in an old webview) left the
    // section at opacity zero forever.
    let observer: IntersectionObserver;
    // A healthy observer reports the initial state immediately, even
    // when not intersecting. If it never calls back (broken webview),
    // never leave the content invisible.
    let gotCallback = false;
    try {
      observer = new IntersectionObserver(
        (entries) => {
          gotCallback = true;
          for (const entry of entries) {
            if (entry.isIntersecting) {
              el.classList.add(styles.revealVisible);
              observer.disconnect();
            }
          }
        },
        {threshold: 0.12, rootMargin: '0px 0px -6% 0px'},
      );
    } catch {
      return;
    }
    el.classList.add(styles.revealPending);
    observer.observe(el);
    const failsafe = setTimeout(() => {
      if (!gotCallback) {
        observer.disconnect();
        el.classList.add(styles.revealVisible);
      }
    }, 1500);
    return () => {
      clearTimeout(failsafe);
      observer.disconnect();
    };
  }, []);
  return ref;
}

export function Reveal({
  className,
  delayMs,
  style,
  children,
}: {
  className?: string;
  delayMs?: number;
  style?: CSSProperties;
  children: ReactNode;
}): ReactNode {
  const ref = useReveal<HTMLDivElement>();
  const finalStyle: CSSProperties | undefined =
    delayMs === undefined
      ? style
      : ({...style, '--d': `${delayMs}ms`} as CSSProperties);
  return (
    <div ref={ref} style={finalStyle} className={className}>
      {children}
    </div>
  );
}

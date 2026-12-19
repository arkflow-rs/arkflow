import type {ReactNode} from 'react';
import {useEffect} from 'react';

import CommandPalette, {openPalette} from '../components/docs/CommandPalette';

/**
 * Site wrapper: mounts the semantic ⌘K command palette (SPEC §3.2) on
 * every route — the landing included. The palette owns the ⌘K hotkey;
 * static chrome (the navbar ⌘K button) opens it through the delegated
 * data-af-open-palette click.
 */
export default function Root({children}: {children: ReactNode}): ReactNode {
  useEffect(() => {
    const onClick = (event: MouseEvent) => {
      const target = event.target as HTMLElement;
      if (target.closest('[data-af-open-palette]')) {
        event.preventDefault();
        openPalette();
      }
    };
    document.addEventListener('click', onClick);
    return () => document.removeEventListener('click', onClick);
  }, []);

  // D6: the navbar hides on scroll (translate3d off-screen), but the L2
  // space bar keeps sticking at navbar height — a transparent band shows
  // scrolling content above it. The theme signals "hidden" with a CSS
  // modules hash class we cannot target, so watch the navbar's actual
  // geometry instead: once it leaves the viewport, the space bar docks to
  // the top edge (html[data-af-navbar-hidden], consumed in custom.css).
  useEffect(() => {
    const navbar = document.querySelector('.navbar');
    if (!navbar || typeof IntersectionObserver === 'undefined') {
      return undefined;
    }
    const observer = new IntersectionObserver(
      ([entry]) => {
        document.documentElement.dataset.afNavbarHidden = entry.isIntersecting
          ? 'false'
          : 'true';
      },
      {threshold: 0.6},
    );
    observer.observe(navbar);
    return () => {
      observer.disconnect();
      delete document.documentElement.dataset.afNavbarHidden;
    };
  }, []);

  return (
    <>
      <CommandPalette />
      {children}
    </>
  );
}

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
  return (
    <>
      <CommandPalette />
      {children}
    </>
  );
}

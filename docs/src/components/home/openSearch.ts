// Search-trigger plumbing shared by the homepage nav button.
//
// Since S1b the ⌘K surface is the semantic command palette
// (src/components/docs/CommandPalette.tsx), mounted site-wide by the Root
// swizzle — landing included. Buttons open it through a window event; the
// palette itself owns the ⌘K hotkey.

const PALETTE_EVENT = 'af:open-palette';

/** Open the site-wide command palette (no-op before hydration). */
export function openPalette(): void {
  window.dispatchEvent(new CustomEvent(PALETTE_EVENT));
}

export const paletteEventName = PALETTE_EVENT;

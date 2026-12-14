// Small, decorative navigation glyphs. Accessible names live on the controls.
const paths = {
  overview: 'M3 3h7v8H3zM14 3h7v5h-7zM3 15h7v6H3zM14 12h7v9h-7z',
  runtime: 'M2 12h5l3-8 4 16 3-8h5',
  events: 'M5 4h14a1 1 0 0 1 1 1v15H4V5a1 1 0 0 1 1-1ZM8 9h8M8 13h8M8 17h4',
  jobs: 'M4 7h16v13H4zM9 7V4h6v3M4 12h16M10 12v2h4v-2',
  rollouts: 'm3 7 9-4 9 4-9 4zM3 12l9 4 9-4M3 17l9 4 9-4',
  approvals: 'M8 5H5v16h14V5h-3M8 3h8v4H8zM8 14l3 3 5-6',
  configuration: 'M3 6h5m4 0h9M8 4h4v4H8zM3 17h10m4 0h4M13 15h4v4h-4z',
  components: 'm12 2 9 5v10l-9 5-9-5V7zM3 7l9 5 9-5m-9 5v10M7.5 4.5l9 5',
  audit: 'M12 2l8 3v6c0 5-3 8-8 11-5-3-8-6-8-11V5zM8 12l3 3 5-6',
  users: 'M15 21v-2a5 5 0 0 0-5-5H7a5 5 0 0 0-5 5v2M8.5 3a4 4 0 1 0 .01 0M16 4a4 4 0 0 1 0 7M18 14q4 1 4 6',
  settings:
    'm10 2-.7 2.7-2 .9-2.5-1.1-2 3.5 2 2V14l-2 2 2 3.5 2.5-1.1 2 .9L10 22h4l.7-2.7 2-.9 2.5 1.1 2-3.5-2-2v-4l2-2-2-3.5-2.5 1.1-2-.9L14 2zM12 8.5a3.5 3.5 0 1 0 .01 0',
  menu: 'M3 5h18M3 12h18M3 19h18',
  close: 'M5 5l14 14M19 5 5 19',
  plane: 'M9 3h6v6H9zM3 16h6v5H3zM15 16h6v5h-6zM12 9v3.5M6 16v-3.5h12V16',
  node: 'M4 3h16v7H4zM4 14h16v7H4zM7 6.5h2M7 17.5h2',
  chevron: 'm9 5 7 7-7 7',
  down: 'm6 9 6 6 6-6',
  arrow: 'M3 12h17m-7-7 7 7-7 7',
  refresh: 'M20.5 11a8.5 8.5 0 1 0-1.6 6M20.5 5v6h-6',
  theme: 'M12 3a9 9 0 1 0 .01 0M12 3v18',
  language: 'M12 3a9 9 0 1 0 .01 0M3 12h18M12 3q-8 9 0 18M12 3q8 9 0 18',
  lock: 'M5 10h14v11H5zM8 10V7a4 4 0 1 1 8 0v3M12 14v3',
  filter: 'M3 5h18M6 12h12M9 19h6',
  code: 'm8 7-5 5 5 5m8-10 5 5-5 5m-3-13-2 16',
  input: 'M3 12h12m-5-5 5 5-5 5M13 4h7v16h-7',
  output: 'M9 12h12m-5-5 5 5-5 5M11 4H4v16h7',
  processor: 'M3 6h8m5 0h5M3 12h3m5 0h10M3 18h8m5 0h5M11 4h5v4h-5zM6 10h5v4H6zM11 16h5v4h-5z',
  plus: 'M12 4v16M4 12h16',
  history: 'M4 5v6h6M4 11a8 8 0 1 1 2 7m6-11v5l3 2',
  search: 'M10.5 3a7.5 7.5 0 1 0 .01 0M16 16l5 5',
  clock: 'M12 3a9 9 0 1 0 .01 0M12 7v5l3 2',
  alert: 'M12 3a9 9 0 1 0 .01 0M12 7v6M12 17v.1',
  check: 'm5 12 4 4 10-10',
  play: 'm7 4 13 8-13 8z',
  stop: 'M5 5h14v14H5z',
  metrics: 'M4 19V9m6 10V4m6 15v-6m5 6V7',
  offline: 'M4 4l16 16M4 17a4 4 0 0 1 1-7.9M8 6a6 6 0 0 1 10 4 4 4 0 0 1 2 7M4 17h12',
}
export type GlyphName = keyof typeof paths
export function Glyph({ name, size = 17 }: { name: GlyphName; size?: number }) {
  return (
    <svg
      className="glyph"
      width={size}
      height={size}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.75"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden="true"
    >
      <path d={paths[name]} />
    </svg>
  )
}

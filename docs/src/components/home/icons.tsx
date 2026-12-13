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

// Inline icon set for the homepage (stroke icons from the design prototype).
// All are decorative; parent elements carry the accessible names.

import type {ReactNode} from 'react';

type IconProps = {className?: string};

const base = {
  viewBox: '0 0 24 24',
  fill: 'none',
  stroke: 'currentColor',
  strokeLinecap: 'round' as const,
  strokeLinejoin: 'round' as const,
  'aria-hidden': true,
};

export function IconLayers({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <path d="M12 3 3 7.5 12 12l9-4.5L12 3Z" />
      <path d="m3 12.5 9 4.5 9-4.5" />
      <path d="m3 17 9 4.5 9-4.5" />
    </svg>
  );
}

export function IconShield({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <path d="M12 3l7 3v5c0 4.5-3 8-7 10-4-2-7-5.5-7-10V6l7-3Z" />
      <path d="m9 12 2 2 4-4" />
    </svg>
  );
}

export function IconGrid({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <rect x="3" y="3" width="7" height="7" rx="1.5" />
      <rect x="14" y="3" width="7" height="7" rx="1.5" />
      <rect x="3" y="14" width="7" height="7" rx="1.5" />
      <rect x="14" y="14" width="7" height="7" rx="1.5" />
    </svg>
  );
}

export function IconCode({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <path d="m8 9-3 3 3 3" />
      <path d="m16 9 3 3-3 3" />
      <path d="m13 5-2 14" />
    </svg>
  );
}

export function IconHub({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <circle cx="12" cy="5" r="2.5" />
      <circle cx="5" cy="19" r="2.5" />
      <circle cx="19" cy="19" r="2.5" />
      <path d="M12 7.5v4M7 17l3-3M17 17l-3-3" />
    </svg>
  );
}

export function IconArrowRight({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.8} className={className}>
      <path d="M5 12h14M13 6l6 6-6 6" />
    </svg>
  );
}

export function IconSearch({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.7} className={className}>
      <circle cx="11" cy="11" r="7" />
      <path d="m20 20-4-4" />
    </svg>
  );
}

export function IconCopy({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <rect x="9" y="9" width="11" height="11" rx="2" />
      <path d="M15 5H5a2 2 0 0 0-2 2v10" />
    </svg>
  );
}

export function IconCheck({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={2} className={className}>
      <path d="m4 12 5 5L20 6" />
    </svg>
  );
}

export function IconGithub({className}: IconProps): ReactNode {
  return (
    <svg viewBox="0 0 24 24" fill="currentColor" aria-hidden className={className}>
      <path d="M12 .8A11.2 11.2 0 0 0 .8 12a11.2 11.2 0 0 0 7.7 10.6c.6.1.8-.2.8-.5v-2c-3.1.7-3.8-1.3-3.8-1.3-.5-1.3-1.3-1.7-1.3-1.7-1-.7.1-.7.1-.7 1.1.1 1.7 1.2 1.7 1.2 1 1.7 2.6 1.2 3.3.9.1-.7.4-1.2.7-1.5-2.5-.3-5.1-1.2-5.1-5.5 0-1.2.4-2.2 1.1-3-.1-.3-.5-1.4.1-3 0 0 .9-.3 3.1 1.2a10.7 10.7 0 0 1 5.6 0c2.2-1.5 3.1-1.2 3.1-1.2.6 1.6.2 2.7.1 3 .7.8 1.1 1.8 1.1 3 0 4.3-2.6 5.2-5.1 5.5.4.3.8 1 .8 2v3c0 .3.2.6.8.5A11.2 11.2 0 0 0 23.2 12 11.2 11.2 0 0 0 12 .8Z" />
    </svg>
  );
}

// Console-mock sidebar icons (Overview/Streams/Jobs/Connectors/DLQ/Settings).
const SIDEBAR_PATHS: Array<ReactNode> = [
  <>
    <rect x="4" y="4" width="6" height="6" rx="1" />
    <rect x="14" y="4" width="6" height="6" rx="1" />
    <rect x="4" y="14" width="6" height="6" rx="1" />
    <rect x="14" y="14" width="6" height="6" rx="1" />
  </>,
  <path key="streams" d="M3 12h4l2-6 4 12 2-6h6" />,
  <>
    <rect x="4" y="7" width="16" height="13" rx="2" />
    <path d="M9 7V5h6v2" />
  </>,
  <>
    <path d="M9 7V4M15 7V4" />
    <rect x="6" y="7" width="12" height="6" rx="2" />
    <path d="M12 13v4a3 3 0 0 1-3 3H8" />
  </>,
  <>
    <path d="M12 4 3 20h18L12 4Z" />
    <path d="M12 10v4M12 17h.01" />
  </>,
  <path
    key="settings"
    d="M19.4 15a1.7 1.7 0 0 0 .3 1.9l.1.1-2.8 2.8-.1-.1a1.7 1.7 0 0 0-1.9-.3 1.7 1.7 0 0 0-1 1.5V21h-4v-.1a1.7 1.7 0 0 0-1-1.5 1.7 1.7 0 0 0-1.9.3l-.1.1L4.2 17l.1-.1a1.7 1.7 0 0 0 .3-1.9A1.7 1.7 0 0 0 3 14H3v-4h.1a1.7 1.7 0 0 0 1.5-1 1.7 1.7 0 0 0-.3-1.9L4.2 7 7 4.2l.1.1a1.7 1.7 0 0 0 1.9.3A1.7 1.7 0 0 0 10 3.1V3h4v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.9-.3l.1-.1L19.8 7l-.1.1a1.7 1.7 0 0 0-.3 1.9 1.7 1.7 0 0 0 1.5 1H21v4h-.1a1.7 1.7 0 0 0-1.5 1Z"
  />,
];

export function IconSidebarItem({
  index,
  className,
}: {
  index: number;
  className?: string;
}): ReactNode {
  return (
    <svg {...base} strokeWidth={1.5} className={className}>
      {SIDEBAR_PATHS[index]}
    </svg>
  );
}

// Hub spec icons (HA / mTLS / approvals / observability).
export function IconHa({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <path d="M12 3v4M12 17v4M3 12h4M17 12h4" />
      <circle cx="12" cy="12" r="4" />
    </svg>
  );
}

export function IconLock({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <rect x="4" y="10" width="16" height="11" rx="2" />
      <path d="M8 10V7a4 4 0 0 1 8 0v3" />
      <path d="M12 14v3" />
    </svg>
  );
}

export function IconApproval({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <path d="M9 11l3 3 8-8" />
      <path d="M20 12v7a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h9" />
    </svg>
  );
}

export function IconMetrics({className}: IconProps): ReactNode {
  return (
    <svg {...base} strokeWidth={1.6} className={className}>
      <path d="M4 19V5M4 19h16" />
      <path d="M8 15l3-4 3 2 4-6" />
    </svg>
  );
}

// Official ArkFlow logo mark. Geometry and the four-stage blue palette plus
// the Rust orange dot are the official paths from images/logo.svg, verbatim.
export function LogoMark({className, compact = false}: IconProps & {compact?: boolean}): ReactNode {
  return (
    <svg viewBox={compact ? '33 41 91 68' : '0 0 150 150'} aria-hidden className={className}>
      <LogoMarkPaths />
    </svg>
  );
}

/** Reuse the mark inside the diagram’s own SVG coordinate system. */
export function LogoMarkPaths(): ReactNode {
  return (
    <>
      <path
        d="m91.5,112.5q0,-40 -15,-60"
        fill="none"
        stroke="#2563eb"
        strokeLinecap="round"
        strokeWidth={12}
        transform="rotate(-90 84 82.5)"
      />
      <path
        d="m76.5,97.5q0,-40 15,-60"
        fill="none"
        stroke="#3b82f6"
        strokeLinecap="round"
        strokeWidth={12}
        transform="rotate(-90 84 67.5)"
      />
      <path
        d="m104,110q-10,-30 -25,-45"
        fill="none"
        opacity={0.8}
        stroke="#60a5fa"
        strokeLinecap="round"
        strokeWidth={10}
        transform="rotate(-90 91.5 87.5)"
      />
      <path
        d="m79,85q10,-30 25,-45"
        fill="none"
        opacity={0.8}
        stroke="#93c5fd"
        strokeLinecap="round"
        strokeWidth={10}
        transform="rotate(-90 91.5 62.5)"
      />
      <circle cx="44" cy="75" r={7} fill="#ff7f00" transform="rotate(-90 44 75)" />
    </>
  );
}

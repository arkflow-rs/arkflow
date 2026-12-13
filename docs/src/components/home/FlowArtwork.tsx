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

import {memo, type ReactNode} from 'react';
import {LogoMarkPaths} from './icons';
import styles from './landing.module.css';

// Every ribbon interpolates between two cubic Bézier paths. Keep geometry
// deterministic: server and browser produce the same SVG on first paint.
type Ribbon = {
  gradient: string;
  first: number[];
  last: number[];
  count: number;
  opacity: number;
  width: number;
};
const ribbons: Ribbon[] = [
  {
    gradient: 'leftC',
    first: [-30, 237, 181, 78, 236, 142, 380, 189, 480, 222, 521, 201, 673, 190],
    last: [-30, 323, 183, 160, 228, 105, 380, 206, 476, 267, 532, 170, 673, 216],
    count: 14,
    opacity: 0.48,
    width: 0.83,
  },
  {
    gradient: 'rightC',
    first: [760, 181, 988, 168, 971, 281, 1145, 231, 1335, 177, 1370, 77, 1470, 139],
    last: [760, 235, 980, 188, 999, 165, 1145, 211, 1341, 273, 1372, 76, 1470, 65],
    count: 16,
    opacity: 0.43,
    width: 0.8,
  },
  {
    gradient: 'leftB',
    first: [-30, 112, 143, 104, 219, 330, 377, 253, 497, 196, 536, 135, 669, 212],
    last: [-30, 197, 142, 222, 157, 264, 377, 192, 489, 156, 572, 222, 669, 225],
    count: 20,
    opacity: 0.59,
    width: 0.9,
  },
  {
    gradient: 'rightB',
    first: [760, 206, 945, 121, 991, 187, 1110, 236, 1274, 304, 1412, 123, 1470, 145],
    last: [760, 210, 881, 222, 977, 132, 1110, 160, 1290, 197, 1328, 300, 1470, 215],
    count: 20,
    opacity: 0.66,
    width: 0.9,
  },
  {
    gradient: 'leftA',
    first: [-30, 42, 142, 46, 180, 243, 348, 231, 459, 224, 527, 136, 674, 211],
    last: [-30, 163, 140, 81, 192, 109, 348, 185, 460, 239, 529, 179, 674, 216],
    count: 28,
    opacity: 0.79,
    width: 0.89,
  },
  {
    gradient: 'rightA',
    first: [760, 214, 942, 84, 1006, 274, 1165, 198, 1285, 141, 1350, 97, 1470, 125],
    last: [760, 196, 941, 206, 1003, 288, 1165, 253, 1288, 226, 1372, 124, 1470, 93],
    count: 28,
    opacity: 0.75,
    width: 0.9,
  },
];

function StrandGroup({gradient, first, last, count, opacity, width}: Ribbon): ReactNode {
  const stroke = 'url(#afh-' + gradient + ')';
  const center = Math.floor(count / 2);
  return (
    <g stroke={stroke}>
      {Array.from({length: count}, (_, index) => {
        const t = index / (count - 1);
        const bend = Math.sin(t * Math.PI);
        const pts = first.map((value, i) => value * (1 - t) + last[i] * t);
        pts[3] += 10 * bend;
        pts[5] -= 13 * bend;
        pts[9] += 22 * bend;
        pts[11] -= 11 * bend;
        const coords = pts.map((value) => +value.toFixed(1));
        const d = 'M' + coords.slice(0, 2).join(' ') + ' C' + coords.slice(2).join(' ');
        const edge = index === 0 || index === count - 1;
        const pulse = index === 1 || index === center - 1 || index === count - 2;
        return (
          <g key={index}>
            {index === center && (
              <path d={d} strokeWidth="35" opacity=".18" filter="url(#afh-blur32)" />
            )}
            <path
              d={d}
              strokeWidth={edge ? width * 1.5 : width}
              opacity={(edge ? opacity * 1.2 : opacity * (0.44 + 0.56 * bend)).toFixed(2)}
            />
            {pulse && (
              <path
                d={d}
                pathLength={1000}
                className={styles.pulse}
                style={{
                  animationDuration: 5 + ((count + index) % 7) / 5 + 's',
                  animationDelay: -(index + (count % 9)) * 0.39 + 's',
                }}
                stroke={gradient.startsWith('left') ? '#267eff' : '#7641ff'}
                opacity=".88"
                strokeLinecap="round"
                strokeWidth="2.9"
                strokeDasharray="10 990"
              />
            )}
          </g>
        );
      })}
    </g>
  );
}

const packets = [
  [69, 110, 0.74],
  [137, 215, 1.06],
  [245, 112, 0.66],
  [296, 263, 1.05],
  [372, 175, 0.56],
  [426, 225, 0.82],
  [494, 148, 0.66],
  [556, 228, 0.5],
  [881, 151, 0.59],
  [932, 229, 0.72],
  [997, 167, 0.78],
  [1092, 272, 1.03],
  [1158, 186, 0.63],
  [1272, 239, 0.66],
  [1336, 136, 1.15],
  [1402, 187, 0.73],
];
const crosses = [
  [83, 76],
  [250, 316],
  [474, 74],
  [966, 74],
  [1190, 316],
  [1357, 76],
  [410, 258],
  [1030, 258],
];

function Plate({level}: {level: number}): ReactNode {
  const edge = level === 0 || level === 3;
  const face = level === 3 ? 'apex' : level === 0 ? 'bottomGlass' : 'slate';
  return (
    <g transform={'translate(0 ' + (239 - 32 * level) + ')'} opacity={level === 0 ? 0.83 : 1}>
      <use
        href="#afh-wall"
        fill={edge ? 'url(#afh-ice)' : 'url(#afh-rock)'}
        stroke="#becafa"
        strokeWidth=".4"
      />
      <use href="#afh-edge" y="12" stroke="url(#afh-rim)" opacity=".8" />
      {!edge &&
        Array.from({length: 32}, (_, i) => {
          const x = -104 + 2.65 * i;
          return (
            <path
              key={i}
              d={'M' + x.toFixed(1) + ' ' + (66.8 + x * 0.52).toFixed(1) + 'v6'}
              stroke="#e7eeff"
              opacity=".57"
              strokeWidth=".86"
            />
          );
        })}
      {!edge &&
        [73, 79, 85, 91, 97, 103].map((x) => (
          <circle
            key={x}
            cx={x}
            cy={(69.8 - x * 0.52).toFixed(1)}
            fill={x > 85 ? '#fff' : '#b6adfc'}
            r="1.5"
          />
        ))}
      <use
        href="#afh-plate"
        fill={'url(#afh-' + face + ')'}
        stroke="url(#afh-rim)"
        strokeWidth="1.6"
      />
      <use href="#afh-plate" stroke="#fff" transform="scale(.944)" opacity=".6" />
      {level < 3 ? (
        <>
          <use
            href="#afh-plate"
            fill="#3322bc"
            opacity=".24"
            filter="url(#afh-blur4)"
            transform="translate(0 -12) scale(.925)"
          />
          <use href="#afh-edge" stroke="#fafaff" opacity=".85" />
        </>
      ) : (
        <>
          <use
            href="#afh-plate"
            stroke="#aabfff"
            transform="scale(.932)"
            strokeWidth=".65"
            opacity=".68"
          />
          <g transform="matrix(1.02 -.52 1.02 .52 -155.55 1.3)">
            <LogoMarkPaths />
          </g>
        </>
      )}
    </g>
  );
}

// Pause by changing the ancestor's CSS class; neither the SVG nor the
// rest of the page needs JavaScript animation frames.
export const FlowArtwork = memo(function FlowArtwork(): ReactNode {
  return (
    <svg
      className={styles.river}
      viewBox="0 0 1440 400"
      width="1440"
      height="400"
      fill="none"
      aria-hidden="true"
      focusable="false"
    >
      <defs>
        <filter id="afh-blur32" x="-70%" y="-185%" width="240%" height="470%">
          <feGaussianBlur stdDeviation="25" />
        </filter>
        <filter id="afh-blur9" x="-65%" y="-180%" width="230%" height="460%">
          <feGaussianBlur stdDeviation="8" />
        </filter>
        <filter id="afh-blur4" x="-40%" y="-75%" width="180%" height="250%">
          <feGaussianBlur stdDeviation="3.2" />
        </filter>
        <radialGradient id="afh-halo">
          <stop stopColor="#5870ff" stopOpacity=".65" />
          <stop offset="1" stopColor="#7876ff" stopOpacity="0" />
        </radialGradient>
        <radialGradient id="afh-field">
          <stop stopColor="white" offset="0.04" />
          <stop stopColor="white" stopOpacity=".52" offset=".69" />
          <stop stopColor="white" stopOpacity="0" offset="1" />
        </radialGradient>
        <mask id="afh-softMask">
          <ellipse cx="720" cy="199" rx="810" ry="199" fill="url(#afh-field)" />
        </mask>
        <pattern id="afh-blueprint" width="64" height="32" patternUnits="userSpaceOnUse">
          <path d="M0 0 64 32M0 32 64 0" stroke="#6a78c9" strokeWidth=".55" opacity=".34" />
          <circle cx="32" cy="16" r="1" fill="#6077d7" opacity=".56" />
        </pattern>
        <g id="afh-plus">
          <path d="M-5 0H5M0-5V5" stroke="#7283bb" strokeWidth="1.05" />
        </g>
        <linearGradient id="afh-leftA" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#86c9ff" />
          <stop offset="28%" stopColor="#3699fc" />
          <stop offset="66%" stopColor="#4152ff" />
          <stop offset="100%" stopColor="#4576ff" />
        </linearGradient>
        <linearGradient id="afh-leftB" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#95aded" />
          <stop offset="30%" stopColor="#4b83ff" />
          <stop offset="63%" stopColor="#259dfb" />
          <stop offset="100%" stopColor="#2f52ef" />
        </linearGradient>
        <linearGradient id="afh-leftC" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#98d8fb" />
          <stop offset="51%" stopColor="#258bf2" />
          <stop offset="100%" stopColor="#6844fa" />
        </linearGradient>
        <linearGradient id="afh-rightA" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#4f51ec" />
          <stop offset="43%" stopColor="#693cfc" />
          <stop offset="80%" stopColor="#8370ff" />
          <stop offset="100%" stopColor="#b99efd" />
        </linearGradient>
        <linearGradient id="afh-rightB" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#465ffe" />
          <stop offset="40%" stopColor="#7f54fa" />
          <stop offset="70%" stopColor="#8768ff" />
          <stop offset="100%" stopColor="#8eb0ff" />
        </linearGradient>
        <linearGradient id="afh-rightC" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#5e60fc" />
          <stop offset="53%" stopColor="#7249fa" />
          <stop offset="100%" stopColor="#9096f6" />
        </linearGradient>
        <linearGradient id="afh-rock" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#90acff" />
          <stop offset="5%" stopColor="#5b86ff" />
          <stop offset="18%" stopColor="#365cf0" />
          <stop offset="42%" stopColor="#4855e6" />
          <stop offset="49%" stopColor="#6467fb" />
          <stop offset="50%" stopColor="#929cfe" />
          <stop offset="51%" stopColor="#5743db" />
          <stop offset="76%" stopColor="#5f39de" />
          <stop offset="93%" stopColor="#7748f2" />
          <stop offset="99%" stopColor="#9788fb" />
          <stop offset="100%" stopColor="#a3c8ff" />
        </linearGradient>
        <linearGradient id="afh-ice" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#f7fcff" />
          <stop offset="4%" stopColor="#dce9ff" />
          <stop offset="21%" stopColor="#9cbaff" />
          <stop offset="46%" stopColor="#b0c5ff" />
          <stop offset="50%" stopColor="#e1ebff" />
          <stop offset="53%" stopColor="#b4adff" />
          <stop offset="79%" stopColor="#c6befb" />
          <stop offset="97%" stopColor="#ede6ff" />
          <stop offset="100%" stopColor="#fdfdff" />
        </linearGradient>
        <linearGradient id="afh-slate" x1="0%" x2="90%" y1="0%" y2="85%">
          <stop offset="0%" stopColor="#def9ff" />
          <stop offset="16%" stopColor="#609efd" />
          <stop offset="35%" stopColor="#4368fd" />
          <stop offset="52%" stopColor="#5e54f8" />
          <stop offset="77%" stopColor="#8858ef" />
          <stop offset="97%" stopColor="#ebe1ff" />
        </linearGradient>
        <linearGradient id="afh-apex" x1="0%" x2="90%" y1="0%" y2="85%">
          <stop offset="0%" stopColor="#dce9fe" />
          <stop offset="21%" stopColor="#f5fcff" />
          <stop offset="46%" stopColor="#fff" />
          <stop offset="76%" stopColor="#f6f8ff" />
          <stop offset="100%" stopColor="#dddfff" />
        </linearGradient>
        <linearGradient id="afh-bottomGlass" x1="0%" x2="90%" y1="0%" y2="85%">
          <stop offset="0%" stopColor="#f8fbff" />
          <stop offset="22%" stopColor="#ccdfff" />
          <stop offset="45%" stopColor="#92b1ff" />
          <stop offset="62%" stopColor="#9084ff" />
          <stop offset="88%" stopColor="#c1bcff" />
          <stop offset="100%" stopColor="#f2edff" />
        </linearGradient>
        <linearGradient id="afh-rim" x1="0%" x2="100%" y1="0%" y2="0%">
          <stop offset="0%" stopColor="#cbdfff" />
          <stop offset="29%" stopColor="#fff" />
          <stop offset="50%" stopColor="#fff" />
          <stop offset="75%" stopColor="#f1eaff" />
          <stop offset="100%" stopColor="#c8c4ff" />
        </linearGradient>
        <path
          id="afh-plate"
          d="M-114-7 -14-59 Q0-66 14-59 L114-7 Q128 0 114 7 L14 59 Q0 66 -14 59 L-114 7 Q-128 0 -114-7Z"
        />
        <path id="afh-edge" d="M-121 0 Q-121 4 -114 7L-14 59 Q0 66 14 59 L114 7 Q121 4 121 0" />
        <path
          id="afh-wall"
          d="M-121 0V13 Q-121 17 -114 20 L-14 72 Q0 79 14 72 L114 20 Q121 17 121 13 V0 Q121 4 114 7 L14 59 Q0 66 -14 59 L-114 7 Q-121 4 -121 0Z"
        />
        <g id="afh-packet">
          <path d="M0 -5 10 0 0 5 -10 0Z" fill="currentColor" fillOpacity=".6" />
          <path d="M-10 0 0 5 10 0V3L0 8 -10 3Z" fill="currentColor" />
          <path d="M-8 0 0 4 8 0" stroke="white" strokeWidth=".7" opacity=".8" />
        </g>
      </defs>
      <rect
        width="1440"
        height="400"
        mask="url(#afh-softMask)"
        fill="url(#afh-blueprint)"
        opacity=".71"
      />
      <ellipse cx="720" cy="221" rx="263" ry="130" fill="url(#afh-halo)" opacity=".26" />
      {crosses.map(([x, y]) => (
        <use key={x} href="#afh-plus" x={x} y={y} opacity=".65" />
      ))}
      <g className={styles.strands}>
        {ribbons.map((ribbon) => (
          <StrandGroup key={ribbon.gradient} {...ribbon} />
        ))}
        {packets.map(([x, y, s]) => (
          <use
            key={x}
            href="#afh-packet"
            color={x < 720 ? '#3c80fc' : '#7855f6'}
            transform={'translate(' + x + ' ' + y + ') scale(' + s + ')'}
          />
        ))}
        {Array.from({length: 92}, (_, i) => {
          const x = ((i * 227) % 590) + 14;
          const y = 192 + ((i * 31) % 117) - 58 + Math.round(24 * Math.sin(i));
          return (
            <circle
              key={i}
              cx={i % 2 ? x : 1440 - x}
              cy={y}
              r={0.8 + (i % 5) * 0.3}
              fill={i % 2 ? '#2494ff' : '#6847ea'}
              opacity={0.22 + (i % 7) * 0.1}
            />
          );
        })}
      </g>
      <g transform="translate(720 0)">
        <path
          d="M-349 320 -115 201 M349 320 115 201 M-291 57 -105 152 M291 57 105 152"
          stroke="#6877bd"
          strokeWidth="1"
          strokeDasharray="2 6"
          opacity=".35"
        />
        <ellipse
          cx="0"
          cy="278"
          rx="124"
          ry="30"
          fill="#6466ea"
          filter="url(#afh-blur32)"
          opacity=".26"
        />
        <use
          href="#afh-plate"
          fill="#4850df"
          transform="translate(0 263)"
          opacity=".22"
          filter="url(#afh-blur9)"
        />
        <use
          href="#afh-plate"
          stroke="#94acff"
          strokeDasharray="3 5"
          transform="translate(0 261) scale(1.2)"
          opacity=".71"
        />
        <use
          href="#afh-plate"
          stroke="#93a3ff"
          transform="translate(0 254) scale(1.08)"
          opacity=".42"
        />
        {[0, 1, 2, 3].map((level) => (
          <Plate key={level} level={level} />
        ))}
      </g>
    </svg>
  );
});

export const FooterWave = memo(function FooterWave(): ReactNode {
  return (
    <svg
      className={styles.trails}
      viewBox="0 0 860 420"
      fill="none"
      aria-hidden="true"
      focusable="false"
    >
      <defs>
        <linearGradient id="afh-tail">
          <stop stopColor="#7487f7" stopOpacity="0" />
          <stop offset=".3" stopColor="#6999fd" />
          <stop offset=".58" stopColor="#7b62fa" />
          <stop offset="1" stopColor="#b2a3ff" />
        </linearGradient>
      </defs>
      {Array.from({length: 55}, (_, i) => {
        const t = i / 54,
          bend = Math.sin(t * Math.PI);
        const d = [
          'M-12',
          120 + t * 290,
          'C160',
          400 - 110 * t,
          236,
          45 + t * 300,
          422,
          226 - 102 * t + 40 * bend,
          'S710',
          290 - 325 * t,
          880,
          14 + 120 * t,
        ]
          .map((n) => (typeof n === 'number' ? +n.toFixed(1) : n))
          .join(' ');
        return (
          <path
            key={i}
            d={d}
            stroke="url(#afh-tail)"
            opacity={(0.42 + bend * 0.52).toFixed(2)}
            strokeWidth="1.08"
          />
        );
      })}
    </svg>
  );
});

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
import styles from './landing.module.css';

export const FooterWave = memo(function FooterWave(): ReactNode {
  return (
    <svg
      className={styles.trails}
      viewBox="0 0 860 420"
      fill="none"
      aria-hidden="true"
      focusable="false"
      // Intentional full-bleed artwork — see the data-af-decorative
      // contract in tools/ui-sweep (UI sweep gate exemption).
      data-af-decorative="true"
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

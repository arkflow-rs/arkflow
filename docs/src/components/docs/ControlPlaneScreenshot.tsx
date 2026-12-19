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

import useBaseUrl from '@docusaurus/useBaseUrl';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {ThemedComponent} from '@docusaurus/theme-common';

type Props = {step: string; alt: string};

/** A real screenshot of this particular action, in the reader's locale and theme. */
export default function ControlPlaneScreenshot({step, alt}: Props) {
  const {i18n: {currentLocale}} = useDocusaurusContext();
  const language = currentLocale === 'zh-Hans' ? 'zh' : 'en';
  const base = useBaseUrl('img/console/workflows/');
  return (
    <ThemedComponent>
      {({theme, className}) => {
        const url = `${base}${step}-${language}-${theme}.webp`;
        return (
          <a href={url} className={className}
            aria-label={language === 'zh' ? `查看原图：${alt}` : `Open full-size image: ${alt}`}>
            <img src={url} alt={alt} loading="lazy" decoding="async" />
          </a>
        );
      }}
    </ThemedComponent>
  );
}

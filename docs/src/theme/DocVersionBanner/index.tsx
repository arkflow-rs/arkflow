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

import type {ReactNode} from 'react';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import Link from '@docusaurus/Link';
import {GitBranch, ArrowRight} from 'lucide-react';
import {useActiveDocContext, useDocsVersion, useVersions} from '@docusaurus/plugin-content-docs/client';
import {ThemeClassNames} from '@docusaurus/theme-common';

// The release number comes from the published-version pin. Only the snapshot *name* is
// derived here: equivalent documents, locale paths and the home route come
// from Docusaurus. A changed doc ID must never produce a guessed deep link.
export default function DocVersionBanner(): ReactNode {
  const {siteConfig: {customFields}, i18n} = useDocusaurusContext();
  const version = useDocsVersion();
  const {alternateDocVersions} = useActiveDocContext(undefined);
  const versions = useVersions(undefined);
  const release = customFields?.latestStableVersion as string | undefined;
  if (!version?.banner) {
    return null;
  }
  const zh = i18n.currentLocale === 'zh-Hans';
  const name = release && release.split('.').slice(0, 2).join('.') + '.x';
  const stable = versions.find((v) => v.name === name);
  const equivalent = stable && alternateDocVersions[stable.name];
  const target = equivalent ?? stable?.docs.find((doc) => doc.id === stable.mainDocId);
  const current = version.banner === 'unreleased';
  const label = current
    ? (zh ? 'Next · 主干未发布版' : 'Next · main (unreleased)')
    : version.version === name
      ? 'v' + release + (zh ? ' · 稳定版' : ' · Stable release')
      : version.label + (zh ? ' · 版本快照' : ' · Snapshot');
  return (
    <div className={[ThemeClassNames.docs.docVersionBanner, 'af-version'].join(' ')}>
      <span><GitBranch size={15} aria-hidden="true" />{label}</span>
      {target && version.version !== name && (
        <Link to={target.path} data-testid="stable-docs">
          v{release}{' '}
          {equivalent
            ? (zh ? '稳定版' : 'stable')
            : (zh ? '稳定版首页（该版本无对应页）' : 'stable home (no matching page)')}
          <ArrowRight size={14} aria-hidden="true" />
        </Link>
      )}
    </div>
  );
}

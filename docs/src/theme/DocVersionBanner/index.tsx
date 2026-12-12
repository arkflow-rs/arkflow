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
import Translate from '@docusaurus/Translate';
import clsx from 'clsx';
import {useDocsVersion} from '@docusaurus/plugin-content-docs/client';
import {ThemeClassNames} from '@docusaurus/theme-common';

type VersionMetadata = {
  banner: 'unreleased' | 'unmaintained' | undefined;
  label: string;
};

type CustomFields = {latestStableVersion?: string};

/**
 * Replacement swizzle of DocVersionBanner (same component contract as
 * theme-classic's). Two jobs:
 *
 * - **Next (`unreleased`)**: state how the main branch relates to the
 *   latest *officially released* version. The stable version number comes
 *   from `customFields.latestStableVersion` (= the workspace Cargo.toml),
 *   so the banner can never drift from the release the nav badge and the
 *   install commands point at. This is the A1 closure: the blog may
 *   announce a release ahead of tagging, and Next now says exactly what is
 *   and is not published instead of silently inheriting the theme's
 *   generic "unreleased" line.
 * - **Snapshots (`unmaintained`)**: keep the built-in wording and ids so
 *   the existing zh-Hans translations keep applying.
 */
export default function DocVersionBanner(): ReactNode {
  const versionMetadata = useDocsVersion() as VersionMetadata | undefined;
  if (!versionMetadata?.banner) {
    return null;
  }
  const isUnreleased = versionMetadata.banner === 'unreleased';

  return (
    <div
      className={clsx(
        ThemeClassNames.docs.docVersionBanner,
        'alert',
        isUnreleased ? 'alert--info' : 'alert--warning',
        'margin-bottom--md',
      )}
      role="alert">
      <div>
        {isUnreleased ? (
          <UnreleasedBannerNote />
        ) : (
          <UnmaintainedBannerNote label={versionMetadata.label} />
        )}
      </div>
      <div className="margin-top--md">
        <StableDocsSuggestion />
      </div>
    </div>
  );
}

function UnreleasedBannerNote(): ReactNode {
  return (
    <Translate
      id="theme.docs.versions.unreleasedVersionLabel"
      description="Next-version banner: how the development docs relate to the latest stable release">
      {
        'This is the development documentation tracking the main branch toward the next release.'
      }
    </Translate>
  );
}

function UnmaintainedBannerNote({label}: {label: string}): ReactNode {
  return (
    <Translate
      id="theme.docs.versions.unmaintainedVersionLabel"
      values={{versionLabel: <b>{label}</b>}}
      description="The label used to tell the user that he's browsing an unmaintained doc version">
      {
        'This is documentation for {versionLabel}, which is no longer actively maintained.'
      }
    </Translate>
  );
}

function StableDocsSuggestion(): ReactNode {
  const {
    siteConfig: {customFields},
  } = useDocusaurusContext();
  const latestStable = (customFields as CustomFields).latestStableVersion;
  if (!latestStable) {
    return null;
  }
  const minor = latestStable.split('.').slice(0, 2).join('.');

  return (
    <Translate
      id="theme.docs.versions.stableSuggestionLabel"
      values={{
        version: <b>v{latestStable}</b>,
        stableDocs: (
          <b>
            <Link to={`/docs/${minor}.x/`}>
              <Translate
                id="theme.docs.versions.stableDocsLinkLabel"
                description="Link label pointing at the stable docs snapshot">
                the stable docs
              </Translate>
            </Link>
          </b>
        ),
      }}
      description="Banner suggestion: where the officially released docs live">
      {
        'The latest official release is {version} — most readers want {stableDocs}.'
      }
    </Translate>
  );
}

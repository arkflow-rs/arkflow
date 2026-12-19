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
import Layout from '@theme-original/DocItem/Layout';
import type {WrapperProps} from '@docusaurus/types';
import type DocItemLayoutType from '@theme/DocItem/Layout';
import {useDoc} from '@docusaurus/plugin-content-docs/client';

type Props = WrapperProps<typeof DocItemLayoutType>;

// Wrapping swizzle: stamps the declared layout from front matter
// (`layout: reading | wide | workbench`, default reading — SPEC §1.3)
// onto a stable hook element. CSS keys off `[data-layout]`; workbench
// pages additionally use the <Workbench>/<WorkbenchMain>/<WorkbenchPanel>
// components for the 55/45 split, and `wide` pages (API workbench) drop
// the 720px prose cap so the workbench grid gets the full content width.

export default function DocItemLayoutWrapper(props: Props): ReactNode {
  const {frontMatter} = useDoc();
  const declared = (frontMatter as {layout?: unknown}).layout;
  const layout =
    declared === 'workbench' || declared === 'wide' ? declared : 'reading';
  return (
    <div className="af-docitem" data-layout={layout}>
      <Layout {...props} />
    </div>
  );
}

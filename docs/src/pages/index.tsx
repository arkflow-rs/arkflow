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
import {translate} from '@docusaurus/Translate';
import Layout from '@theme/Layout';

import Home from '../components/home/Home';

/**
 * Landing page (direction D, modern minimal). One implementation serves
 * both locales: English copy is the default message, zh-Hans lives in
 * docs/i18n/zh-Hans/code.json under the same message ids. The theme
 * navbar and footer are hidden here (Layout noFooter + html[data-af-home])
 * because the page carries its own sticky nav and footer.
 */
export default function HomePage(): ReactNode {
  return (
    <Layout
      noFooter
      title={translate({
        id: 'home.meta.title',
        message: 'Stream processing, built on Arrow.',
        description: 'Homepage browser tab title',
      })}
      description={translate({
        id: 'home.meta.description',
        message:
          'ArkFlow is a Rust stream processing engine built on Apache Arrow and DataFusion. 53 components, opt-in exactly-once, an optional Hub control plane, and an embedded Python SDK.',
        description: 'Homepage meta description',
      })}>
      <Home />
    </Layout>
  );
}

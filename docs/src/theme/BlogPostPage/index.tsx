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
import clsx from 'clsx';
import Link from '@docusaurus/Link';
import {translate} from '@docusaurus/Translate';
import {HtmlClassNameProvider, ThemeClassNames} from '@docusaurus/theme-common';
import {
  BlogPostProvider,
  useBlogPost,
} from '@docusaurus/plugin-content-blog/client';
import Layout from '@theme/Layout';
import TOC from '@theme/TOC';
import {DesktopOutline, MobileOutline} from '@site/src/components/reading/ReadingOutline';
import BlogPostItem from '@theme/BlogPostItem';
import BlogPostPaginator from '@theme/BlogPostPaginator';
import BlogPostPageMetadata from '@theme/BlogPostPage/Metadata';
import BlogPostPageStructuredData from '@theme/BlogPostPage/StructuredData';
import ContentVisibility from '@theme/ContentVisibility';
import type {Props} from '@theme/BlogPostPage';

function BlogPostPageContent({children}: {children: ReactNode}): ReactNode {
  const {metadata, toc} = useBlogPost();
  const {nextItem, prevItem, frontMatter} = metadata;
  const outline = {
    toc,
    minHeadingLevel: frontMatter.toc_min_heading_level,
    maxHeadingLevel: frontMatter.toc_max_heading_level,
  };
  const showOutline = !frontMatter.hide_table_of_contents && toc.length > 0;
  return (
    <Layout>
      <main className="af-blog-post af-blog-container">
        <div className="af-blog-reading">
          <ContentVisibility metadata={metadata} />
          <Link className="af-blog-back" to="/blog">
            ←{' '}
            {translate({
              id: 'af.blog.back',
              message: 'Back to Blog',
              description: 'Blog post back link',
            })}
          </Link>
          <BlogPostItem>
            {showOutline && <MobileOutline key={metadata.permalink} {...outline} />}
            {children}
          </BlogPostItem>
          {(nextItem || prevItem) && (
            <BlogPostPaginator nextItem={nextItem} prevItem={prevItem} />
          )}
        </div>
        {showOutline && (
          <DesktopOutline>
            <TOC {...outline} />
          </DesktopOutline>
        )}
      </main>
    </Layout>
  );
}

export default function BlogPostPage(props: Props): ReactNode {
  const BlogPostContent = props.content;
  return (
    <BlogPostProvider content={props.content} isBlogPostPage>
      <HtmlClassNameProvider
        className={clsx(
          ThemeClassNames.wrapper.blogPages,
          ThemeClassNames.page.blogPostPage,
        )}>
        <BlogPostPageMetadata />
        <BlogPostPageStructuredData />
        <BlogPostPageContent>
          <BlogPostContent />
        </BlogPostPageContent>
      </HtmlClassNameProvider>
    </BlogPostProvider>
  );
}

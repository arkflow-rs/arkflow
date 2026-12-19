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
import Link from '@docusaurus/Link';
import useBaseUrl from '@docusaurus/useBaseUrl';
import {Archive, ArrowRight, Rss} from 'lucide-react';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import Translate, {translate} from '@docusaurus/Translate';
import Layout from '@theme/Layout';
import BlogListPaginator from '@theme/BlogListPaginator';
import SearchMetadata from '@theme/SearchMetadata';
import BlogListPageStructuredData from '@theme/BlogListPage/StructuredData';
import type {Props} from '@theme/BlogListPage';

type BlogPostMetadata = Props['items'][number]['content']['metadata'];

function formatDate(locale: string, date: string): string {
  return new Intl.DateTimeFormat(locale === 'zh-Hans' ? 'zh-CN' : 'en-US', {
    year: 'numeric',
    month: 'long',
    day: 'numeric',
    timeZone: 'UTC',
  }).format(new Date(date));
}

function minRead(readingTime: number): string {
  const minutes = Math.ceil(readingTime);
  return translate(
    {
      id: 'af.blog.minRead',
      message: '{count} min read',
      description: 'Blog card reading time',
    },
    {count: minutes},
  );
}

function Tags({post}: {post: BlogPostMetadata}): ReactNode {
  if (post.tags.length === 0) {
    return null;
  }
  return (
    <div className="af-blog-tags">
      {post.tags.map((tag) => (
        <Link key={tag.permalink} className="af-blog-tag" to={tag.permalink}>
          {tag.label}
        </Link>
      ))}
    </div>
  );
}

function PostCard({post, featured}: {post: BlogPostMetadata; featured: boolean}): ReactNode {
  const {i18n} = useDocusaurusContext();
  const read = translate({id: 'af.blog.read', message: 'Read', description: 'Blog card read link'});
  return (
    <article className={featured ? 'af-blog-featured' : 'af-blog-card'}>
      <div className="af-blog-byline">
        {featured && (
          <span className="af-blog-featured-label">
            {translate({id: 'af.blog.featured', message: 'FEATURED', description: 'Featured blog post label'})}
          </span>
        )}
        <span>
          <time dateTime={post.date}>{formatDate(i18n.currentLocale, post.date)}</time>
          {' · '}{minRead(post.readingTime)}
        </span>
      </div>
      <h2 className="af-blog-title">
        <Link to={post.permalink}>{post.title}</Link>
      </h2>
      {post.description && <p className="af-blog-desc">{post.description}</p>}
      <div className="af-blog-meta">
        <Tags post={post} />
        {featured && (
          <span>{post.authors[0]?.name ?? translate({
            id: 'af.blog.team',
            message: 'ArkFlow team',
            description: 'Fallback blog author name',
          })}</span>
        )}
        <Link className="af-blog-read" to={post.permalink} aria-label={read + ' ' + post.title}>
          {read} <ArrowRight size={16} aria-hidden="true" />
        </Link>
      </div>
    </article>
  );
}

export default function BlogListPage(props: Props): ReactNode {
  const {metadata, items} = props;
  const feed = useBaseUrl('/blog/rss.xml');
  const posts = items.map((item) => item.content.metadata);

  // Counts describe the current page, not the entire archive.
  const tagCounts = new Map<string, {label: string; permalink: string; count: number}>();
  for (const post of posts) {
    for (const tag of post.tags) {
      const entry = tagCounts.get(tag.permalink) ?? {
        label: tag.label,
        permalink: tag.permalink,
        count: 0,
      };
      entry.count += 1;
      tagCounts.set(tag.permalink, entry);
    }
  }
  const topics = [...tagCounts.values()]
    .sort((a, b) => b.count - a.count)
    .slice(0, 6);

  return (
    <Layout title={metadata.blogTitle} description={metadata.blogDescription}>
      <SearchMetadata tag="blog_posts_list" />
      <BlogListPageStructuredData {...props} />
      <main className="af-blog-page">
        <header className="af-blog-hero af-reading-sky">
          <div className="af-blog-container">
            <div className="af-blog-hero-copy">
              <p className="af-blog-kicker">
                <span className="af-reading-mark" aria-hidden="true" />
                {translate({id: 'af.blog.kicker', message: 'BLOG', description: 'Blog page kicker'})}
              </p>
              <h1 className="af-blog-hero-title">
                <Translate
                  id="af.blog.title"
                  values={{
                    accent: (
                      <span className="af-blog-grad">
                        <Translate
                          id="af.blog.titleAccent"
                          description="Blog hero gradient title word">
                          {'releases.'}
                        </Translate>
                      </span>
                    ),
                  }}
                  description="Blog hero title; {accent} is the gradient word">
                  {'Engineering notes & {accent}'}
                </Translate>
              </h1>
              <p className="af-blog-hero-sub">
                {translate({
                  id: 'af.blog.sub',
                  message:
                    'Release notes, Python integration, and the engineering behind the ArkFlow stream engine.',
                  description: 'Blog hero description',
                })}
              </p>
            </div>
          </div>
        </header>
        <div className="af-blog-container">
          <nav className="af-blog-topics" aria-label={translate({id: 'af.blog.topics', message: 'Topics', description: 'Blog topics card title'})}>
            {topics.length > 0 && (
              <div className="af-blog-topics-list">
                <span className="af-blog-topics-title">
                  {translate({id: 'af.blog.topicsTitle', message: 'TOPICS', description: 'Blog topics card heading'})}
                </span>
                {topics.map((topic) => (
                  <Link key={topic.permalink} className="af-blog-topic" to={topic.permalink}>
                    {topic.label} <span>{topic.count}</span>
                  </Link>
                ))}
              </div>
            )}
            <div className="af-blog-links">
              <Link to="/blog/archive">
                <Archive size={16} aria-hidden="true" />
                {translate({
                  id: 'theme.blog.archive.title',
                  message: 'Archive',
                  description: 'The page & hero title of the blog archive page',
                })}
              </Link>
              <a href={feed} type="application/rss+xml">
                <Rss size={16} aria-hidden="true" /> RSS
              </a>
            </div>
          </nav>
          <div className="af-blog-grid">
            {posts.map((post, index) => (
              <PostCard key={post.permalink} post={post} featured={metadata.page === 1 && index === 0} />
            ))}
          </div>
          <BlogListPaginator metadata={metadata} />
        </div>
      </main>
    </Layout>
  );
}

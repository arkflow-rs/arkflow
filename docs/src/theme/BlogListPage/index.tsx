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
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import Translate, {translate} from '@docusaurus/Translate';
import Layout from '@theme/Layout';
import BlogListPaginator from '@theme/BlogListPaginator';
import SearchMetadata from '@theme/SearchMetadata';
import BlogListPageStructuredData from '@theme/BlogListPage/StructuredData';
import type {Props} from '@theme/BlogListPage';

// Direction-D blog index: gradient hero, real tag cloud, one featured post in
// a window-chrome card and the rest as a two-column grid.
type BlogPostMetadata = Props['items'][number]['content']['metadata'];

function formatDate(locale: string, date: string): string {
  return new Intl.DateTimeFormat(locale === 'zh-Hans' ? 'zh-CN' : 'en-US', {
    year: 'numeric',
    month: 'long',
    day: 'numeric',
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

function Author({post}: {post: BlogPostMetadata}): ReactNode {
  return <>{post.authors[0]?.name ?? translate({id: 'af.blog.team', message: 'ArkFlow team', description: 'Fallback blog author name'})}</>;
}

function Featured({post}: {post: BlogPostMetadata}): ReactNode {
  const {i18n} = useDocusaurusContext();
  return (
    <article className="af-blog-featured">
      <div className="af-blog-featured-bar">
        <span className="af-blog-dots" aria-hidden="true">
          <i />
          <i />
          <i />
        </span>
        <span className="af-blog-featured-name">arkflow / blog</span>
        <span className="af-blog-featured-label">
          {translate({id: 'af.blog.featured', message: 'FEATURED', description: 'Featured blog post label'})}
        </span>
      </div>
      <div className="af-blog-featured-body">
        <Tags post={post} />
        <time className="af-blog-date" dateTime={post.date}>
          {formatDate(i18n.currentLocale, post.date)}
        </time>
        <h2 className="af-blog-title">
          <Link to={post.permalink}>{post.title}</Link>
        </h2>
        <p className="af-blog-desc">{post.description}</p>
        <div className="af-blog-meta">
          <span>
            <Author post={post} />
          </span>
          <span aria-hidden="true">·</span>
          <span>{minRead(post.readingTime)}</span>
          <Link className="af-blog-read" to={post.permalink}>
            {translate({id: 'af.blog.read', message: 'Read', description: 'Blog card read link'})} →
          </Link>
        </div>
      </div>
    </article>
  );
}

function PostCard({post}: {post: BlogPostMetadata}): ReactNode {
  const {i18n} = useDocusaurusContext();
  return (
    <article className="af-blog-card">
      <Tags post={post} />
      <time className="af-blog-date" dateTime={post.date}>
        {formatDate(i18n.currentLocale, post.date)}
      </time>
      <h3 className="af-blog-title">
        <Link to={post.permalink}>{post.title}</Link>
      </h3>
      <p className="af-blog-desc">{post.description}</p>
      <div className="af-blog-meta">
        <span>{minRead(post.readingTime)}</span>
        <Link className="af-blog-read" to={post.permalink}>
          {translate({id: 'af.blog.read', message: 'Read', description: 'Blog card read link'})} →
        </Link>
      </div>
    </article>
  );
}

export default function BlogListPage(props: Props): ReactNode {
  const {metadata, items} = props;
  const {i18n} = useDocusaurusContext();
  const posts = items.map((item) => item.content.metadata);
  const [featured, ...rest] = posts;

  // Real tag counts across the posts rendered on this page (the blog fits on
  // one page today); sorted by frequency like the prototype's topics card.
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
      <div className="af-blog-page">
        <div className="af-blog-container">
          <header className="af-blog-hero">
            <div className="af-blog-hero-copy">
              <p className="af-blog-kicker">
                <span className="af-blog-kicker-num" aria-hidden="true" />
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
            {topics.length > 0 && (
              <aside className="af-blog-topics" aria-label={translate({id: 'af.blog.topics', message: 'Topics', description: 'Blog topics card title'})}>
                <p className="af-blog-topics-title">
                  {translate({id: 'af.blog.topicsTitle', message: 'TOPICS', description: 'Blog topics card heading'})}
                </p>
                <div className="af-blog-topics-list">
                  {topics.map((topic) => (
                    <Link key={topic.permalink} className="af-blog-topic" to={topic.permalink}>
                      {topic.label} <b>{topic.count}</b>
                    </Link>
                  ))}
                </div>
              </aside>
            )}
          </header>

          {featured && <Featured post={featured} />}

          {rest.length > 0 && (
            <div className="af-blog-grid">
              {rest.map((post) => (
                <PostCard key={post.permalink} post={post} />
              ))}
            </div>
          )}

          <BlogListPaginator metadata={metadata} />
        </div>
      </div>
    </Layout>
  );
}

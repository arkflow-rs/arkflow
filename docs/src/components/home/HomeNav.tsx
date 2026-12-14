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
import {useEffect, useRef, useState} from 'react';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {translate} from '@docusaurus/Translate';
import ColorModeToggle from '@theme/Navbar/ColorModeToggle';
import {ArrowUpRight, Globe, Menu, Search, X} from 'lucide-react';
import clsx from 'clsx';

import {LogoMark, IconGithub} from './icons';
import {openPalette} from './openSearch';
import styles from './landing.module.css';

export const GITHUB_URL = 'https://github.com/arkflow-rs/arkflow';

export function Brand(): ReactNode {
  return (
    <a className={styles.brand} href="#top" aria-label="ArkFlow">
      <LogoMark compact />
      ArkFlow
    </a>
  );
}

export function HomeNav(): ReactNode {
  const {i18n, siteConfig} = useDocusaurusContext();
  const [open, setOpen] = useState(false);
  const header = useRef<HTMLElement>(null);
  const links = useRef<HTMLElement>(null);
  const toggle = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    if (!open) return;
    const escape = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        setOpen(false);
        toggle.current?.focus();
      }
    };
    // Use pointerdown, not a bubbling click: React replaces the SVG inside
    // the toggle on open, so a later contains(event.target) check can lie.
    const outside = (event: PointerEvent) => {
      if (!header.current?.contains(event.target as Node)) setOpen(false);
    };
    const media = window.matchMedia('(max-width: 1100px)');
    const resize = () => {
      if (!media.matches) setOpen(false);
    };
    document.addEventListener('keydown', escape);
    document.addEventListener('pointerdown', outside);
    media.addEventListener('change', resize);
    return () => {
      document.removeEventListener('keydown', escape);
      document.removeEventListener('pointerdown', outside);
      media.removeEventListener('change', resize);
    };
  }, [open]);

  // Link applies the current locale itself. The locale switch is a plain
  // anchor because it must load the other locale's Docusaurus bundle.
  const otherLocale =
    i18n.locales.find((locale) => locale !== i18n.currentLocale) ?? i18n.defaultLocale;
  const segment = i18n.currentLocale === i18n.defaultLocale ? '' : i18n.currentLocale + '/';
  const root =
    segment && siteConfig.baseUrl.endsWith(segment)
      ? siteConfig.baseUrl.slice(0, -segment.length)
      : siteConfig.baseUrl;
  const localeHref = otherLocale === i18n.defaultLocale ? root : root + otherLocale + '/';

  return (
    <header
      className={styles.nav}
      ref={header}
      onBlur={(e) => {
        if (e.relatedTarget && !e.currentTarget.contains(e.relatedTarget as Node)) setOpen(false);
      }}
    >
      <div className={clsx(styles.wrap, styles.bar, open && styles.open)}>
        <Brand />
        <nav
          ref={links}
          id="home-navigation"
          className={styles.navlinks}
          aria-label={translate({id: 'home.nav.primary', message: 'Primary'})}
          onClick={() => setOpen(false)}
        >
          <Link to="/docs/">{translate({id: 'home.nav.docs', message: 'Docs'})}</Link>
          <a href="#components">{translate({id: 'home.nav.components', message: 'Components'})}</a>
          <Link to="/docs/develop/benchmark">
            {translate({id: 'home.nav.benchmarks', message: 'Benchmarks'})}
          </Link>
          <Link to="/blog">{translate({id: 'home.nav.blog', message: 'Blog'})}</Link>
          <Link to="/playground">
            {translate({id: 'home.nav.playground', message: 'Playground'})}
            <ArrowUpRight aria-hidden="true" />
          </Link>
        </nav>
        <div className={styles.right}>
          <button
            className={styles.palette}
            type="button"
            aria-label={translate({
              id: 'home.nav.searchLabel',
              message: 'Search the docs (Command K)',
            })}
            onClick={() => {
              setOpen(false);
              openPalette();
            }}
          >
            <Search aria-hidden="true" />
          </button>
          <ColorModeToggle className={styles.themeToggle} />
          <a
            className={styles.locale}
            href={localeHref}
            hrefLang={otherLocale}
            lang={otherLocale}
            aria-label={otherLocale === 'zh-Hans' ? '切换至中文' : 'Switch to English'}
          >
            <Globe aria-hidden="true" />
            {otherLocale === 'zh-Hans' ? '中文' : 'EN'}
          </a>
          <span className={styles.divider} />
          <a
            className={styles.gh}
            href={GITHUB_URL}
            target="_blank"
            rel="noopener"
            aria-label={translate({id: 'home.nav.githubAria', message: 'GitHub repository'})}
          >
            <IconGithub className={styles.githubIcon} />
            <span>GitHub</span>
            <ArrowUpRight aria-hidden="true" />
          </a>
          <button
            type="button"
            className={styles.menubtn}
            ref={toggle}
            aria-expanded={open}
            aria-controls="home-navigation"
            aria-label={
              open
                ? translate({id: 'home.nav.closeMenu', message: 'Close navigation menu'})
                : translate({id: 'home.nav.openMenu', message: 'Open navigation menu'})
            }
            onClick={(event) => {
              setOpen(!open);
              if (!open && event.detail === 0)
                requestAnimationFrame(() => links.current?.querySelector('a')?.focus());
            }}
          >
            {open ? <X aria-hidden="true" /> : <Menu aria-hidden="true" />}
          </button>
        </div>
      </div>
    </header>
  );
}

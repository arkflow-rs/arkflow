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

import type {MouseEvent as ReactMouseEvent, ReactNode} from 'react';
import {useEffect, useRef, useState} from 'react';
import Link from '@docusaurus/Link';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import Translate, {translate} from '@docusaurus/Translate';
import ColorModeToggle from '@theme/Navbar/ColorModeToggle';
import clsx from 'clsx';

import {LogoMark, IconGithub, IconSearch} from './icons';
import {openSearchFromHome, searchInputVisible} from './openSearch';
import {ARKFLOW_VERSION} from './homeData.generated';
import styles from './home.module.css';

const GITHUB_URL = 'https://github.com/arkflow-rs/arkflow';

/**
 * Homepage navigation. The site navbar and announcement bar are hidden on
 * the homepage (html[data-af-home], see custom.css) so the landing carries
 * the prototype's single sticky bar: transparent until scrolled, then a
 * glass surface painted on ::before only (never a filter on the bar itself
 * — a filtered ancestor would become the containing block for fixed
 * descendants). The mobile menu swaps the hamburger for an × while open.
 */
export function HomeNav(): ReactNode {
  const {i18n, siteConfig} = useDocusaurusContext();
  const [scrolled, setScrolled] = useState(false);
  const [open, setOpen] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);
  const toggleRef = useRef<HTMLButtonElement>(null);

  useEffect(() => {
    const onScroll = () => setScrolled(window.scrollY > 8);
    onScroll();
    window.addEventListener('scroll', onScroll, {passive: true});
    return () => window.removeEventListener('scroll', onScroll);
  }, []);

  useEffect(() => {
    if (!open) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setOpen(false);
        toggleRef.current?.focus();
      }
    };
    const onClick = (e: MouseEvent) => {
      const target = e.target as Node;
      if (!menuRef.current?.contains(target) && !toggleRef.current?.contains(target)) {
        setOpen(false);
      }
    };
    // Mirror the CSS breakpoint exactly; a 821px query would leave an
    // 820–821px gap where the menu stays open across a resize.
    const mobile = window.matchMedia('(max-width: 820px)');
    const onMobileChange = (e: MediaQueryListEvent) => {
      if (!e.matches) setOpen(false);
    };
    document.addEventListener('keydown', onKeyDown);
    document.addEventListener('click', onClick);
    mobile.addEventListener('change', onMobileChange);
    return () => {
      document.removeEventListener('keydown', onKeyDown);
      document.removeEventListener('click', onClick);
      mobile.removeEventListener('change', onMobileChange);
    };
  }, [open]);

  const closeMenu = () => setOpen(false);

  // Cross-locale link for this page. Docusaurus scopes siteConfig.baseUrl to
  // the current locale ('/' for the default locale, '/zh-Hans/' on the
  // translated build), so strip the current locale segment before appending
  // the target one.
  const otherLocale =
    i18n.locales.find((locale) => locale !== i18n.currentLocale) ??
    i18n.defaultLocale;
  const currentSegment =
    i18n.currentLocale === i18n.defaultLocale ? '' : `${i18n.currentLocale}/`;
  const rootBase =
    currentSegment && siteConfig.baseUrl.endsWith(currentSegment)
      ? siteConfig.baseUrl.slice(0, -currentSegment.length)
      : siteConfig.baseUrl;
  const localeHref =
    otherLocale === i18n.defaultLocale
      ? rootBase
      : `${rootBase}${otherLocale}/`;
  const localeLabel = otherLocale === 'zh-Hans' ? '中文' : 'English';

  const links = (
    <>
      <Link to="/docs/">{translate({id: 'home.nav.docs', message: 'Docs', description: 'Homepage nav link: docs'})}</Link>
      <a href="#components">{translate({id: 'home.nav.components', message: 'Components', description: 'Homepage nav link: components (in-page anchor)'})}</a>
      <Link to="/docs/develop/benchmark">{translate({id: 'home.nav.benchmarks', message: 'Benchmarks', description: 'Homepage nav link: benchmarks'})}</Link>
      <Link to="/blog">{translate({id: 'home.nav.blog', message: 'Blog', description: 'Homepage nav link: blog'})}</Link>
    </>
  );

  const openSearch = () => {
    // On the landing the theme navbar (with the search input) is hidden;
    // carry the intent to /docs and focus it there.
    if (searchInputVisible()) return;
    openSearchFromHome();
  };

  const closeAfter = (e: ReactMouseEvent) => {
    // Let the anchor default run, then collapse the menu.
    if ((e.target as HTMLElement).closest('a')) closeMenu();
  };

  return (
    <header className={clsx(styles.nav, scrolled && styles.navScrolled, open && styles.navMenuOpen)} id="top">
      <div className={clsx(styles.container, styles.navInner)}>
        <a className={styles.brand} href="#top" aria-label="ArkFlow — back to top">
          <LogoMark className={styles.brandLogo} />
          <span>ArkFlow</span>
        </a>
        <nav className={styles.navLinks} aria-label={translate({id: 'home.nav.primary', message: 'Primary', description: 'Aria label of the homepage nav'})}>
          {links}
        </nav>
        <div className={styles.navActions}>
          <button
            type="button"
            className={clsx(styles.searchBtn, !scrolled && styles.searchBtnGhost)}
            onClick={openSearch}
            aria-label={translate({
              id: 'home.nav.searchLabel',
              message: 'Search the docs (Command K)',
              description: 'Aria label of the ⌘K search trigger',
            })}>
            <IconSearch className={styles.searchBtnIcon} />
            <span className={styles.searchBtnText}>
              {translate({id: 'home.nav.search', message: 'Search…', description: 'Homepage nav search trigger text'})}
            </span>
            <kbd className={styles.searchBtnKbd} aria-hidden="true">⌘K</kbd>
          </button>
          <button
            type="button"
            className={clsx(styles.iconBtn, styles.searchIconBtn)}
            onClick={openSearch}
            aria-label={translate({
              id: 'home.nav.searchLabel',
              message: 'Search the docs (Command K)',
              description: 'Aria label of the ⌘K search trigger',
            })}>
            <IconSearch />
          </button>
          <span className={styles.version}>
            v{ARKFLOW_VERSION}
            <span className={styles.versionLicense}> · Apache-2.0</span>
          </span>
          <a className={styles.localeLink} href={localeHref} hrefLang={otherLocale}>
            {localeLabel}
          </a>
          <a
            className={clsx(styles.iconBtn, styles.githubBtn)}
            href={GITHUB_URL}
            target="_blank"
            rel="noopener"
            aria-label={translate({
              id: 'home.nav.githubAria',
              message: 'GitHub repository',
              description: 'Aria label of the homepage GitHub icon link',
            })}>
            <IconGithub />
          </a>
          <button
            ref={toggleRef}
            type="button"
            className={clsx(styles.iconBtn, styles.menuToggle)}
            aria-label={
              open
                ? translate({id: 'home.nav.closeMenu', message: 'Close navigation menu', description: 'Aria label of the open mobile menu button'})
                : translate({id: 'home.nav.openMenu', message: 'Open navigation menu', description: 'Aria label of the closed mobile menu button'})
            }
            aria-expanded={open}
            aria-controls="home-mobile-menu"
            onClick={() => setOpen((value) => !value)}>
            {open ? (
              <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth={1.7} strokeLinecap="round" aria-hidden="true">
                <path d="M6 6l12 12M18 6 6 18" />
              </svg>
            ) : (
              <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth={1.7} strokeLinecap="round" aria-hidden="true">
                <path d="M4 7h16M4 12h16M4 17h16" />
              </svg>
            )}
          </button>
          <ColorModeToggle className={styles.themeToggle} />
          <Link className={clsx(styles.btn, styles.btnPrimary, styles.btnSm)} to="/docs/get-started/quickstart">
            <Translate id="home.hero.cta.getStarted" description="Nav primary call to action">
              {'Get Started'}
            </Translate>
          </Link>
        </div>
      </div>
      <div
        ref={menuRef}
        className={styles.mobileMenu}
        id="home-mobile-menu"
        onClick={closeAfter}>
        <button
          type="button"
          className={styles.mobileSearchRow}
          onClick={() => {
            closeMenu();
            openSearch();
          }}>
          <IconSearch className={styles.searchBtnIcon} />
          <span>
            {translate({id: 'home.nav.search', message: 'Search…', description: 'Homepage nav search trigger text'})}
          </span>
          <kbd className={styles.searchBtnKbd} aria-hidden="true">⌘K</kbd>
        </button>
        {links}
        <a href={GITHUB_URL} target="_blank" rel="noopener">
          {translate({id: 'home.nav.github', message: 'GitHub', description: 'Homepage nav link: GitHub'})}
        </a>
        <span className={styles.mobileMenuMeta}>v{ARKFLOW_VERSION} · Apache-2.0</span>
      </div>
    </header>
  );
}

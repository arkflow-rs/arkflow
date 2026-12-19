// S1a acceptance screenshots (SPEC §5): real-render capture over the
// production build, three viewports × both themes for the key surfaces.
// Usage: pnpm serve (in another shell) then `node scripts/s1a-screenshots.mjs <baseUrl> <outDir>`
import {chromium} from 'playwright';

const base = process.argv[2] ?? 'http://localhost:3000';
const out = process.argv[3] ?? 'shots/s1a';

const VIEWPORTS = [
  {name: '1440', width: 1440, height: 900},
  {name: '1024', width: 1024, height: 768},
  {name: '390', width: 390, height: 844},
];

const SHOTS = [
  // [file, route, setup]
  ['reading-select-1440', '/docs/sql/select', null],
  ['space-components-1440', '/docs/components/inputs/kafka', null],
  ['quickstart-1440', '/docs/get-started/quickstart', null],
  ['hovercard-1440', '/docs/components/inputs/kafka', 'hovercard'],
  ['concepts-watermark-1440', '/docs/concepts/event-time-and-watermarks', null],
];

async function pageTheme(page, theme) {
  await page.evaluate((t) => {
    localStorage.setItem('theme', t);
    document.documentElement.setAttribute('data-theme', t);
  }, theme);
}

async function openHoverCard(page) {
  const trigger = page.locator('.af-hovercard-trigger').first();
  await trigger.hover();
  await page.waitForSelector('.af-hovercard', {timeout: 5000});
  await page.waitForTimeout(400);
}

const run = async () => {
  // Optional local override for the browser binary (see docs/DOCUMENTATION.md
// screenshots section); CI uses the default resolution.
const executablePath = process.env.PLAYWRIGHT_CHROMIUM_PATH || undefined;
const browser = await chromium.launch({executablePath});
  for (const theme of ['light', 'dark']) {
    for (const vp of VIEWPORTS) {
      const context = await browser.newContext({
        viewport: {width: vp.width, height: vp.height},
      });
      // Pre-seed the theme before any page script runs.
      await context.addInitScript(
        ([t]) => {
          try {
            localStorage.setItem('theme', t);
          } catch {}
        },
        [theme],
      );
      const page = await context.newPage();
      const routes =
        vp.name === '1440'
          ? SHOTS
          : [
              ['reading-select', '/docs/sql/select', null],
              ['space-kafka-workbench', '/docs/components/inputs/kafka', null],
            ];
      for (const [name, route, setup] of routes) {
        await page.goto(`${base}${route}`, {waitUntil: 'networkidle'});
        await pageTheme(page, theme);
        await page.waitForTimeout(500);
        if (setup === 'hovercard' && vp.name === '1440') {
          await openHoverCard(page);
        }
        await page.screenshot({
          path: `${out}/${name}-${vp.name}-${theme}.png`,
          fullPage: vp.name !== '390',
        });
        console.log(`shot ${name}-${vp.name}-${theme}`);
      }
      // 390: mobile drawer open state.
      if (vp.name === '390') {
        await page.goto(`${base}/docs/sql/select`, {waitUntil: 'networkidle'});
        await pageTheme(page, theme);
        await page.waitForTimeout(300);
        await page.screenshot({
          path: `${out}/drawer-${vp.name}-${theme}.png`,
          fullPage: false,
        });
        console.log(`shot drawer-${vp.name}-${theme}`);
      }
      await context.close();
    }
  }
  await browser.close();
};

run().catch((e) => {
  console.error(e);
  process.exit(1);
});

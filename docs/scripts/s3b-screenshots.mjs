// S3b acceptance screenshots: comparison matrix, deployment tiers, the
// industrial-IoT solution page — three viewports × both themes over the
// production build. Same DNA as s1a/s3a screenshot scripts.
// Usage: pnpm serve (elsewhere) then `node scripts/s3b-screenshots.mjs <baseUrl> <outDir>`
import {chromium} from '/opt/homebrew/lib/node_modules/@playwright/cli/node_modules/playwright/index.mjs';

const base = process.argv[2] ?? 'http://localhost:3000';
const out = process.argv[3] ?? 'shots/s3b';

const VIEWPORTS = [
  {name: '1440', width: 1440, height: 900},
  {name: '1024', width: 1024, height: 768},
  {name: '390', width: 390, height: 844},
];

const SHOTS = [
  // [file, route]
  ['comparison-matrix', '/docs/about/comparison'],
  ['deployment-tiers', '/docs/about/product-overview'],
  ['solutions-industrial-iot', '/docs/solutions/industrial-iot'],
  ['security-procurement', '/docs/operate/security'],
  ['roadmap', '/docs/about/roadmap'],
];

const run = async () => {
  const browser = await chromium.launch({
    executablePath: process.env.PLAYWRIGHT_CHROMIUM_PATH || undefined,
  });
  for (const theme of ['light', 'dark']) {
    for (const vp of VIEWPORTS) {
      const context = await browser.newContext({
        viewport: {width: vp.width, height: vp.height},
      });
      await context.addInitScript(
        ([t]) => {
          try {
            localStorage.setItem('theme', t);
          } catch {}
        },
        [theme],
      );
      const page = await context.newPage();
      for (const [name, route] of SHOTS) {
        await page.goto(`${base}${route}`, {waitUntil: 'networkidle'});
        await page.evaluate((t) => {
          localStorage.setItem('theme', t);
          document.documentElement.setAttribute('data-theme', t);
        }, theme);
        await page.waitForTimeout(600);
        await page.screenshot({
          path: `${out}/${name}-${vp.name}-${theme}.png`,
          fullPage: vp.name !== '390',
        });
        console.log(`shot ${name}-${vp.name}-${theme}`);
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

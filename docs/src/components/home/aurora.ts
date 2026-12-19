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

const TAU = Math.PI * 2;
const {PI, sin, cos, pow, max, min} = Math;
const cyan = '65,218,255';
const ice = '156,229,255';
const white = '255,255,255';
const orange = '255,134,47';
const opacity = (value: number) => min(1, max(0, value));
const color = (tone: string, alpha: number) => 'rgba(' + tone + ',' + alpha + ')';

type Stop = readonly [position: number, tone: string, alpha: number];
type Point = [x: number, y: number];
type Sheet = {
  id: string;
  density: number;
  bend: number;
  energy: number;
  colors: readonly Stop[];
  low: readonly number[];
  high: readonly number[];
  warp: readonly number[];
};
type Packet = {a: readonly number[]; z: number; v: number; c: string; r: number};

function curve(q: number, a: number, b: number, c: number, d: number): number {
  const v = 1 - q;
  return v * v * v * a + 3 * v * v * q * b + 3 * v * q * q * c + q * q * q * d;
}

/* An illuminated, doubly curved cloth. Each cross-section is a cubic
   profile, not a translated sine wave. Ribbons split, turn and overlap in
   projection; the resulting caustics are the light of adjacent fibres. */
const iris = '113,87,255';
const lilac = '194,146,255';
const sheets: readonly Sheet[] = [
  {
    id: 'polar',
    density: 229,
    bend: 1,
    energy: 1,
    colors: [
      [0, '23,62,195', 0.285],
      [0.23, '25,92,213', 0.47],
      [0.44, '17,140,255', 0.61],
      [0.58, '56,192,255', 1],
      [0.71, '109,202,255', 1],
      [0.8, '70,87,255', 0.9],
      [1, '47,49,228', 0.53],
    ],
    low: [
      -250, 458, 280, 758, 689, 710, 839, 421, 991, 128, 1056, 129, 1243, 88, 1186, 290, 1213, 528,
      1350, 546, 1530, 570, 1681, 264, 1920, 246,
    ],
    high: [
      -250, 797, 229, 529, 473, 606, 789, 523, 1081, 447, 1087, 412, 1338, 154, 1228, 396, 1430,
      355, 1479, 291, 1625, 98, 1781, 482, 1920, 508,
    ],
    warp: [
      0, 0, 40, 12, -75, 70, 32, 93, 99, 80, 0, -144, -58, 44, -96, 70, 35, -125, -18, -102, 6, -39,
      35, 0, 0, 0,
    ],
  },
  {
    id: 'twilight',
    density: 250,
    bend: 0.84,
    energy: 0.96,
    colors: [
      [0, '24,64,181', 0.28],
      [0.24, '45,60,218', 0.26],
      [0.45, '41,93,253', 0.49],
      [0.62, '74,132,255', 1],
      [0.76, iris, 1],
      [0.86, lilac, 1],
      [1, '87,53,216', 0.75],
    ],
    low: [
      -250, 754, 213, 613, 588, 575, 814, 511, 1040, 447, 1152, 278, 1406, 141, 1455, 347, 1301,
      549, 1468, 543, 1635, 537, 1710, 200, 1920, 123,
    ],
    high: [
      -250, 552, 348, 878, 461, 492, 821, 531, 1181, 570, 1195, 565, 1356, 319, 1394, 261, 1448,
      257, 1483, 271, 1645, 335, 1709, 671, 1920, 608,
    ],
    warp: [
      0, 0, -10, -53, 0, -11, 44, -19, 68, 92, 24, 145, -8, 12, 155, -32, 140, -64, 27, 6, 34, 151,
      5, -12, 0, 0,
    ],
  },
  {
    id: 'silk',
    density: 195,
    bend: 0.93,
    energy: 1,
    colors: [
      [0, '33,79,209', 0.26],
      [0.28, '38,138,255', 0.42],
      [0.47, '33,182,255', 0.69],
      [0.6, '103,224,255', 1],
      [0.69, '114,159,255', 1],
      [0.85, '123,86,255', 0.98],
      [1, lilac, 0.54],
    ],
    low: [
      -250, 516, 159, 729, 543, 679, 801, 557, 1059, 435, 981, 224, 1179, 207, 1098, 475, 1126, 730,
      1418, 546, 1564, 454, 1681, 187, 1920, 295,
    ],
    high: [
      -250, 768, 272, 463, 593, 750, 876, 494, 1043, 343, 1198, 334, 1234, 396, 1354, 602, 1300,
      729, 1501, 541, 1702, 353, 1841, 688, 1920, 694,
    ],
    warp: [
      0, 0, 0, -18, -5, 52, -3, 54, -37, 54, -77, 14, -113, 38, -52, -35, 4, -181, -3, -63, -36,
      -46, -20, -7, 0, 0,
    ],
  },
];

function profile(q: Sheet, u: number, noise = 0) {
  const t = u + 0.048 * sin(TAU * u) + 0.006 * sin(6 * PI * u);
  const bend = q.bend * 4 * t * (1 - t);
  return q.low.map(
    (v, i) => v + (q.high[i] - v) * t + q.warp[i] * bend + noise * (sin(i * 0.74 + 4 * t) + 0.2),
  );
}
function pos(a: readonly number[], t: number, out: Point) {
  const s = 4 * min(0.999999, max(0, t)),
    p = s | 0,
    i = 6 * p,
    w = s - p;
  out[0] = curve(w, a[i], a[i + 2], a[i + 4], a[i + 6]);
  out[1] = curve(w, a[i + 1], a[i + 3], a[i + 5], a[i + 7]);
}

export const auroraSketch = sheets.map((sheet) => ({
  id: sheet.id,
  colors: sheet.colors,
  strands: Array.from({length: 24}, (_, i) => {
    const a = profile(sheet, i / 23).map((coordinate) => coordinate.toFixed(1));
    return {
      d: 'M' + a.slice(0, 2).join(' ') + 'C' + a.slice(2).join(' '),
      edge: i === 0 || i === 23,
    };
  }),
}));

/**
 * One still plate plus a small packet overlay. Geometry is shared by the
 * first-paint SVG and Canvas; no worker, media request or browser API at SSR.
 */
export function mountAurora(
  container: HTMLElement,
  plate: HTMLCanvasElement,
  overlay: HTMLCanvasElement,
): {setPlaying: (value: boolean) => void; dispose: () => void} {
  const staticContext = plate.getContext('2d');
  const motionContext = overlay.getContext('2d');
  if (!staticContext || !motionContext) return {setPlaying() {}, dispose() {}};

  let seed = 3789;
  let ctx: CanvasRenderingContext2D = staticContext;
  let scale = 1,
    x0 = 0,
    y0 = 0,
    W = 0,
    H = 0;
  let elapsed = 0,
    frame = 0,
    last = 0,
    resizeTimer = 0;
  let playing = false,
    positioned = false,
    visible = false;
  let signals: Packet[] = [];
  const prev: Point = [0, 0],
    next: Point = [0, 0],
    mid: Point = [0, 0];
  const rand = () => (seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0) / 4294967296;
  const spread = () => (rand() + rand() + rand() - 1.5) / 1.5;
  const lineGrad = (x1: number, y1: number, x2: number, y2: number, stops: readonly Stop[]) => {
    const gr = ctx.createLinearGradient(x1, y1, x2, y2);
    for (const [s, c, a] of stops) gr.addColorStop(s, color(c, a));
    return gr;
  };

  function cloud(x: number, y: number, r: number, sy: number, hue: string, a: number, angle = 0) {
    ctx.save();
    ctx.translate(x, y);
    ctx.rotate(angle);
    ctx.scale(1, sy);
    const glow = ctx.createRadialGradient(0, 0, 0, 0, 0, r);
    for (const [f, l] of [
      [0, 1],
      [0.085, 0.84],
      [0.23, 0.54],
      [0.52, 0.18],
      [0.77, 0.044],
      [1, 0],
    ])
      glow.addColorStop(f, color(hue, l * a));
    ctx.fillStyle = glow;
    ctx.fillRect(-r, -r, r * 2, r * 2);
    ctx.restore();
  }

  function beam(x: number, y: number, size: number, hue: string, intensity = 1, theta = 0) {
    cloud(x, y, size * 2.8, 0.035, hue, 0.33 * intensity, theta);
    cloud(x, y, size, 1, hue, 0.33 * intensity);
    cloud(x, y, size * 0.32, 1, hue, 0.75 * intensity);
    cloud(x, y, size * 0.115, 0.75, white, intensity);
  }
  function path(a: readonly number[], stroke: CanvasGradient, alpha: number, width: number) {
    ctx.beginPath();
    ctx.moveTo(a[0], a[1]);
    for (let k = 2; k < a.length; k += 6)
      ctx.bezierCurveTo(a[k], a[k + 1], a[k + 2], a[k + 3], a[k + 4], a[k + 5]);
    ctx.lineWidth = width;
    ctx.globalAlpha = min(1, alpha);
    ctx.strokeStyle = stroke;
    ctx.stroke();
    ctx.globalAlpha = 1;
  }
  function streak(
    a: readonly number[],
    t: number,
    length: number,
    tone: string,
    size: number,
    alpha: number,
  ) {
    pos(a, t - length, prev);
    pos(a, t, next);
    pos(a, t - length * 0.5, mid);
    const [x1, y1] = prev,
      [x2, y2] = next,
      [xm, ym] = mid;
    const grad = lineGrad(x1, y1, x2, y2, [
      [0, tone, 0],
      [0.77, tone, alpha * 0.59],
      [1, white, alpha],
    ]);
    ctx.strokeStyle = grad;
    ctx.lineWidth = size;
    ctx.beginPath();
    ctx.moveTo(x1, y1);
    ctx.quadraticCurveTo(2 * xm - (x1 + x2) * 0.5, 2 * ym - (y1 + y2) * 0.5, x2, y2);
    ctx.stroke();
    if (size > 1.2) {
      cloud(x2, y2, 5, 1, tone, alpha * 0.6);
      ctx.fillStyle = color(white, alpha);
      ctx.fillRect(x2 - 0.86, y2 - 0.7, 1.72, 1.4);
    }
    return next;
  }
  function silk(q: Sheet) {
    const ramp = lineGrad(0, 0, 1610, 0, q.colors);
    for (let j = 0; j < q.density; j++) {
      const u = (j + 0.55 * rand()) / q.density;
      const edge = 1 - min(1, 6 * min(u, 1 - u));
      const grouping =
        0.27 +
        0.48 * pow(0.5 + 0.5 * cos(23 * u + q.bend * 1.8), 2) +
        0.26 * pow(0.5 + 0.5 * sin(65 * u), 3.8) +
        0.4 * edge;
      const f = profile(q, u, spread() * 1.68);
      path(f, ramp, (0.085 + pow(rand(), 2) * 0.33) * q.energy * grouping, 0.41 + rand() * 0.56);
      if (j % 2 === 0) path(f, ramp, 0.026 * grouping, 8.5);
      if (j % 13 === 0) path(f, ramp, 0.027 * grouping, 32);
      if (j % 6 === 2) {
        const t = 0.185 + 0.78 * rand();
        streak(
          f,
          t,
          0.012 + rand() * 0.055,
          j % 2 ? ice : q.id === 'twilight' ? lilac : cyan,
          0.48 + rand() * 0.43,
          0.5,
        );
      }
    }
    const edges = [0, 1, 0.028, 0.98, 0.385, 0.58, 0.742];
    for (let i = 0; i < edges.length; i++) {
      const u = edges[i],
        a = profile(q, u);
      for (const [w, o] of [
        [39, 0.034],
        [16, 0.055],
        [7, 0.08],
        [2.5, 0.14],
        [0.86, 0.72],
      ])
        path(a, ramp, (i < 2 ? 1 : 0.48) * o, w);
      for (let j = 0; j < (i < 2 ? 7 : 2); j++)
        path(
          profile(q, u + spread() * 0.014, spread() * 10),
          ramp,
          0.055 + rand() * 0.15,
          0.45 + rand() * 0.5,
        );
    }
    for (let j = 0; j < 19; j++) {
      const u = j % 2 === 0 ? rand() * 0.16 - 0.19 : 1.025 + rand() * 0.19;
      path(profile(q, u, spread() * 16), ramp, 0.05 + rand() * 0.11, 0.47);
    }
    for (let j = 0; j < 420; j++) {
      const t = 0.14 + 0.735 * rand(),
        u = rand();
      pos(profile(q, u), t, next);
      const [x, y] = next;
      const size = 0.26 + pow(rand(), 3) * 1.12;
      ctx.fillStyle = color(
        j % 6 === 0 ? white : q.id === 'twilight' ? lilac : ice,
        (0.2 + 0.6 * rand()) * opacity((x - 430) / 385),
      );
      ctx.fillRect(x + spread() * 38, y + spread() * 44, size * 1.4, size);
    }
  }
  function illuminate() {
    cloud(1159, 352, 570, 0.7, '19,60,166', 0.39, -0.7);
    cloud(948, 435, 514, 0.41, '0,95,208', 0.2, -0.71);
    cloud(1353, 374, 403, 0.74, '63,22,204', 0.38, -0.83);
    cloud(1331, 537, 317, 0.33, '94,45,201', 0.25, 0.23);
    cloud(541, 603, 576, 0.17, '21,70,182', 0.28, -0.1);
  }
  function draw() {
    const rect = container.getBoundingClientRect();
    const ratio = min(
      max(window.devicePixelRatio || 1, 1.55),
      2,
      Math.sqrt(3_200_000 / Math.max(1, rect.width * rect.height)),
    );
    W = Math.round(rect.width * ratio);
    H = Math.round(rect.height * ratio);
    if (!W || !H) return;
    if (plate.width === W && plate.height === H && positioned) return;
    positioned = true;
    [plate, overlay].forEach((c) => {
      c.width = W;
      c.height = H;
    });
    if (rect.width <= 700) {
      scale = min(W / 985, H / 735);
      x0 = W * 0.485 - 1140 * scale;
      y0 = H * 0.5 - 362 * scale;
    } else {
      scale = min(W / 1600, H / 760);
      x0 = W * 0.717 - 1140 * scale;
      y0 = H * 0.494 - 362 * scale;
    }
    seed = 3789;
    ctx = staticContext;
    ctx.setTransform(scale, 0, 0, scale, x0, y0);
    ctx.lineCap = 'round';
    ctx.save();
    ctx.globalCompositeOperation = 'lighter';
    illuminate();
    sheets.forEach(silk);
    // Fibre bloom reflected from the two closely layered folds.
    cloud(997, 441, 255, 0.22, '29,150,255', 0.3, -0.73);
    cloud(1155, 266, 175, 0.3, '52,113,255', 0.24, -1.31);
    cloud(1311, 382, 247, 0.33, '148,88,246', 0.29, -0.9);
    cloud(1218, 505, 231, 0.37, '72,86,224', 0.31, 0.82);
    const bloom = document.createElement('canvas');
    bloom.width = Math.ceil(W / 5);
    bloom.height = Math.ceil(H / 5);
    const bc = bloom.getContext('2d');
    bc?.drawImage(plate, 0, 0, bloom.width, bloom.height);
    ctx.save();
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.globalAlpha = 0.31;
    ctx.filter = 'blur(' + Math.max(3, 10 * scale) + 'px)';
    if (bc) ctx.drawImage(bloom, 0, 0, W, H);
    ctx.restore();
    const a = profile(sheets[2], 0.037),
      [px, py] = streak(a, 0.235, 0.027, orange, 1.8, 0.96);
    beam(px, py, 17, orange, 0.95, -0.36);
    ctx.globalCompositeOperation = 'source-over';
    ctx.fillStyle = '#ff933f';
    ctx.beginPath();
    ctx.arc(px, py, 3.45, 0, TAU);
    ctx.fill();
    ctx.fillStyle = '#fffbdc';
    ctx.beginPath();
    ctx.arc(px, py, 1.65, 0, TAU);
    ctx.fill();
    ctx.restore();
    signals = sheets.flatMap((q, n) =>
      Array.from({length: 17}, (_, i) => ({
        a: profile(q, rand()),
        z: rand(),
        v: 0.045 + 0.07 * rand(),
        c: i % 5 === 0 ? white : n === 1 ? lilac : ice,
        r: 0.58 + 1.11 * rand() ** 2,
      })),
    );
    ctx = motionContext;
    ctx.setTransform(scale, 0, 0, scale, x0, y0);
    render();
    container.dataset.auroraReady = 'true';
  }
  function render() {
    if (!positioned) return;
    ctx.clearRect(-x0 / scale, -y0 / scale, W / scale, H / scale);
    ctx.globalCompositeOperation = 'lighter';
    ctx.lineCap = 'round';
    for (const s of signals) {
      const t = (elapsed * s.v + s.z) % 1;
      streak(s.a, t, 0.017, s.c, s.r, 0.97 * opacity(16 * t) * opacity(16 * (1 - t)));
    }
  }

  function tick(now: number) {
    if (!last || now - last >= 1000 / 30) {
      if (last) elapsed += min(0.1, (now - last) / 1000);
      render();
      last = now;
    }
    frame = requestAnimationFrame(tick);
  }
  function sync() {
    if (frame) cancelAnimationFrame(frame);
    frame = 0;
    last = 0;
    const active = playing && positioned && visible && !document.hidden;
    container.dataset.auroraRunning = String(active);
    if (active) frame = requestAnimationFrame(tick);
  }
  function isVisible() {
    const {top, bottom} = container.getBoundingClientRect();
    return bottom > 0 && top < window.innerHeight;
  }
  function resize() {
    window.clearTimeout(resizeTimer);
    resizeTimer = window.setTimeout(() => {
      if (visible) draw();
      sync();
    }, 90);
  }

  const intersection =
    typeof IntersectionObserver === 'function'
      ? new IntersectionObserver(([entry]) => {
          visible = entry.isIntersecting;
          if (visible) draw();
          sync();
        })
      : undefined;
  const resizeObserver =
    typeof ResizeObserver === 'function' ? new ResizeObserver(resize) : undefined;
  const checkVisibility = () => {
    const current = isVisible();
    if (visible === current) return;
    visible = current;
    if (visible) draw();
    sync();
  };

  visible = isVisible();
  // Wait one paint so the SSR vector sketch can appear immediately.
  const initial = requestAnimationFrame(() => {
    if (visible) draw();
    sync();
  });
  intersection?.observe(container);
  resizeObserver?.observe(container);
  if (!intersection) window.addEventListener('scroll', checkVisibility, {passive: true});
  // Also handles device pixel ratio changes when moving between displays.
  window.addEventListener('resize', resize, {passive: true});
  document.addEventListener('visibilitychange', sync);

  return {
    setPlaying(value) {
      playing = value;
      sync();
    },
    dispose() {
      cancelAnimationFrame(initial);
      cancelAnimationFrame(frame);
      window.clearTimeout(resizeTimer);
      intersection?.disconnect();
      resizeObserver?.disconnect();
      window.removeEventListener('scroll', checkVisibility);
      window.removeEventListener('resize', resize);
      document.removeEventListener('visibilitychange', sync);
      delete container.dataset.auroraReady;
      delete container.dataset.auroraRunning;
    },
  };
}

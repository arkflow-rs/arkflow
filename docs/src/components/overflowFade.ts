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

// Scroll-affordance helper (D4/D7): marks a scrollable element's wrapper
// with data-overflow-* attributes so CSS can show edge fades only when
// there is actually more content beyond the visible box. Horizontal data
// lands on `data-overflow{,-start,-end}`, vertical on
// `data-voverflow{,-start,-end}`. The wrapper is the scroller's parent,
// which carries the ::before/::after/edge gradients in custom.css.

export function attachOverflowFade(
  scroller: HTMLElement,
  host: HTMLElement = scroller.parentElement as HTMLElement,
): () => void {
  const update = () => {
    if (!host) {
      return;
    }
    const hMax = scroller.scrollWidth - scroller.clientWidth;
    const vMax = scroller.scrollHeight - scroller.clientHeight;
    host.dataset.overflow = hMax > 1 ? 'true' : 'false';
    host.dataset.overflowStart = scroller.scrollLeft > 1 ? 'true' : 'false';
    host.dataset.overflowEnd = scroller.scrollLeft < hMax - 1 ? 'true' : 'false';
    host.dataset.voverflow = vMax > 1 ? 'true' : 'false';
    host.dataset.voverflowStart = scroller.scrollTop > 1 ? 'true' : 'false';
    host.dataset.voverflowEnd = scroller.scrollTop < vMax - 1 ? 'true' : 'false';
  };
  update();
  scroller.addEventListener('scroll', update, {passive: true});
  const observer = new ResizeObserver(update);
  observer.observe(scroller);
  for (const child of Array.from(scroller.children)) {
    observer.observe(child);
  }
  return () => {
    scroller.removeEventListener('scroll', update);
    observer.disconnect();
  };
}

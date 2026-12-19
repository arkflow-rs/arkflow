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

import {useEffect, useState} from 'react';
import type {ReactNode} from 'react';
import clsx from 'clsx';
import {
  COMPARISON_ACCESS_DATE,
  COMPARISON_DIMENSIONS,
  COMPARISON_VERSIONS,
  type ComparisonCell,
  type ComparisonDimension,
} from '@site/src/data/comparison';

// Interactive competitive matrix (S3 evaluator loop): seven closed
// dimensions × four products, rendered as the topology-figure family —
// mono type labels on the dot-grid canvas. Click a cell to open its
// detail panel with the fact's public source (URL + access date) or the
// explicit 未验证/unverified marker. Bilingual: entries carry both
// locales; the pick reads document.documentElement.lang like HoverCard.

type ProductKey = keyof ComparisonDimension['cells'];

const PRODUCTS: {key: ProductKey; name: string; note: {en: string; zh: string}}[] =
  [
    {key: 'arkflow', name: 'ArkFlow', note: {en: 'this project', zh: '本项目'}},
    {
      key: 'redpandaConnect',
      name: 'Redpanda Connect',
      note: {en: 'stream processing / ETL', zh: '流处理 / ETL'},
    },
    {
      key: 'arroyo',
      name: 'Arroyo',
      note: {en: 'streaming SQL engine', zh: '流式 SQL 引擎'},
    },
    {
      key: 'risingwave',
      name: 'RisingWave',
      note: {en: 'streaming database', zh: '流数据库'},
    },
  ];

function useLocale(): 'en' | 'zh' {
  // SSG renders the server shell before hydration: default to English so
  // static HTML matches, then re-render on mount with the real locale
  // (same source of truth as HoverCard: the html lang attribute).
  const [locale, setLocale] = useState<'en' | 'zh'>('en');
  useEffect(() => {
    const lang = document.documentElement.lang ?? 'en';
    setLocale(lang.startsWith('zh') ? 'zh' : 'en');
  }, []);
  return locale;
}

export default function ComparisonMatrix(): ReactNode {
  const locale = useLocale();
  const [selected, setSelected] = useState<{
    dimension: ComparisonDimension;
    product: ProductKey;
  } | null>(null);

  const pick = (b: {en: string; zh: string}) => b[locale];
  const selectedCell: ComparisonCell | null = selected
    ? selected.dimension.cells[selected.product]
    : null;

  return (
    <div className="af-cmp">
      <div
        className="af-cmp__grid"
        role="table"
        aria-label={locale === 'zh' ? '竞品对照矩阵' : 'Competitive matrix'}>
        <div className="af-cmp__row af-cmp__row--head" role="row">
          <div className="af-cmp__dim" role="columnheader">
            {locale === 'zh' ? '维度' : 'Dimension'}
          </div>
          {PRODUCTS.map((p) => (
            <div className="af-cmp__prod" role="columnheader" key={p.key}>
              <div className="af-cmp__prod-name">
                {p.name}
                {p.key === 'arkflow' && (
                  <span className="af-cmp__prod-accent">●</span>
                )}
              </div>
              <div className="af-cmp__prod-note">{pick(p.note)}</div>
              <div className="af-cmp__prod-ver">
                {COMPARISON_VERSIONS[p.key]}
              </div>
            </div>
          ))}
        </div>

        {COMPARISON_DIMENSIONS.map((dim) => (
          <div className="af-cmp__row" role="row" key={dim.id}>
            <div className="af-cmp__dim" role="rowheader">
              <span className="af-cmp__dim-label">{pick(dim.label)}</span>
            </div>
            {PRODUCTS.map((p) => {
              const cell = dim.cells[p.key];
              const isSel =
                selected?.dimension.id === dim.id && selected?.product === p.key;
              return (
                <button
                  type="button"
                  role="cell"
                  key={p.key}
                  className={clsx(
                    'af-cmp__cell',
                    isSel && 'af-cmp__cell--sel',
                    cell.source === null && 'af-cmp__cell--unverified',
                    p.key === 'arkflow' && 'af-cmp__cell--self',
                  )}
                  onClick={() => setSelected({dimension: dim, product: p.key})}
                  aria-pressed={isSel}
                  title={pick(cell.chip)}>
                  <span className="af-cmp__chip">{pick(cell.chip)}</span>
                  {cell.source === null && (
                    <span className="af-cmp__uv">
                      {locale === 'zh' ? '未验证' : 'unverified'}
                    </span>
                  )}
                </button>
              );
            })}
          </div>
        ))}
      </div>

      <div className="af-cmp__panel" aria-live="polite">
        {selected && selectedCell ? (
          <>
            <div className="af-cmp__panel-head">
              <span className="af-cmp__panel-dim">
                {pick(selected.dimension.label)}
              </span>
              <span className="af-cmp__panel-prod">
                {PRODUCTS.find((p) => p.key === selected.product)?.name}
              </span>
            </div>
            <p className="af-cmp__panel-detail">{pick(selectedCell.detail)}</p>
            {selectedCell.source ? (
              <p className="af-cmp__panel-src">
                {locale === 'zh' ? '来源：' : 'Source: '}
                <a
                  href={selectedCell.source.url}
                  target="_blank"
                  rel="noopener noreferrer">
                  {selectedCell.source.label}
                </a>
                {' · '}
                {locale === 'zh' ? '访问日期' : 'accessed'}{' '}
                {selectedCell.source.date}
              </p>
            ) : (
              <p className="af-cmp__panel-src af-cmp__panel-src--uv">
                {locale === 'zh'
                  ? '未验证——公开材料中未能核实，不做猜测。'
                  : 'Unverified — could not be confirmed from public materials; not guessed.'}
              </p>
            )}
          </>
        ) : (
          <p className="af-cmp__panel-empty">
            {locale === 'zh'
              ? '点击任意格子查看事实与来源（URL + 访问日期）。'
              : 'Click any cell for the fact and its source (URL + access date).'}
          </p>
        )}
      </div>

      <p className="af-cmp__foot">
        {locale === 'zh'
          ? `对比时点 ${COMPARISON_ACCESS_DATE}；事实仅取自各家公开文档与仓库，无法核实的格子标"未验证"。各产品定位不同，本矩阵陈述差异，不作优劣评判。`
          : `Facts current as of ${COMPARISON_ACCESS_DATE}; taken only from each project's public docs and repositories, unverifiable cells are marked unverified. Products serve different goals — the matrix states differences, not rankings.`}
      </p>
    </div>
  );
}

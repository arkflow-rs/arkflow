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

import {useCallback, useEffect, useMemo, useRef, useState} from 'react';
import type {ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import clsx from 'clsx';
import data from '@site/src/data/api-workbench.generated.json';

// Stripe-style two-column interactive API reference (SPEC §4.4). Everything
// renders from `api-workbench.generated.json` — reshaped at build time from
// docs/reference/openapi.json (the router-derived single source of truth);
// no route is hand-written here. The right column is a continuous run of
// endpoint sections (sticky section headers, anchor deep links); the left
// rail mirrors it with plane filter chips + a grouped endpoint tree with
// scrollspy. When openapi.json grows `components.schemas`, the schema tree
// with inline $ref expansion lights up automatically — until then the
// section stays out (honest absence, no fabricated shapes).

type Method = 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE';

// Reshaped from openapi.json by generate-api-workbench-data.mjs: each
// operation carries its real request/response schemas and examples from the
// Rust registry ($refs are pre-resolved one level).
interface ParameterDoc {
  name: string;
  in: string;
  required: boolean;
  schema: Record<string, unknown> | null;
  example: unknown;
}

interface RequestBodyDoc {
  schema: Record<string, unknown> | null;
  example: unknown;
}

interface ResponseDoc {
  status: string;
  description: string;
  contentType: string;
  schema: Record<string, unknown> | null;
  example: unknown;
}

interface Endpoint {
  id: string;
  method: Method;
  path: string;
  summary: string;
  params: string[];
  parameters: ParameterDoc[];
  request: RequestBodyDoc | null;
  responses: ResponseDoc[];
}

interface Group {
  tag: string;
  id: string;
  label: string;
  endpoints: Endpoint[];
}

const apiData = data as unknown as {
  basePath: string;
  totals: {paths: number; operations: number};
  schemas: Record<string, unknown> | null;
  groups: Group[];
};

const METHOD_CLASS: Record<Method, string> = {
  GET: 'af-apibadge--get',
  POST: 'af-apibadge--post',
  PUT: 'af-apibadge--put',
  PATCH: 'af-apibadge--patch',
  DELETE: 'af-apibadge--delete',
};

const EXAMPLE_HOST = 'http://127.0.0.1:9425';

function fillParams(path: string): string {
  // Deterministic sample values for path templates — documented placeholders,
  // not fabricated API data.
  return path.replace(/\{(\w+)\}/g, (_, name) => `<${name}>`);
}

function curlExample(endpoint: Endpoint): string {
  const url = `${EXAMPLE_HOST}${apiData.basePath}${fillParams(endpoint.path)}`;
  return `curl -X ${endpoint.method} ${url} \\\n  -H "Authorization: Bearer <operator-token>"`;
}

function pythonExample(endpoint: Endpoint): string {
  const url = `${EXAMPLE_HOST}${apiData.basePath}${fillParams(endpoint.path)}`;
  const method = endpoint.method.toLowerCase();
  const fn = method === 'delete' ? 'delete' : method === 'get' ? 'get' : 'post';
  return `import requests\n\nresp = requests.${fn}(\n    "${url}",\n    headers={"Authorization": "Bearer <operator-token>"},\n)\nprint(resp.status_code, resp.json())`;
}

function planeLabel(id: string): string {
  const group = apiData.groups.find((g) => g.id === id);
  return group?.label ?? id;
}

export default function ApiWorkbench(): ReactNode {
  const [plane, setPlane] = useState<string>('all');
  const [activeId, setActiveId] = useState<string | null>(null);
  const [mobileOpen, setMobileOpen] = useState(false);
  const contentRef = useRef<HTMLDivElement>(null);

  const groups = useMemo(
    () => (plane === 'all' ? apiData.groups : apiData.groups.filter((g) => g.id === plane)),
    [plane],
  );

  // Scrollspy: the section nearest the top of the scrollport wins, read
  // live from scroll position (rAF-throttled). The highlight travels
  // through intermediate endpoints during a smooth jump — that tracking
  // is the point: an IntersectionObserver-based spy lit sections the
  // scroll had already left, so after a jump the tree kept showing a
  // neighbor for ~1.5s. Endpoints near the content bottom never reach
  // the pane top (scroll clamps), so a clicked-endpoint lock would
  // disagree with the viewport forever; position is the only truth.
  useEffect(() => {
    const host = contentRef.current;
    if (!host) {
      return undefined;
    }
    const compute = () => {
      const top = host.getBoundingClientRect().top;
      let best: string | null = null;
      let bestTop = Number.POSITIVE_INFINITY;
      for (const section of host.querySelectorAll<HTMLElement>('section[id]')) {
        const t = section.getBoundingClientRect().top - top;
        if (t >= -30 && t < bestTop) {
          bestTop = t;
          best = section.id;
        }
      }
      if (best) {
        setActiveId(best);
      }
    };
    let frame = 0;
    const onScroll = () => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(compute);
    };
    host.addEventListener('scroll', onScroll, {passive: true});
    compute();
    return () => {
      cancelAnimationFrame(frame);
      host.removeEventListener('scroll', onScroll);
    };
  }, [plane]);

  const jump = useCallback((id: string) => {
    setMobileOpen(false);
    // Instant feedback; the scroll listener above keeps the highlight
    // honest with the viewport from the first scroll event on.
    setActiveId(id);
    const host = contentRef.current;
    const section = document.getElementById(id);
    if (host && section) {
      // Long jumps scroll instantly: a multi-thousand-px smooth flight
      // outlives any reasonable settle window and leaves the highlight
      // trailing the viewport by whole sections mid-flight. Adjacent
      // hops keep the smooth glide.
      const delta = Math.abs(
        section.getBoundingClientRect().top - host.getBoundingClientRect().top,
      );
      const behavior: ScrollBehavior = delta > host.clientHeight * 1.5 ? 'auto' : 'smooth';
      section.scrollIntoView({behavior, block: 'start'});
    }
    // Convergence poll: a smooth scroll can end without a final scroll
    // event reaching the listener (coalesced/throttled), leaving the
    // highlight one section behind. Re-sync for two seconds after every
    // jump so the tree always converges on the resting position.
    let ticks = 0;
    const poll = setInterval(() => {
      host?.dispatchEvent(new Event('scroll'));
      if (++ticks >= 8) {
        clearInterval(poll);
      }
    }, 250);
  }, []);

  return (
    <div className="af-apiwb" data-plane={plane}>
      {/* left rail: filters + endpoint tree */}
      <aside className="af-apiwb__rail">
        <div className="af-apiwb__filters" role="group" aria-label="Filter by plane">
          <button
            type="button"
            className={clsx('af-apiwb__chip', plane === 'all' && 'af-apiwb__chip--active')}
            onClick={() => setPlane('all')}>
            {translate({id: 'af.apiwb.all', message: 'All', description: 'API workbench plane filter: all'})}
          </button>
          {apiData.groups.map((group) => (
            <button
              key={group.id}
              type="button"
              className={clsx('af-apiwb__chip', plane === group.id && 'af-apiwb__chip--active')}
              onClick={() => setPlane(group.id)}>
              {group.label}
            </button>
          ))}
        </div>
        <nav className="af-apiwb__tree" aria-label="Endpoints">
          {groups.map((group) => (
            <div key={group.id} className="af-apiwb__treegroup">
              <div className="af-apiwb__treegrouplabel">{group.label}</div>
              {group.endpoints.map((endpoint) => (
                <button
                  key={endpoint.id}
                  type="button"
                  className={clsx('af-apiwb__treeitem', activeId === endpoint.id && 'af-apiwb__treeitem--active')}
                  onClick={() => jump(endpoint.id)}>
                  <span className={clsx('af-apibadge', METHOD_CLASS[endpoint.method])}>{endpoint.method}</span>
                  <span className="af-apiwb__treepath">{endpoint.path}</span>
                </button>
              ))}
            </div>
          ))}
        </nav>
        {apiData.schemas ? (
          <div className="af-apiwb__treegroup">
            <div className="af-apiwb__treegrouplabel">
              {translate({id: 'af.apiwb.schemas', message: 'SCHEMAS', description: 'API workbench schema tree heading'})}
            </div>
            {Object.keys(apiData.schemas).map((name) => (
              <details key={name} className="af-apiwb__schema">
                <summary>{name}</summary>
                <pre className="af-apiwb__cmd">{JSON.stringify(apiData.schemas![name], null, 2)}</pre>
              </details>
            ))}
          </div>
        ) : null}
      </aside>

      {/* mobile endpoint dropdown */}
      <details className="af-apiwb__mobiledropdown" open={mobileOpen} onToggle={(e) => setMobileOpen((e.target as HTMLDetailsElement).open)}>
        <summary>
          {translate({id: 'af.apiwb.jump', message: 'Jump to endpoint…', description: 'API workbench mobile endpoint dropdown'})}
          {activeId && <span className="af-apiwb__mobilecurrent">{activeId.replace(/^[a-z]+-/, '')}</span>}
        </summary>
        <div className="af-apiwb__mobilelist">
          {groups.map((group) => (
            <div key={group.id}>
              <div className="af-apiwb__treegrouplabel">{group.label}</div>
              {group.endpoints.map((endpoint) => (
                <button
                  key={endpoint.id}
                  type="button"
                  className="af-apiwb__mobileitem"
                  onClick={() => jump(endpoint.id)}>
                  <span className={clsx('af-apibadge', METHOD_CLASS[endpoint.method])}>{endpoint.method}</span>
                  {endpoint.path}
                </button>
              ))}
            </div>
          ))}
        </div>
      </details>

      {/* right column: one section per operation */}
      <div className="af-apiwb__content" ref={contentRef}>
        {groups.map((group) => (
          <div key={group.id} className="af-apiwb__planeblock">
            <h2 className="af-apiwb__planeheading">{group.label}</h2>
            {group.endpoints.map((endpoint) => (
              <section key={endpoint.id} id={endpoint.id} className="af-apiwb__section">
                <div className="af-apiwb__eptitle">
                  <span className={clsx('af-apibadge', METHOD_CLASS[endpoint.method])}>{endpoint.method}</span>
                  <code className="af-apiwb__eppath">
                    {apiData.basePath}
                    {endpoint.path}
                  </code>
                </div>
                <p className="af-apiwb__epsummary">{endpoint.summary}</p>
                {(endpoint.parameters.length > 0 || endpoint.request) && (
                  <div className="af-apiwb__params">
                    {endpoint.parameters.map((param) => (
                      <div key={`${param.in}-${param.name}`} className="af-param">
                        <div className="af-param__row">
                          <div className="af-param__name">
                            <code>{param.name}</code>
                            <span className="af-param__type">
                              {param.schema?.type as string | undefined ?? 'string'} ({param.in})
                            </span>
                          </div>
                          <div className="af-param__detail">
                            {param.required && (
                              <span className="af-param__badge af-param__badge--required">
                                {translate({id: 'af.apiwb.required', message: 'required', description: 'Path parameter required badge'})}
                              </span>
                            )}
                            {param.example !== null && param.example !== undefined && (
                              <span className="af-param__badge">example: {JSON.stringify(param.example)}</span>
                            )}
                          </div>
                        </div>
                      </div>
                    ))}
                    {endpoint.request && (
                      <details className="af-apiwb__schema" open>
                        <summary>Request body (application/json)</summary>
                        {endpoint.request.schema && (
                          <pre className="af-apiwb__cmd">{JSON.stringify(endpoint.request.schema, null, 2)}</pre>
                        )}
                        {endpoint.request.example !== null && endpoint.request.example !== undefined && (
                          <>
                            <div className="af-param__detail">Example request:</div>
                            <pre className="af-apiwb__cmd">{JSON.stringify(endpoint.request.example, null, 2)}</pre>
                          </>
                        )}
                      </details>
                    )}
                  </div>
                )}
                {endpoint.responses.length > 0 && (
                  <div className="af-apiwb__params">
                    {endpoint.responses.map((response) => (
                      <details key={response.status} className="af-apiwb__schema">
                        <summary>
                          {response.status === 'default' ? 'Error (default)' : `Response ${response.status}`} — {response.description}
                        </summary>
                        {response.schema && (
                          <pre className="af-apiwb__cmd">{JSON.stringify(response.schema, null, 2)}</pre>
                        )}
                        {response.example !== null && response.example !== undefined && (
                          <>
                            <div className="af-param__detail">Example response ({response.contentType}):</div>
                            <pre className="af-apiwb__cmd">
                              {typeof response.example === 'string' && response.contentType !== 'application/json'
                                ? response.example
                                : JSON.stringify(response.example, null, 2)}
                            </pre>
                          </>
                        )}
                      </details>
                    ))}
                  </div>
                )}
                <div className="af-apiwb__examples">
                  <details className="af-apiwb__example" open>
                    <summary>cURL</summary>
                    <pre className="af-apiwb__cmd">{curlExample(endpoint)}</pre>
                  </details>
                  <details className="af-apiwb__example">
                    <summary>Python</summary>
                    <pre className="af-apiwb__cmd">{pythonExample(endpoint)}</pre>
                  </details>
                </div>
                <div className="af-apiwb__staticnote">
                  {translate({
                    id: 'af.apiwb.staticNote',
                    message: 'Static reference — live execution opens when the console connects to the control plane (S3). Request/response schemas and examples render inline above, straight from openapi.json.',
                    description: 'Honest S2 static-example note on the API workbench',
                  })}
                </div>
              </section>
            ))}
          </div>
        ))}
      </div>
    </div>
  );
}

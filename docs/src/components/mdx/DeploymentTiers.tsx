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

// The four deployment tiers (S3 evaluator loop), drawn as custom SVG on
// the topology-figure canvas: mono 11px labels, rounded node cards,
// solid strokes for data paths, dashed strokes for control/observation.
// Static SVG — no runtime dependencies; CSS variables keep it theme-safe.

type Bilingual = {en: string; zh: string};

interface Tier {
  id: string;
  name: string;
  tagline: Bilingual;
  when: Bilingual;
  svg: ReactNode;
}

const S = {
  node: 'af-deploy__node',
  nodeAccent: 'af-deploy__node af-deploy__node--accent',
  nodeSide: 'af-deploy__node af-deploy__node--side',
  data: 'af-deploy__edge',
  control: 'af-deploy__edge af-deploy__edge--control',
  label: 'af-deploy__label',
  labelFaint: 'af-deploy__label af-deploy__label--faint',
};

function Txt({
  x,
  y,
  children,
  className = S.label,
  anchor = 'middle',
}: {
  x: number;
  y: number;
  children: string;
  className?: string;
  anchor?: 'start' | 'middle' | 'end';
}): ReactNode {
  return (
    <text x={x} y={y} className={className} textAnchor={anchor}>
      {children}
    </text>
  );
}

function Box({
  x,
  y,
  w,
  h,
  cls,
}: {
  x: number;
  y: number;
  w: number;
  h: number;
  cls: string;
}): ReactNode {
  return <rect x={x} y={y} width={w} height={h} rx={6} className={cls} />;
}

const TIERS: Tier[] = [
  {
    id: 'standalone',
    name: 'Standalone binary',
    tagline: {en: 'one process, one YAML', zh: '一个进程，一份 YAML'},
    when: {
      en: 'Laptops, edge boxes, single-server ingestion. The whole engine is one static binary — no cluster to run, nothing to operate.',
      zh: '笔记本、边缘盒子、单服务器接入。整个引擎就是一个静态二进制——没有集群要跑，没有东西要运维。',
    },
    svg: (
      <svg viewBox="0 0 300 170" role="img" aria-label="standalone deployment">
        <Box x={90} y={18} w={120} h={34} cls={S.nodeAccent} />
        <Txt x={150} y={39}>
          arkflow
        </Txt>
        <path d="M110 52 L110 74" className={S.data} />
        <Box x={60} y={74} w={180} h={30} cls={S.node} />
        <Txt x={150} y={93}>
          config.yaml
        </Txt>
        <path d="M110 104 L110 126" className={S.data} />
        <Box x={60} y={126} w={180} h={30} cls={S.nodeSide} />
        <Txt x={150} y={145}>
          WAL / state / checkpoints
        </Txt>
        <Txt x={262} y={93} className={S.labelFaint} anchor="start">
          ./data
        </Txt>
        <path d="M240 89 L252 89" className={S.control} />
      </svg>
    ),
  },
  {
    id: 'docker',
    name: 'Container',
    tagline: {en: 'one container, one volume', zh: '一个容器，一个卷'},
    when: {
      en: 'Docker Compose stacks, VM fleets, air-gapped installs. Same binary, published multi-arch image; a named volume carries the durable paths.',
      zh: 'Docker Compose 栈、虚机机群、气隙安装。同一二进制，发布的多架构镜像；命名卷承载持久路径。',
    },
    svg: (
      <svg viewBox="0 0 300 170" role="img" aria-label="docker deployment">
        <Box x={70} y={14} w={160} h={104} cls={S.node} />
        <Txt x={150} y={32}>
          container
        </Txt>
        <Box x={86} y={42} w={128} h={28} cls={S.nodeAccent} />
        <Txt x={150} y={60}>
          arkflow:0.6.0
        </Txt>
        <Box x={86} y={78} w={128} h={28} cls={S.nodeSide} />
        <Txt x={150} y={96}>
          /app/etc/config.yaml
        </Txt>
        <path d="M110 118 L110 136" className={S.data} />
        <Box x={70} y={136} w={160} h={26} cls={S.nodeSide} />
        <Txt x={150} y={153}>
          volume: /app/data
        </Txt>
        <Txt x={262} y={60} className={S.labelFaint} anchor="start">
          :8080
        </Txt>
        <path d="M230 56 L252 56" className={S.control} />
      </svg>
    ),
  },
  {
    id: 'kubernetes',
    name: 'Kubernetes',
    tagline: {en: 'deployments + pvc', zh: 'Deployment + PVC'},
    when: {
      en: 'Teams already on Kubernetes. One Deployment per engine node, probes on the observability listener, state on a PVC or an S3 backend so pod restarts recover.',
      zh: '已经在 Kubernetes 上的团队。每个引擎节点一个 Deployment，探针打在可观测性监听器上，状态落 PVC 或 S3 后端，pod 重启即可恢复。',
    },
    svg: (
      <svg viewBox="0 0 300 170" role="img" aria-label="kubernetes deployment">
        <Box x={40} y={14} w={100} h={30} cls={S.node} />
        <Txt x={90} y={33}>
          configmap
        </Txt>
        <Box x={160} y={14} w={100} h={30} cls={S.node} />
        <Txt x={210} y={33}>
          service :8080
        </Txt>
        <path d="M90 44 L90 66" className={S.control} />
        <path d="M210 44 L210 66" className={S.control} />
        <Box x={60} y={66} w={180} h={52} cls={S.nodeAccent} />
        <Txt x={150} y={86}>
          deployment / pod
        </Txt>
        <Txt x={150} y={104} className={S.labelFaint}>
          arkflow --config /app/etc/config.yaml
        </Txt>
        <path d="M150 118 L150 136" className={S.data} />
        <Box x={60} y={136} w={180} h={26} cls={S.nodeSide} />
        <Txt x={150} y={153}>
          pvc / object store
        </Txt>
      </svg>
    ),
  },
  {
    id: 'fleet',
    name: 'Hub–Agent fleet',
    tagline: {en: 'control plane + N nodes', zh: '控制面 + N 节点'},
    when: {
      en: 'Many nodes as one fleet: submit jobs over the API, place them across nodes, recover with generations and checkpoints. The data plane (node↔node shuffle) is opt-in per edge.',
      zh: '多节点当一个机群管：经 API 提交作业，跨节点放置，靠代际与检查点恢复。数据面（节点间 shuffle）按边选择性开启。',
    },
    svg: (
      <svg viewBox="0 0 300 170" role="img" aria-label="hub agent fleet">
        <Box x={100} y={12} w={100} h={32} cls={S.nodeAccent} />
        <Txt x={150} y={26}>
          hub
        </Txt>
        <Txt x={150} y={39} className={S.labelFaint}>
          api :8080 · console
        </Txt>
        <path d="M150 44 L150 62" className={S.control} />
        <path d="M150 62 L70 78" className={S.control} />
        <path d="M150 62 L150 78" className={S.control} />
        <path d="M150 62 L230 78" className={S.control} />
        <Box x={30} y={78} w={80} h={30} cls={S.node} />
        <Txt x={70} y={97}>
          agent a
        </Txt>
        <Box x={110} y={78} w={80} h={30} cls={S.node} />
        <Txt x={150} y={97}>
          agent b
        </Txt>
        <Box x={190} y={78} w={80} h={30} cls={S.node} />
        <Txt x={230} y={97}>
          agent c
        </Txt>
        <path d="M70 78 L150 78" className={S.control} markerEnd="" />
        <path d="M150 108 L150 126" className={S.data} />
        <Box x={60} y={126} w={180} h={30} cls={S.nodeSide} />
        <Txt x={150} y={141}>
          jobs · checkpoints · wal
        </Txt>
        <Txt x={150} y={153} className={S.labelFaint}>
          sources → sinks on every node
        </Txt>
      </svg>
    ),
  },
];

function useLocale(): 'en' | 'zh' {
  const [locale, setLocale] = useState<'en' | 'zh'>('en');
  useEffect(() => {
    const lang = document.documentElement.lang ?? 'en';
    setLocale(lang.startsWith('zh') ? 'zh' : 'en');
  }, []);
  return locale;
}

export default function DeploymentTiers(): ReactNode {
  const locale = useLocale();
  const [active, setActive] = useState('standalone');
  const tier = TIERS.find((t) => t.id === active) ?? TIERS[0];

  return (
    <div className="af-deploy">
      <div className="af-deploy__tabs" role="tablist">
        {TIERS.map((t) => (
          <button
            key={t.id}
            type="button"
            role="tab"
            aria-selected={t.id === active}
            className={clsx(
              'af-deploy__tab',
              t.id === active && 'af-deploy__tab--active',
            )}
            onClick={() => setActive(t.id)}>
            <span className="af-deploy__tab-name">{t.name}</span>
            <span className="af-deploy__tab-tag">
              {locale === 'zh' ? t.tagline.zh : t.tagline.en}
            </span>
          </button>
        ))}
      </div>

      <figure className="af-deploy__figure">
        <div className="af-deploy__canvas">{tier.svg}</div>
        <figcaption className="af-deploy__caption">
          <strong>{tier.name}</strong>
          {' — '}
          {locale === 'zh' ? tier.when.zh : tier.when.en}
        </figcaption>
      </figure>
    </div>
  );
}

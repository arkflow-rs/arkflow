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

import type {ComponentType} from 'react';
import ControlPlaneScreenshot from '@site/src/components/docs/ControlPlaneScreenshot';
import MDXComponentsOriginal from '@theme-original/MDXComponents';
import type MDXComponentsType from '@theme/MDXComponents';
import Steps, {Step} from '@site/src/components/mdx/Steps';
import CodeGroup from '@site/src/components/mdx/CodeGroup';
import ParamField from '@site/src/components/mdx/ParamField';
import HoverCard from '@site/src/components/mdx/HoverCard';
import ComparisonMatrix from '@site/src/components/mdx/ComparisonMatrix';
import DeploymentTiers from '@site/src/components/mdx/DeploymentTiers';
import Topology, {
  TopologyCard,
  StateDot,
  LaneBadge,
} from '@site/src/components/mdx/Topology';
import {
  Workbench,
  WorkbenchMain,
  WorkbenchPanel,
} from '@site/src/components/mdx/Workbench';
import FirstPipeline, {QuickstartSql} from '@site/src/components/docs/FirstPipeline';
import TrackGrid, {
  TrackMark,
} from '@site/src/components/docs/Tracks';
import HomeSpaceRow from '@site/src/components/docs/HomeSpaceRow';
import Playground from '@site/src/components/playground/Playground';
import ConceptScope from '@site/src/components/mdx/ConceptScopeTag';
import ScrollTutorial, {
  TutorialStep,
} from '@site/src/components/mdx/ScrollTutorial';
import {
  ApiWorkbenchTag as ApiWorkbench,
  ComponentExplorerTag as ComponentExplorer,
} from '@site/src/components/reference/LazyShells';

// Wrapping swizzle: registers the S1 MDX component family site-wide so
// markdown authors use <Steps>/<CodeGroup>/<ParamField>/<HoverCard>/
// <Topology>/... without per-file imports. All components are inert
// until a page references them, and the hover-card body is a lazy chunk.

const MDXComponents = {
  ...(MDXComponentsOriginal as unknown as Record<string, ComponentType<any>>),
  ControlPlaneScreenshot,
  Steps,
  Step,
  CodeGroup,
  ParamField,
  HoverCard,
  ComparisonMatrix,
  DeploymentTiers,
  Topology,
  TopologyCard,
  StateDot,
  LaneBadge,
  Workbench,
  WorkbenchMain,
  WorkbenchPanel,
  FirstPipeline,
  QuickstartSql,
  TrackGrid,
  TrackMark,
  HomeSpaceRow,
  Playground,
  ConceptScope,
  ScrollTutorial,
  TutorialStep,
  ApiWorkbench,
  ComponentExplorer,
} as unknown as typeof MDXComponentsType;

export default MDXComponents;

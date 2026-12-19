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

// Workbench layout slots (SPEC §1.3): a workbench page declares
// `layout: workbench` in front matter and wraps its MDX body once —
// narrative flow in <WorkbenchMain>, sticky code/schema panel in
// <WorkbenchPanel>. One source file drives both columns; below 1200px
// the CSS stacks the panel back into the reading flow. The grid
// auto-places the two slots into the 55%/45% columns.

export function Workbench({
  children,
}: {
  children: ReactNode;
}): ReactNode {
  return <div className="af-workbench">{children}</div>;
}

export function WorkbenchMain({children}: {children: ReactNode}): ReactNode {
  return <div className="af-workbench__main">{children}</div>;
}

export function WorkbenchPanel({children}: {children: ReactNode}): ReactNode {
  return <div className="af-workbench__panel">{children}</div>;
}

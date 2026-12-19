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

import {Children, cloneElement, isValidElement} from 'react';
import type {ReactElement, ReactNode} from 'react';
import clsx from 'clsx';

// <Steps> vertical step rail (SPEC §2.1): numbered circles on a 1.5px
// track, title + body per step. Replaces scattered ### headings in
// tutorials. Usage:
//   <Steps><Step title="...">body</Step>...</Steps>
// Numbers are derived from the child position; `done` marks a completed
// step (accent disc with a check).

export function Step({
  index,
  title,
  done,
  children,
}: {
  index: number;
  title: string;
  done?: boolean;
  children: ReactNode;
}): ReactNode {
  return (
    <div className={clsx('af-steps__step', done && 'af-steps__step--done')}>
      <div className="af-steps__num" aria-hidden="true">
        {done ? '✓' : index}
      </div>
      <div className="af-steps__content">
        <div className="af-steps__title">{title}</div>
        <div className="af-steps__body">{children}</div>
      </div>
    </div>
  );
}

export default function Steps({children}: {children: ReactNode}): ReactNode {
  return (
    <div className="af-steps">
      {Children.map(children, (child, i) => {
        if (!isValidElement(child)) {
          return child;
        }
        const element = child as ReactElement<{index?: number}>;
        return cloneElement(element, {index: element.props.index ?? i + 1});
      })}
    </div>
  );
}

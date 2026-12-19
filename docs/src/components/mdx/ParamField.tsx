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

// <ParamField> parameter definition card (SPEC §2.4): 220px mono name
// column + flowing detail at >=1024px, single column below. Replaces
// >3-column parameter table walls.

export interface ParamFieldProps {
  /** Parameter name, rendered mono-bold. */
  name: string;
  /** Type annotation, mono, muted. */
  type?: string;
  /** Renders the alarm-outlined `required` badge. */
  required?: boolean;
  /** Renders a `default: <value>` pill. */
  default?: string;
  /** Renders a `since: <version>` pill. */
  since?: string;
  /** Description body (may contain inline markdown). */
  children?: ReactNode;
}

export default function ParamField({
  name,
  type,
  required,
  default: defaultValue,
  since,
  children,
}: ParamFieldProps): ReactNode {
  return (
    <div className="af-param">
      <div className="af-param__row">
        <div className="af-param__name">
          <code>{name}</code>
          {type && <span className="af-param__type">{type}</span>}
          {(required || defaultValue !== undefined || since) && (
            <span className="af-param__badges">
              {required && <span className="af-param__badge--required">required</span>}
              {defaultValue !== undefined && (
                <span className="af-param__badge--pill">default: {defaultValue}</span>
              )}
              {since && <span className="af-param__badge--pill">since: {since}</span>}
            </span>
          )}
        </div>
        <div className="af-param__detail">{children}</div>
      </div>
    </div>
  );
}

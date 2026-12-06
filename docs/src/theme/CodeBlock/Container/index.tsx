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

import React, {
  isValidElement,
  useEffect,
  useRef,
  type ComponentPropsWithoutRef,
  type ReactNode,
} from 'react';
import {translate} from '@docusaurus/Translate';
import Container from '@theme-original/CodeBlock/Container';

type Props = {as?: 'div' | 'pre'} & ComponentPropsWithoutRef<'div'>;

// Wrapping swizzle of CodeBlock/Container: forwards the fence's language as a
// data attribute, mounts the terminal-bar language label on untitled blocks
// and adds the direction-D footer (line count + copy receipt). No code-block
// context hook here: Container also renders for JSX <pre> content outside the
// CodeBlock context provider, so the language is parsed from the className
// the MDX pipeline attaches.

function languageFromClassName(className?: string): string | undefined {
  return className
    ?.split(' ')
    .find((cls) => cls.startsWith('language-'))
    ?.slice('language-'.length);
}

function hasTitleChild(children: ReactNode): boolean {
  return React.Children.toArray(children).some((child) => {
    if (!isValidElement(child)) {
      return false;
    }
    const className: unknown = (child.props as {className?: unknown}).className;
    return typeof className === 'string' && className.startsWith('codeBlockTitle');
  });
}

function CodeFoot({language}: {language: string}): ReactNode {
  const linesRef = useRef<HTMLSpanElement>(null);
  const receiptRef = useRef<HTMLSpanElement>(null);

  useEffect(() => {
    const linesEl = linesRef.current;
    const receiptEl = receiptRef.current;
    const block = linesEl?.closest('.theme-code-block');
    if (!block || !linesEl || !receiptEl) {
      return;
    }

    const code = block.querySelector('pre code');
    // Prism renders one span.token-line per source line with no newline text
    // nodes between them, so count elements rather than splitting textContent.
    const lineCount = code
      ? code.querySelectorAll(':scope > .token-line').length
      : 0;
    linesEl.textContent =
      lineCount === 1
        ? translate({
            id: 'af.code.line',
            message: '1 line',
            description: 'Code block footer: one line',
          })
        : translate(
            {
              id: 'af.code.lines',
              message: '{count} lines',
              description: 'Code block footer: number of lines',
            },
            {count: lineCount},
          );

    let timer: ReturnType<typeof setTimeout> | undefined;
    const onClick = (event: Event) => {
      const button = (event.target as HTMLElement).closest(
        '[class*="buttonGroup"] button',
      );
      if (!button) {
        return;
      }
      const label = button.getAttribute('aria-label') ?? '';
      if (!/copy|复制/i.test(label)) {
        return;
      }
      const title =
        block.querySelector('[class*="codeBlockTitle"]')?.textContent?.trim() ||
        language;
      // The stock button only gains its copied class after a successful
      // clipboard write; report the real outcome instead of assuming it.
      window.setTimeout(() => {
        const copied = /copyButtonCopied/.test(button.className);
        receiptEl.textContent = copied
          ? translate(
              {
                id: 'af.code.copied',
                message: 'Copied: {title}',
                description: 'Code block footer receipt after copying',
              },
              {title},
            )
          : translate({
              id: 'af.code.copyFailed',
              message: 'Copy failed — select the code and copy it manually.',
              description: 'Code block footer receipt when copying fails',
            });
        receiptEl.dataset.visible = 'true';
        clearTimeout(timer);
        timer = setTimeout(() => {
          receiptEl.dataset.visible = 'false';
        }, 2000);
      }, 150);
    };
    block.addEventListener('click', onClick);
    return () => {
      clearTimeout(timer);
      block.removeEventListener('click', onClick);
    };
  }, [language]);

  return (
    <div className="af-code-foot">
      <span ref={linesRef} />
      <span className="af-code-foot__receipt" data-visible="false" ref={receiptRef} />
    </div>
  );
}

export default function CodeBlockContainerWrapper(props: Props): ReactNode {
  const language = languageFromClassName(props.className);
  const titled = hasTitleChild(props.children);

  return (
    <Container {...props} {...(language ? {'data-language': language} : {})}>
      {language && !titled ? (
        <span className="af-code-lang" aria-hidden="true">
          {language}
        </span>
      ) : null}
      {props.children}
      {language ? <CodeFoot language={language} /> : null}
    </Container>
  );
}

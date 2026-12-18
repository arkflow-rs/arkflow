#!/usr/bin/env python3
"""End-user parity regression for ArkFlow Playground and native 'arkflow test'.
Requires Python 3.11+, Playwright + Chromium, and an ArkFlow binary with 'test'.
No broker or deployment. Only generated synthetic inputs leave this process.
"""
import argparse, base64, hashlib, json, os, re, subprocess, sys
from pathlib import Path
from urllib.parse import urlsplit
h=lambda b:hashlib.sha256(b).hexdigest()
ROOT=Path(__file__).resolve().parent
def config(threshold):
    return f'''streams:
  - id: parity
    input:
      type: memory
      codec: {{type: json}}
      messages: []
    pipeline:
      processors:
        - type: sql
          query: "SELECT event_id, value FROM flow WHERE value >= {threshold}"
    output:
      type: stdout
      codec: {{type: json}}
'''
VALUES=[0,9,10,21,-1,22,3,10,12,2]
# Expected values independent of either engine; duplicates in the input values are intentional.
GOLD=[{"event_id":"E03","value":10},{"event_id":"E04","value":21},{"event_id":"E06","value":22},{"event_id":"E08","value":10},{"event_id":"E09","value":12}]
class ParityError(ValueError):
    """An observed result did not satisfy the parity contract."""

def require(condition, detail):
    if not condition:
        raise ParityError(detail)

ASSETS = ('/wasm/arkflow_wasm.js', '/wasm/arkflow_wasm_bg.wasm')

def verify_assets(observed, baseline):
    require(set(observed) == set(ASSETS), f'Missing runtime fingerprints: {observed}')
    require(not baseline or observed == baseline, f'Runtime changed: {baseline} -> {observed}')

def verify_browser_outcome(status, errors, expect_rejection):
    if expect_rejection:
        require(status == 'failed' and errors, f'Expected input rejection: {status}, {errors}')
    else:
        require(status == 'succeeded' and not errors, f'Browser run did not succeed: {status}, {errors}')

def equivalent(actual,expected):
    require(len(actual) == len(expected), (actual, expected))
    for row in actual:
        require(set(row) == {'event_id', 'value'} and type(row['event_id']) is str and (type(row['value']) in (int, float)), row)
    require(sorted(actual, key=lambda x: x['event_id']) == sorted(expected, key=lambda x: x['event_id']), (actual, expected))
def cases():
    text=(ROOT/'ten.jsonl').read_text()
    expected=[{"event_id":f"E{i:02}","value":v} for i,v in enumerate(VALUES,1)]
    require([json.loads(line) for line in text.splitlines()] == expected, 'Unexpected ten.jsonl contents')
    lines=text.splitlines(); lines[6]='{"event_id":"E07","value":'
    return [('matches',10,text,GOLD),('valid-zero',100,text,[]),('bad-line-7',100,'\n'.join(lines)+'\n',None)]
def native(binary,out):
    res={'binary_sha256':h(binary.read_bytes()),'version':subprocess.check_output([binary,'--version'],text=True).strip(),'cases':{}}
    for name,n,src,gold in cases():
        y=out/(name+'.yaml'); f=out/(name+'.jsonl'); y.write_text(config(n)); f.write_text(src)
        r=subprocess.run([binary,'test','--config',y,'--input',f,'--max-rows','20'],capture_output=True,text=True,timeout=60,env={**os.environ,'NO_COLOR':'1'})
        result={'exit':r.returncode,'stdout':r.stdout,'stderr':r.stderr};res['cases'][name]=result
        print('native',name,result,flush=True)
        if gold is None:
            require(r.returncode != 0 and re.search('JSONL line 7\\b', r.stderr), result)
        else:
            require(r.returncode == 0 and re.search(f'stream parity: 10 row\\(s\\) in, {len(gold)} out, 0 dead-lettered', r.stdout), result)
            require(all((line.strip() == 'test skipped: production batch boundaries (--input runs one row at a time)' for line in (r.stdout + r.stderr).splitlines() if 'test skipped' in line)), result)
            rows=[json.loads(line.split('out:',1)[1]) for line in r.stdout.splitlines() if line.strip().startswith('out:')]
            equivalent(rows,gold)
    return res
def browser(exe,out):
    from playwright.sync_api import sync_playwright,expect
    site='https://arkflow-rs.com/playground/'
    res={'url':site,'cases':{},'bytes_sha256':{}}
    with sync_playwright() as pw:
        opts={'headless':True}
        if exe: opts['executable_path']=exe
        if os.getenv('ARKFLOW_TEST_BROWSER_PROXY'):opts['proxy']={'server':os.environ['ARKFLOW_TEST_BROWSER_PROXY']}
        b=pw.chromium.launch(**opts);res['chromium']=b.version
        for name,n,src,gold in cases():
            ctx=b.new_context(locale='en-US',viewport={'width':1350,'height':880})
            page=ctx.new_page(); page.set_default_timeout(35000); responses=[]
            ctx.on('response',lambda r: responses.append(r) if urlsplit(r.url).path in ASSETS else None)
            url=site+'#config='+base64.urlsafe_b64encode(config(n).encode()).decode().rstrip('=')
            page.goto(url,wait_until='domcontentloaded',timeout=60000)
            page.locator('.af-playground__jsonl summary').click()
            page.locator('.af-playground__jsonl textarea').fill(src)
            page.get_by_role('button',name=re.compile('^Run')).first.click()
            page.get_by_role('tab',name='Output',exact=True).click()
            panel=page.locator('.af-playground__panel[role=tabpanel]').first
            p=page.locator('.af-playground__runstat') if gold is not None else page.locator('.af-playground__runerror')
            p.first.wait_for(state='visible'); result={'panel':panel.inner_text()};res['cases'][name]=result
            print('browser',name,result,flush=True)
            status=page.locator('.af-playground__runbtn').first.get_attribute('data-status')
            errors=panel.locator('.af-playground__runerror').all_inner_texts()
            verify_browser_outcome(status, errors, gold is None)
            result['status']=status
            if gold is None:
                require(re.search('JSONL line 7\\b', p.inner_text()), result)
                require('Run completed with no output' not in result['panel'], result)
            else:
                require(re.search(f'(?<![0-9]){len(gold)} rows\\b', p.inner_text()), result)
                if gold:
                    table=panel.locator('table'); cols=table.locator('thead th').all_text_contents()
                    require(set(cols) == {'event_id', 'value'}, cols)
                    cells=table.locator('tbody tr').evaluate_all('(rs)=>rs.map(r=>[...r.cells].map(c=>c.textContent))')
                    rows=[]
                    for values in cells:
                        row=dict(zip(cols,values,strict=True));row['value']=json.loads(row['value']);rows.append(row)
                    equivalent(rows,gold);result['rows']=rows
                else:
                    require('Run completed with no output' in result['panel'] and panel.locator('tbody tr').count() == 0, result)
            fingerprints={}
            for r in responses:
                path=urlsplit(r.url).path
                if path not in fingerprints:
                    require(r.ok, (r.status, r.url))
                    # Chromium may not retain a streamed worker response for CDP's getResponseBody.
                    # Fingerprint the same asset URL from this browser's cache immediately after use.
                    fingerprints[path]=page.evaluate('''async u=>{const a=await fetch(u,{cache:"force-cache"});if(!a.ok)throw Error(String(a.status));return Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256",await a.arrayBuffer())),b=>b.toString(16).padStart(2,"0")).join("")}''',r.url)
            verify_assets(fingerprints, res['bytes_sha256'])
            result['bytes_sha256']=fingerprints
            if not res['bytes_sha256']:
                res['bytes_sha256']=dict(fingerprints)
            ctx.close()
        b.close()
    require('/wasm/arkflow_wasm_bg.wasm' in res['bytes_sha256'], res['bytes_sha256'])
    return res
def main():
    s=argparse.ArgumentParser(); s.add_argument('--binary',type=Path);s.add_argument('--browser',action='store_true');s.add_argument('--chromium');s.add_argument('--out',required=True,type=Path)
    a=s.parse_args()
    if not a.browser and not a.binary:s.error('select --binary and/or --browser')
    a.out.mkdir(parents=True,exist_ok=False)
    for k,fn in [('native',lambda:native(a.binary.resolve(),a.out)),('browser',lambda:browser(a.chromium,a.out))]:
        if k=='native' and not a.binary or k=='browser' and not a.browser:continue
        report=fn();(a.out/(k+'.json')).write_text(json.dumps(report,indent=2)+'\n')
if __name__=='__main__':main()

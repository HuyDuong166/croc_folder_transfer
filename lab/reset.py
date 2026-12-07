#!/usr/bin/env python3
"""Reset only the kit's disposable work directory. Stop transfer processes first."""
from pathlib import Path
import sys, shutil, random, json
kit=Path(__file__).resolve().parent.parent
mode=sys.argv[1] if len(sys.argv)>1 else 'baseline'
if mode not in {'baseline','sync','protect'}: raise SystemExit('Use: reset.py baseline|sync|protect')
work=kit/'work'
if work.is_symlink(): raise SystemExit('Refusing a symlink work directory')
if work.exists(): shutil.rmtree(work)
for name in ['sender/project/sub','sender/project/empty','receiver','reference','config-sender','config-receiver']:
 (work/name).mkdir(parents=True,exist_ok=True)
project=work/'sender/project'
if mode=='protect':
 for name,size,seed in [('old.bin',4*1024*1024,71),('new.bin',16*1024*1024,93)]:
  (work/'reference'/name).write_bytes(random.Random(seed).randbytes(size))
 for source,target in [('new.bin',project/'report.bin'),('old.bin',work/'receiver/project/report.bin')]:
  target.parent.mkdir(parents=True,exist_ok=True); shutil.copyfile(work/'reference'/source,target)
 # Keep the protection demo focused on one ordinary file.
 shutil.rmtree(project/'empty'); shutil.rmtree(project/'sub')
else:
 (project/'hello.txt').write_text('hello version 1\n')
 (project/'same.txt').write_text('unchanged content\n')
 (project/'sub/old.txt').write_text('will be removed on sender\n')
 if mode=='sync':
  shutil.copytree(project,work/'receiver/project')
  (work/'receiver/project/local.txt').write_text('receiver only content\n')
(work/'scenario.json').write_text(json.dumps({'scenario':mode},indent=2))
print('Prepared:',mode,'under',work)
print('Existing work files and checkpoints were reset. Source code was not modified.')

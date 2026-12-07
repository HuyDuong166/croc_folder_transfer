#!/usr/bin/env python3
from pathlib import Path
import hashlib
kit=Path(__file__).resolve().parent.parent
base=kit/'work'
def files(root):
 if not root.exists(): return {}
 return {p.relative_to(root).as_posix():p for p in root.rglob('*') if p.is_file() and not any(c.startswith(('.croc-','croc-bundle-')) for c in p.relative_to(root).parts)}
def digest(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for b in iter(lambda:f.read(1024*1024),b''): h.update(b)
 return h.hexdigest()
a,b=files(base/'sender/project'),files(base/'receiver/project')
for name in sorted(a.keys()|b.keys()):
 state='MISSING' if name not in b else 'EXTRA' if name not in a else 'SAME' if digest(a[name])==digest(b[name]) else 'DIFFERENT'
 print(f'{state:10} {name}')
if (base/'reference/old.bin').exists():
 for label,p in [('receiver',base/'receiver/project/report.bin'),('old',base/'reference/old.bin'),('new',base/'reference/new.bin')]:
  print(label+':',digest(p) if p.exists() else 'MISSING')

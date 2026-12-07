#!/usr/bin/env python3
from pathlib import Path
kit=Path(__file__).resolve().parent.parent
project=kit/'work/sender/project'
if not (project/'hello.txt').exists(): raise SystemExit('Prepare baseline or sync scenario first')
(project/'hello.txt').write_text('hello version 2\n')
(project/'new.txt').write_text('newly added content\n')
(project/'sub/old.txt').unlink(missing_ok=True)
print('Modified hello.txt; added new.txt; removed sub/old.txt; kept same.txt')

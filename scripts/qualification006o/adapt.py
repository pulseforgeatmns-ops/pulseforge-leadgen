"""Only adapt the throwaway E fixture preload. Neither Git tree is edited."""
from pathlib import Path
import json,sys
here=Path(__file__).resolve().parent
dest=Path(sys.argv[1])
m=Path('scripts/qualification006m/run.sh').read_text()
n=Path('scripts/qualification006n/run.sh').read_text()
needle='git archive "$e" scripts/qualification006e | tar -x -C "$lab"'
assert m.count(needle)==1 and n.count('driver=scripts/qualification006m/run.sh')==1
header='require('+json.dumps(str(here/'lifecycle.cjs'))+')('+json.dumps(str(dest/'trace'))+');'
(dest/'preload').write_text(header+'\n')
(dest/'scenario').write_text(m.replace(needle,needle+'''
  fixture="$lab/scripts/qualification006e/fixture.cjs"
  sed -i "1r $out/preload" "$fixture"
  grep -Fxf "$out/preload" "$fixture"
'''))
(dest/'profile').write_text(n.replace('driver=scripts/qualification006m/run.sh','driver="$out/scenario"'))

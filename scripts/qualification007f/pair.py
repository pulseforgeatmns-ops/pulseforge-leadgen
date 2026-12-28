"""Require two distinct complete invocations on four distinct fixture databases."""
from pathlib import Path
import sys

from validate import need, verify

first, second = map(Path, sys.argv[1:])
ids = [verify(path, label, driver)
       for path, label in ((first, 'one'),(second, 'two'))
       for driver in ('original','supplemental')]
need(len(set(ids)) == 4, 'fixture database reused across drivers or invocations')

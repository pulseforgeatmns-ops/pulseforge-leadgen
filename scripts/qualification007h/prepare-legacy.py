"""Preserve the archived original driver's unavailable relationship control."""
from pathlib import Path
import sys

journey = Path(sys.argv[1])/'journey.cjs'
source = journey.read_text()
anchor = ' await witness.cold();'
if source.count(anchor) != 1:
    raise ValueError('Expected one cold snapshot before running the archived driver')
# The original driver explicitly requires unavailable links on these two
# prospects. Retain the real same-tenant references and remove displayable
# names in this synthetic control before the witness starts measuring.
overlay = """ const unavailable = await owner.query(`
   UPDATE companies c SET name=' '
    WHERE c.name IN ('Fiction one','Fiction ten')
      AND EXISTS (SELECT 1 FROM prospects p
        WHERE p.company_id=c.id AND p.client_id=c.client_id
          AND p.first_name='Person' AND p.last_name=c.client_id::text)`);
 assert.equal(unavailable.rowCount,2);
"""
journey.write_text(source.replace(anchor, overlay+anchor))

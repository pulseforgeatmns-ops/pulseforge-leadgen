'use strict';

const { fingerprint } = require('./PublicationContracts');
function fail(code) { const error=new Error(code);error.code=code;throw error; }
/** Append-only tenant-scoped event journal. The schema is not applied at startup. */
class SketchPublicationJournal {
  constructor(db) { if (!db || typeof db.query!=='function') fail('sketch_publication_db_required'); this.db=db; }
  async append(record) {
    if (!record || !/^[a-f0-9]{64}$/.test(record.candidateHash||'') || !/^[a-f0-9]{64}$/.test(record.approvalHash||'')
        || !record.tenantId || !record.objectiveId || !record.siteId || !record.sourceRevisionId) fail('sketch_publication_record_invalid');
    const detail=JSON.stringify(record), detailHash=fingerprint(record);
    const result=await this.db.query(`INSERT INTO sketch_publication_events
      (tenant_id,objective_id,site_id,source_revision_id,candidate_hash,approval_hash,state,detail,detail_hash)
      VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING event_id`,
    [record.tenantId,record.objectiveId,record.siteId,record.sourceRevisionId,record.candidateHash,record.approvalHash,
      record.state,detail,detailHash]);
    return Object.freeze({...record,eventId:String(result.rows[0].event_id),detailHash});
  }
  async get({tenantId,candidateHash}) {
    if (!tenantId || !/^[a-f0-9]{64}$/.test(candidateHash||'')) fail('sketch_publication_record_invalid');
    const result=await this.db.query(`SELECT detail,detail_hash,event_id FROM sketch_publication_events
      WHERE tenant_id=$1 AND candidate_hash=$2 ORDER BY event_id DESC LIMIT 1`,[tenantId,candidateHash]);
    if (!result.rows[0]) return null;
    const row=result.rows[0],detail=typeof row.detail==='string'?JSON.parse(row.detail):row.detail;
    if (detail.tenantId!==tenantId || detail.candidateHash!==candidateHash || fingerprint(detail)!==row.detail_hash) fail('sketch_publication_record_integrity');
    return Object.freeze({...detail,eventId:String(row.event_id),detailHash:row.detail_hash});
  }
  async latest({tenantId,objectiveId,siteId,sourceRevisionId}) {
    if (![tenantId,objectiveId,siteId,sourceRevisionId].every(x=>typeof x==='string'&&x.length)) fail('sketch_publication_record_invalid');
    const result=await this.db.query(`SELECT detail,detail_hash,event_id FROM sketch_publication_events
      WHERE tenant_id=$1 AND objective_id=$2 AND site_id=$3 AND source_revision_id=$4
      ORDER BY event_id DESC LIMIT 1`,[tenantId,objectiveId,siteId,sourceRevisionId]);
    if (!result.rows[0]) return null;
    const row=result.rows[0],detail=typeof row.detail==='string'?JSON.parse(row.detail):row.detail;
    if (detail.tenantId!==tenantId||detail.objectiveId!==objectiveId||detail.siteId!==siteId
        ||detail.sourceRevisionId!==sourceRevisionId||fingerprint(detail)!==row.detail_hash) fail('sketch_publication_record_integrity');
    return Object.freeze({...detail,eventId:String(row.event_id),detailHash:row.detail_hash});
  }
}
module.exports={SketchPublicationJournal};

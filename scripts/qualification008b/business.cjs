'use strict';
const assert = require('node:assert/strict');
const A = {id:1,name:'Juniper Commercial Cleaning',objective:'Expand clinic cleaning',company:'Orchard Medical Plaza',
  mission:'Map clinic facilities', rec:'Prepare the clinic checklist', knowledge:3, pending:2};
const B = {id:10,name:'Marble Private Lending',objective:'Assess bridge lending demand',company:'Dune Capital Partners',
  mission:'Map bridge borrowers',rec:'Review collateral guidance',knowledge:1,pending:0};
async function seed(db){
  for(const c of [A,B]){
    const id=c.id, tail=String(id).padStart(12,'0');
    await db.query("INSERT INTO missions(id,tenant_id,client_id,type,status,objective_text,title) VALUES($1,$2,$3,'research','draft',$4,$4)",['planning-'+id,String(id),id,c.objective]);
    await db.query('UPDATE clients SET name=$2 WHERE id=$1',[id,c.name]);
    await db.query('UPDATE companies SET name=$2 WHERE client_id=$1',[id,c.company]);
    await db.query("UPDATE prospects SET first_name=CASE WHEN company_id IS NULL THEN 'Lee' ELSE 'Robin' END, last_name=$2 WHERE client_id=$1",[id,c===A?'Pine':'Stone']);
    await db.query('UPDATE operator_objectives SET title=$2,objective_text=$2 WHERE client_id=$1',[id,c.objective]);
    await db.query('UPDATE acquisition_missions SET title=$2,objective=$2 WHERE client_id=$1',[id,c.mission]);
    await db.query("INSERT INTO content_recommendations(tenant_id,client_id,status,recommended_direction) VALUES($1::int::text,$1,'pending',$2)",[id,c.rec]);
    await db.query("INSERT INTO cie_interview_sessions(id,client_id) VALUES($1,$2)",['40000000-0000-4000-8000-'+tail,id]);
    await db.query(`INSERT INTO cie_business_blueprints(id,client_id,session_id,status,version,sections)
      SELECT $2,client_id,id,'approved','1',jsonb_build_object('business_name',$3::text)
      FROM cie_interview_sessions WHERE client_id=$1`,[id,'50000000-0000-4000-8000-'+tail,c.name]);
    await db.query(`INSERT INTO knowledge_nodes(tenant_id,id,type,created_at,updated_at,body)
      SELECT $1,'shared-'||n,'company',now(),now(),jsonb_build_object('name',$2::text||n)
      FROM generate_series(1,$3::int) n`,[String(id),c.company,c.knowledge]);
  }
  await db.query(`INSERT INTO campaigns(client_id) VALUES(1),(1),(10);
    INSERT INTO pending_comments(client_id,status,channel) VALUES(1,'pending','linkedin'),(1,'pending','facebook'),(10,'approved','facebook');
    INSERT INTO content_recommendations(tenant_id,client_id,status,recommended_direction)
      VALUES ('1',1,'refined','Check evening coverage'),('10',1,'pending','Wrong business scope');
    INSERT INTO sketch_sites(tenant_id,site_id,objective_id)
      VALUES ('1','clinic-site','30000000-0000-4000-8000-000000000001');`);
  for(const c of [A,B]){
    const row=await truth(db,c.id);
    for(const key of ['name','objective','company','mission','knowledge','pending'])assert.equal(row[key],c[key]);
    assert(row.recs.includes(c.rec));
  }
}
async function truth(db,id,offline=false){
  return (await db.query(`SELECT c.id,c.name,
    (SELECT title FROM operator_objectives WHERE client_id=c.id AND status='active') objective,
    (SELECT title FROM acquisition_missions WHERE client_id=c.id AND status='running') mission,
    (SELECT name FROM companies WHERE client_id=c.id) company,
    (SELECT json_agg(json_build_array(id,first_name,last_name,status,company_id) ORDER BY id) FROM prospects WHERE client_id=c.id) prospects,
    (SELECT count(*)::int FROM missions WHERE client_id=c.id) engine,
    (SELECT count(*)::int FROM campaigns WHERE client_id=c.id) campaigns,
    (SELECT count(*)::int FROM knowledge_nodes WHERE tenant_id=c.id::text) knowledge,
    (SELECT count(*)::int FROM cie_business_blueprints WHERE client_id=c.id AND status='approved') approved,
    (SELECT count(*)::int FROM pending_comments WHERE client_id=c.id AND ${offline?'held':'status'}='pending') pending,
    (SELECT array_agg(recommended_direction ORDER BY recommended_direction) FROM content_recommendations
       WHERE tenant_id=c.id::text AND client_id=c.id AND status IN ('pending','refined')) recs
    FROM clients c WHERE id=$1`,[id])).rows[0];
}
module.exports={A,B,seed,truth};

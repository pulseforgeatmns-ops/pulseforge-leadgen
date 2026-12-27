'use strict';
// The existing 004Z fixture contract, on a fresh loopback-only PostgreSQL cluster.
// TCP-only transport also supports executors without Unix-domain sockets.
const fs=require('node:fs'), path=require('node:path'), os=require('node:os'), net=require('node:net');
const assert=require('node:assert/strict');
const {execFileSync,spawn}=require('node:child_process');
const {Pool}=require('pg');
const root=path.resolve(__dirname,'../..');
async function port() { return new Promise((resolve,reject)=>{const s=net.createServer();s.once('error',reject);s.listen(0,'127.0.0.1',()=>{const p=s.address().port;s.close(()=>resolve(p));});}); }
async function create(t, { preload = null, sqlTracePath = null } = {}) {
  if (preload) assert.ok(fs.realpathSync(preload).startsWith(path.join(root, 'test/helpers') + path.sep));
  if (sqlTracePath) {
    const parent = fs.realpathSync(path.dirname(sqlTracePath));
    assert.ok(parent.startsWith(fs.realpathSync(os.tmpdir()) + path.sep));
    assert.equal(fs.statSync(parent).mode & 0o077, 0);
  }
  assert.equal(fs.existsSync(path.join(root,'.env')),false,'fixture refuses inherited credential files');
  const dir=fs.mkdtempSync(path.join(os.tmpdir(),'workspace007r-'));
  const data=path.join(dir,'data'), log=path.join(dir,'postgres.log'), pgPort=await port();
  let child,db,started=false,output='';
  t.after(async()=>{
    if(child&&child.exitCode===null){const exit=new Promise(r=>child.once('exit',r));child.kill('SIGTERM');await Promise.race([exit,new Promise(r=>setTimeout(r,3000))]);if(child.exitCode===null){child.kill('SIGKILL');await exit;}}
    if(db)await db.end();
    if(started)execFileSync('pg_ctl',['-D',data,'-m','immediate','-w','stop'],{stdio:'ignore'});
    fs.rmSync(dir,{recursive:true,force:true});
  });
  execFileSync('initdb',['-A','trust','-U','postgres','-D',data],{stdio:'ignore',env:{...process.env,LANG:'C',LC_ALL:'C'}});
  execFileSync('pg_ctl',['-D',data,'-l',log,'-o',`-p ${pgPort} -h 127.0.0.1 -k ''`,'-w','start'],{stdio:'ignore'});started=true;
  db=new Pool({connectionString:`postgresql://postgres@127.0.0.1:${pgPort}/postgres`,max:3});
  const version=(await db.query('SHOW server_version')).rows[0].server_version;
  assert.match(version,/^18\./);
    await db.query(fs.readFileSync(path.join(root, 'test/fixtures/revenueBaseSchema.sql'), 'utf8'));
    // Adapt the shared revenue schema only in this disposable legacy server
    // fixture. Client architecture needs a real array and generated client IDs.
    await db.query(`
      ALTER TABLE clients ALTER COLUMN enabled_agents DROP DEFAULT;
      ALTER TABLE clients ALTER COLUMN enabled_agents TYPE text[] USING ARRAY['scout']::text[];
      ALTER TABLE clients ALTER COLUMN enabled_agents SET DEFAULT ARRAY['scout']::text[];
      CREATE SEQUENCE clients_id_seq OWNED BY clients.id;
      ALTER TABLE clients ALTER COLUMN id SET DEFAULT nextval('clients_id_seq');

      -- Limited test stand-in, matching the prepared runtime test fixture.
      CREATE TABLE pending_comments(id serial PRIMARY KEY);
      CREATE TABLE post_analytics (
        id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        pending_id integer, company_id uuid, channel text,
        published_at timestamptz DEFAULT now(), client_id integer,
        buffer_metrics_updated_at timestamptz, reach integer DEFAULT 0,
        impressions integer DEFAULT 0, metrics_fetched_at timestamptz,
        content_type text, platform_post_id text,
        likes integer DEFAULT 0, comments integer DEFAULT 0,
        shares integer DEFAULT 0, clicks integer DEFAULT 0,
        engagement_rate numeric(6,4), post_day_of_week smallint, post_hour smallint
      );
      CREATE TABLE activity_log (
        id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
        lead_id uuid REFERENCES prospects(id) ON DELETE CASCADE,
        action_type text NOT NULL, notes text, setter_id text,
        client_id integer NOT NULL, created_at timestamptz DEFAULT now()
      );
    `);
    await require('../../utils/agentActionsSchema').ensureAgentActionsTable(db);
    const { rows: [clientSchema] } = await db.query(`
      SELECT format_type(atttypid, atttypmod) AS agents_type,
        pg_get_serial_sequence('clients', 'id') AS id_sequence
      FROM pg_attribute
      WHERE attrelid='clients'::regclass AND attname='enabled_agents'
    `);
    assert.deepEqual(clientSchema, { agents_type: 'text[]', id_sequence: 'public.clients_id_seq' });
    await db.query("INSERT INTO clients(id,name) VALUES (1,'Synthetic Operator'),(10,'Synthetic Tenant')");
    await db.query('CREATE TABLE session(sid varchar PRIMARY KEY,sess json NOT NULL,expire timestamp NOT NULL)');
    // Reproduce the established tenant, CRM, objective and AMO read contracts
    // before starting the full app. These records are synthetic and disposable.
    await db.query(`
      ALTER TABLE clients ADD COLUMN active boolean DEFAULT true,
        ADD COLUMN operator_switchable boolean DEFAULT true;
      ALTER TABLE companies ADD COLUMN location text;
      ALTER TABLE prospects ADD COLUMN setter_status text, ADD COLUMN status text,
        ADD COLUMN created_at timestamptz DEFAULT now(), ADD COLUMN vertical text,
        ADD COLUMN icp_score integer, ADD COLUMN do_not_contact boolean DEFAULT false,
        ADD COLUMN notes text, ADD COLUMN last_contacted_at timestamptz,
        ADD COLUMN assigned_setter_id integer,
        ADD COLUMN assigned_ao_id integer;
      INSERT INTO companies(id,client_id,name) VALUES
        ('10000000-0000-4000-8000-000000000001',1,'Synthetic Company One'),
        ('10000000-0000-4000-8000-000000000010',10,'Synthetic Company Ten');
      INSERT INTO prospects(id,client_id,company_id,first_name,last_name,email,status,setter_status)
        VALUES
        ('20000000-0000-4000-8000-000000000001',1,
          '10000000-0000-4000-8000-000000000001','Ada','One',
          'ada@synthetic.invalid','warm','follow_up'),
        ('20000000-0000-4000-8000-000000000010',10,
          '10000000-0000-4000-8000-000000000010','Ben','Ten',
          'ben@synthetic.invalid','warm','follow_up');
    `);
    await db.query(fs.readFileSync(path.join(root,
      'migrations/2026-08-19-acquisition-mission-orchestration.sql'), 'utf8'));
    await db.query(`
      INSERT INTO acquisition_missions(id,tenant_id,client_id,stage,status,objective,title)
        VALUES ('synthetic-mission-1','1',1,'discover','running',
          'Synthetic mission one','Synthetic mission one'),
        ('synthetic-mission-10','10',10,'discover','running',
          'Synthetic mission ten','Synthetic mission ten');
      CREATE TABLE operator_objectives(
        id uuid PRIMARY KEY, tenant_id text, scope text, client_id integer,
        title text, objective_text text, status text, current_phase text,
        created_at timestamptz DEFAULT now(), updated_at timestamptz DEFAULT now());
      INSERT INTO operator_objectives(id,tenant_id,scope,client_id,title,objective_text,status)
        VALUES ('30000000-0000-4000-8000-000000000001','1','client',1,
          'Synthetic Objective One','Synthetic objective one','active'),
        ('30000000-0000-4000-8000-000000000010','10','client',10,
          'Synthetic Objective Ten','Synthetic objective ten','active');
    `);

  await db.query(fs.readFileSync(path.join(root,'migrations/2026-08-16-living-command-deck-priority.sql'),'utf8'));
  const appPort=await port();
  child=spawn(process.execPath,['--require',path.join(root,'scripts/qualification007e/loopback.cjs'),
    ...(preload ? ['--require',preload] : []),path.join(root,'server.js')],{
    cwd:root,env:{PATH:process.env.PATH,LD_LIBRARY_PATH:process.env.LD_LIBRARY_PATH,
      ...(sqlTracePath ? { PF_007W_SQL_TRACE: sqlTracePath } : {}),
      DATABASE_URL:`postgresql://postgres@127.0.0.1:${pgPort}/postgres`,DATABASE_SSL:'false',PORT:String(appPort),NODE_ENV:'test',
      PF_DISABLE_BACKGROUND_WORKERS:'1',SCOUT_P0_AUTONOMOUS_ENABLED:'false',SCOUT_P0_QUEUE_ENABLED:'false',SCOUT_LEVI_RESEARCH_ONLY_ENABLED:'0',MAX_RESEARCH_OBJECTIVE_WORKER_ENABLED:'0',
      SESSION_SECRET:'synthetic-workspace-007r',ADMIN_EMAIL:'admin@synthetic.invalid',ADMIN_PASSWORD:'Synthetic-Pass-007r!',
      STRIPE_WEBHOOK_SECRET:'whsec_synthetic_007r',STRIPE_SECRET_KEY:'sk_test_synthetic_007r'},stdio:['ignore','pipe','pipe']});
  for(const stream of [child.stdout,child.stderr])stream.on('data',chunk=>{output=(output+chunk).slice(-20000);});
  const origin=`http://127.0.0.1:${appPort}`;
  let ready=false;
  for(let i=0;i<150;i++){
    if(child.exitCode!==null)throw new Error('application exited: '+output);
    try{if((await fetch(origin+'/healthz')).status===200){ready=true;break;}}catch{}
    await new Promise(r=>setTimeout(r,100));
  }
  assert.ok(ready,'actual six-phase startup: '+output);
  return {db,origin,version,output:()=>output};
}
async function fingerprint(db) {
  const tables=(await db.query("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename<>'session' ORDER BY tablename")).rows;
  const result={};
  for(const {tablename:name} of tables){const quoted='"'+name.replaceAll('"','""')+'"';
    const {rows}=await db.query(`SELECT md5(COALESCE(string_agg(value,'|' ORDER BY value),'')) AS digest,count(*)::int AS rows FROM (SELECT (to_jsonb(t)::text||':'||xmin::text) AS value FROM ${quoted} t) s`);result[name]=rows[0];}
  return result;
}
module.exports={create,fingerprint};

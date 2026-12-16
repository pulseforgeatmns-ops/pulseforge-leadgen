'use strict';

// A prospective role has no oid. Read PUBLIC ACLs directly, including implicit
// defaults, rather than passing a null oid to has_*_privilege(). Never return
// passwords, connection data, row contents, policy expressions or SQL bodies.
async function catalog(db, role) {
  const { rows: [identity] } = await db.query(`
    SELECT current_database() AS database, current_setting('server_version') AS version,
      current_setting('transaction_read_only') AS read_only, transaction_timestamp() AS observed,
      EXISTS(SELECT FROM pg_roles WHERE rolname=$1) AS role_exists`, [role]);
  const { rows: access } = await db.query(`
    WITH ns AS (
      SELECT oid,nspname,nspacl,nspowner FROM pg_namespace
      WHERE nspname !~ '^(pg_|information_schema$)'
    ), rel AS (
      SELECT c.*,n.nspname FROM pg_class c JOIN ns n ON n.oid=c.relnamespace
      WHERE c.relkind IN ('r','p','v','m','f','S')
    ), a(kind,object,acl) AS (
      SELECT CASE WHEN datname=current_database() THEN 'database' ELSE 'otherDatabase' END,
        datname::text,coalesce(datacl,acldefault('d',datdba)) FROM pg_database WHERE datallowconn
      UNION ALL SELECT 'schema',nspname,coalesce(nspacl,acldefault('n',nspowner)) FROM ns
      UNION ALL SELECT CASE WHEN relkind='S' THEN 'sequence' ELSE 'relation' END,
        format('%I.%I',nspname,relname),relacl FROM rel
      UNION ALL SELECT 'column',format('%I.%I.%I',nspname,relname,attname),attacl
        FROM rel JOIN pg_attribute ON attrelid=rel.oid WHERE attnum>0 AND NOT attisdropped
      UNION ALL SELECT CASE WHEN prosecdef THEN 'definer' ELSE 'routine' END,
        p.oid::regprocedure::text, coalesce(proacl,acldefault('f',proowner))
        FROM pg_proc p JOIN ns ON ns.oid=p.pronamespace
      UNION ALL SELECT 'default',format('%s/%s/%s',d.defaclrole::regrole,
        coalesce(n.nspname::text,'*'),d.defaclobjtype),d.defaclacl
        FROM pg_default_acl d LEFT JOIN ns n ON n.oid=d.defaclnamespace
    )
    SELECT kind,object, array_agg(privilege_type ORDER BY privilege_type) rights
    FROM a CROSS JOIN LATERAL aclexplode(acl) x WHERE grantee=0
    GROUP BY kind,object ORDER BY kind,object`);
  const { rows: defaults } = await db.query(`
    WITH creators AS (
      SELECT datdba AS owner FROM pg_database WHERE datname=current_database()
      UNION SELECT defaclrole FROM pg_default_acl
      UNION SELECT proowner FROM pg_proc WHERE pronamespace='public'::regnamespace
      UNION SELECT relowner FROM pg_class WHERE relnamespace='public'::regnamespace
    )
    SELECT c.owner::regrole::text creator, k.kind,
      ARRAY(SELECT x.privilege_type FROM aclexplode(coalesce(d.defaclacl,acldefault(k.typ,c.owner))) x
        WHERE x.grantee=0 ORDER BY 1) AS public_rights
    FROM creators c CROSS JOIN (VALUES ('relation','r'::"char",'r'::"char"),
      ('sequence','S','s'),('routine','f','f'),('schema','n','n'),('type','T','T')) k(kind,obj,typ)
    LEFT JOIN pg_default_acl d ON d.defaclrole=c.owner AND d.defaclobjtype=k.obj AND d.defaclnamespace=0
    ORDER BY 1,2`);
  const { rows: memberships } = await db.query(`
    WITH RECURSIVE walk AS (
      SELECT m.*, ARRAY[m.member,m.roleid] AS path FROM pg_auth_members m
        WHERE member=to_regrole($1)
      UNION ALL SELECT m.*, w.path||m.roleid FROM walk w JOIN pg_auth_members m ON m.member=w.roleid
        WHERE NOT m.roleid=ANY(w.path))
    SELECT roleid::regrole::text AS granted_role,cardinality(path)-1 AS depth,
      inherit_option,set_option,admin_option,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls
      FROM walk JOIN pg_roles r ON r.oid=walk.roleid ORDER BY depth,granted_role`,[role]);
  const { rows: databases } = await db.query(`
    SELECT datname,has_database_privilege(r.oid,d.oid,'CONNECT') AS runtime_can_connect,
      has_database_privilege(r.oid,d.oid,'TEMP') AS runtime_can_temp,
      has_database_privilege(r.oid,d.oid,'CREATE') AS runtime_can_create
    FROM pg_database d JOIN pg_roles r ON r.rolname=$1 WHERE d.datallowconn ORDER BY datname`,[role]);
  const { rows: rls } = await db.query(`
    SELECT n.nspname,c.relname,c.relforcerowsecurity,p.policyname,p.roles,p.cmd
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    LEFT JOIN pg_policies p ON p.schemaname=n.nspname AND p.tablename=c.relname
    WHERE c.relrowsecurity AND n.nspname !~ '^(pg_|information_schema$)' ORDER BY 1,2,4`);
  const { rows: sequences } = await db.query(`
    SELECT c.oid::regclass::text AS sequence, d.refobjid::regclass::text AS owned_by,
      a.attname AS column_name FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
      LEFT JOIN pg_depend d ON d.classid='pg_class'::regclass AND d.objid=c.oid
        AND d.refclassid=d.classid AND d.deptype IN ('a','i')
      LEFT JOIN pg_attribute a ON a.attrelid=d.refobjid AND a.attnum=d.refobjsubid
      WHERE c.relkind='S' AND n.nspname !~ '^(pg_|information_schema$)' ORDER BY 1`);
  const { rows: objects } = await db.query(`
    SELECT relname,relkind,relowner::regrole::text AS owner,relrowsecurity,relforcerowsecurity,
      ARRAY(SELECT json_build_object('name',a.attname,'type',format_type(a.atttypid,a.atttypmod),
        'notNull',a.attnotnull,'identity',a.attidentity,'hasDefault',a.atthasdef)
        FROM pg_attribute a WHERE a.attrelid=c.oid AND attnum>0 AND NOT attisdropped ORDER BY a.attnum) AS columns,
      ARRAY(SELECT json_build_object('primary',i.indisprimary,'valid',i.indisvalid,'partial',i.indpred IS NOT NULL,
        'keys',ARRAY(SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY AS key(num,pos)
          LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=key.num
          WHERE key.pos<=i.indnkeyatts ORDER BY key.pos))
        FROM pg_index i WHERE i.indrelid=c.oid AND i.indisunique ORDER BY i.indexrelid) AS "uniqueIndexes"
    FROM pg_class c WHERE c.relnamespace='public'::regnamespace AND relkind IN ('r','p','v','m','f')
    ORDER BY relname`);
  const { rows: routines } = await db.query(`
    SELECT p.oid::regprocedure::text AS signature,p.prosecdef AS definer
    FROM pg_proc p WHERE p.pronamespace='public'::regnamespace ORDER BY 1`);
  const { rows: triggers } = await db.query(`
    SELECT tgrelid::regclass::text AS relation,tgname,tgenabled,tgfoid::regprocedure::text AS routine
    FROM pg_trigger WHERE NOT tgisinternal ORDER BY 1,2`);
  return { identity, access, defaults, memberships, databases, rls, sequences, objects, routines, triggers };
}

module.exports = { catalog };

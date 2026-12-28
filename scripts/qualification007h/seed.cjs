'use strict';

module.exports = async owner => {
  await owner.query(`
    INSERT INTO companies (id, client_id, name) VALUES
      ('00780000-0000-4000-8000-000000000001',10,'Fiction ten'),
      ('00780000-0000-4000-8000-000000000002',10,'Unrelated 007H'),
      ('00780000-0000-4000-8000-000000000003',10,'  '),
      ('00780000-0000-4000-8000-000000000004',1,'<img src=x onerror=alert(7)>');
    INSERT INTO prospects (client_id, first_name, company_id, status, is_synthetic)
      SELECT 10,'Shared 007H',id,'warm',true FROM companies
      WHERE name='Fiction ten' AND id<>'00780000-0000-4000-8000-000000000001';
    INSERT INTO prospects (client_id, first_name, company_id, status, is_synthetic) VALUES
      (10,'Duplicate name 007H','00780000-0000-4000-8000-000000000001','warm',true),
      (10,'Blank company 007H','00780000-0000-4000-8000-000000000003','warm',true),
      (10,'Unlinked 007H',NULL,'warm',true),
      (1,'Hostile name 007H','00780000-0000-4000-8000-000000000004','warm',true);
  `);
};

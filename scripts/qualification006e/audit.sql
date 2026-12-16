select
(select count(*)::int from living_workspace_gateway_claims c join living_workspace_gateway_audit a using(issuer,kid,nonce,tenant_id,actor_id,operation,request_id) where c.artifact_id is not distinct from a.artifact_id) matched,
(select count(*)::int from living_workspace_gateway_claims c join living_workspace_gateway_human_events h using(issuer,kid,nonce,tenant_id,actor_id,artifact_id) where c.human_event_id=h.event_id and operation='submitContentReview') human,
(select count(*)::int from living_workspace_email_content_reviews r join living_workspace_email_audit a using(tenant_id,artifact_id,revision_id,content_digest,recipient_ref,recipient_evidence_version,recipient_evidence_digest)
join living_workspace_email_revisions v on v.tenant_id=r.tenant_id and v.artifact_id=r.artifact_id and v.id=r.revision_id and v.content_digest=r.content_digest
where r.id=a.receipt_id and r.reviewer_actor_id=a.actor_id and a.event='review_approved' and not r.send_authority and r.authority_scope='content_review_only') exact

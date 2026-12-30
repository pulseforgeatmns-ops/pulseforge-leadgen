-- Only Anchor. Preserve both existing unconditional first-touch uniqueness rules.
-- The first receipt is always the canonical outbound item. No shared table writes.
CREATE TABLE public.anchor_v3_followups (
  tenant_id text NOT NULL CHECK (tenant_id='10'),
  first_item_id text NOT NULL REFERENCES public.acquisition_outbound_items(id),
  step smallint NOT NULL CHECK (step BETWEEN 2 AND 4),
  program_id text NOT NULL REFERENCES public.acquisition_outbound_programs(id),
  approval_ref text NOT NULL CHECK(length(approval_ref)>0),
  company_id text NOT NULL CHECK(length(company_id)>0),
  prospect_id text NOT NULL CHECK(length(prospect_id)>0),
  email text NOT NULL CHECK(email=lower(trim(email)) AND position('@' in email)>1),
  previous_message_id text NOT NULL CHECK(previous_message_id ~ '^<[^<>[:space:]@]+@[^<>[:space:]@]+>$'),
  payload_hash text NOT NULL CHECK(payload_hash ~ '^[0-9a-f]{64}$'),
  attempted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  local_day date GENERATED ALWAYS AS ((attempted_at AT TIME ZONE 'America/New_York')::date) STORED,
  status text NOT NULL CHECK(status IN ('attempted','uncertain','failed','sent')),
  provider_message_id text,
  sent_at timestamptz,
  PRIMARY KEY (first_item_id,step),
  UNIQUE (company_id,step),
  UNIQUE (email,step),
  UNIQUE (previous_message_id),
  UNIQUE (provider_message_id),
  UNIQUE (first_item_id,local_day),
  CHECK ((status='sent')=(sent_at IS NOT NULL)),
  CHECK ((status='sent')=(provider_message_id IS NOT NULL)),
  CHECK (provider_message_id IS NULL OR
    (provider_message_id<>previous_message_id AND provider_message_id ~ '^<[^<>[:space:]@]+@[^<>[:space:]@]+>$')),
  CHECK (sent_at IS NULL OR sent_at>=attempted_at)
);
CREATE INDEX anchor_v3_followup_budget ON public.anchor_v3_followups(program_id,local_day,attempted_at);
CREATE INDEX anchor_v3_followup_unsettled ON public.anchor_v3_followups(status) WHERE status IN ('attempted','uncertain');

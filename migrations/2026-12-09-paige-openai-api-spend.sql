-- Add Paige's OpenAI route to the existing provider ledger. An operator must
-- explicitly create a bounded policy; no budget or activation is seeded here.
DO $$ BEGIN
  IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'api_usage_events_provider_check'
    AND pg_get_constraintdef(oid) NOT LIKE '%openai%') THEN
    ALTER TABLE api_usage_events DROP CONSTRAINT api_usage_events_provider_check;
    ALTER TABLE api_usage_events ADD CONSTRAINT api_usage_events_provider_check
      CHECK (provider IN ('google_places', 'anthropic', 'google_gemini', 'hunter', 'bouncer', 'serpapi', 'openai'));
  END IF;
  IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'api_spend_policies_provider_check'
    AND pg_get_constraintdef(oid) NOT LIKE '%openai%') THEN
    ALTER TABLE api_spend_policies DROP CONSTRAINT api_spend_policies_provider_check;
    ALTER TABLE api_spend_policies ADD CONSTRAINT api_spend_policies_provider_check
      CHECK (provider IN ('google_places', 'anthropic', 'google_gemini', 'hunter', 'bouncer', 'serpapi', 'openai'));
  END IF;
END $$;

-- Bouncer paid verification uses the shared api_usage_events / api_spend_policies meter.

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'api_usage_events_provider_check'
      AND pg_get_constraintdef(oid) NOT LIKE '%bouncer%'
  ) THEN
    ALTER TABLE api_usage_events DROP CONSTRAINT api_usage_events_provider_check;
    ALTER TABLE api_usage_events ADD CONSTRAINT api_usage_events_provider_check
      CHECK (provider IN ('google_places', 'anthropic', 'google_gemini', 'hunter', 'bouncer'));
  END IF;
  IF EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'api_spend_policies_provider_check'
      AND pg_get_constraintdef(oid) NOT LIKE '%bouncer%'
  ) THEN
    ALTER TABLE api_spend_policies DROP CONSTRAINT api_spend_policies_provider_check;
    ALTER TABLE api_spend_policies ADD CONSTRAINT api_spend_policies_provider_check
      CHECK (provider IN ('google_places', 'anthropic', 'google_gemini', 'hunter', 'bouncer'));
  END IF;
END $$;

INSERT INTO api_spend_policies (
  provider, daily_request_limit, monthly_request_limit, daily_usd_limit, monthly_usd_limit, paused, updated_by
)
VALUES ('bouncer', 20, 200, NULL, NULL, FALSE, 'operator')
ON CONFLICT (provider) DO NOTHING;
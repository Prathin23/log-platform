CREATE TABLE IF NOT EXISTS accounts (
  name text PRIMARY KEY,
  opening bigint NOT NULL,
  balance bigint NOT NULL CHECK (balance >= 0)
);
INSERT INTO accounts VALUES ('wallet',100000000,100000000),('merchant',0,0)
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS transfers (
  id uuid PRIMARY KEY,
  request_key text UNIQUE NOT NULL,
  original uuid REFERENCES transfers,
  cents bigint NOT NULL CHECK (cents > 0),
  scenario text NOT NULL,
  state text NOT NULL CHECK (state IN ('POSTED','RETRY','DECLINED')),
  created timestamptz NOT NULL DEFAULT clock_timestamp(),
  retry_at timestamptz
);
CREATE INDEX IF NOT EXISTS refunds ON transfers(original);
CREATE INDEX IF NOT EXISTS waiting ON transfers(retry_at) WHERE state='RETRY';

-- One row contains both sides, so a half-posting cannot exist.
CREATE TABLE IF NOT EXISTS journal (
  id uuid PRIMARY KEY REFERENCES transfers,
  debit text NOT NULL REFERENCES accounts,
  credit text NOT NULL REFERENCES accounts,
  cents bigint NOT NULL CHECK (cents > 0),
  CHECK (debit <> credit)
);
CREATE OR REPLACE VIEW entries AS
  SELECT id,debit AS account,-cents AS delta FROM journal
  UNION ALL SELECT id,credit,cents FROM journal;
CREATE TABLE IF NOT EXISTS outbox (
  id uuid PRIMARY KEY REFERENCES journal,
  created timestamptz DEFAULT now(),
  sent timestamptz
);
CREATE INDEX IF NOT EXISTS pending ON outbox(created) WHERE sent IS NULL;
CREATE TABLE IF NOT EXISTS settlements (
  id uuid PRIMARY KEY,
  net bigint NOT NULL,
  received timestamptz DEFAULT now()
);
CREATE OR REPLACE VIEW reconciliation AS
  SELECT coalesce(j.id,s.id) AS id, e.delta AS expected, s.net AS actual,
    CASE WHEN j.id IS NULL THEN 'UNEXPECTED'
         WHEN s.id IS NULL AND o.sent IS NULL THEN 'QUEUED'
         WHEN s.id IS NULL AND o.sent > now()-interval '10 seconds' THEN 'PENDING'
         WHEN s.id IS NULL THEN 'MISSING'
         WHEN e.delta <> s.net THEN 'MISMATCH'
         ELSE 'MATCHED' END AS result
  FROM journal j JOIN outbox o USING(id)
  JOIN (SELECT id,delta FROM entries WHERE account='merchant') e USING(id)
  FULL OUTER JOIN settlements s ON s.id=j.id;

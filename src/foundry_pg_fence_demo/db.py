"""PostgreSQL schema and the small set of atomic SQL functions.

All state used by the demo lives in PostgreSQL.  The Python layer opens a
transaction for each function call and commits it before returning; no caller
holds a transaction while doing HTTP or cryptographic work.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import os
import re
import shutil
import subprocess
import uuid
from typing import Any, Iterator


def is_connection_loss(exc: Exception) -> bool:
    if isinstance(exc, OSError):
        return True
    try:
        from psycopg import OperationalError
    except ImportError:
        return False
    return isinstance(exc, OperationalError)


SCHEMA_SQL = r"""
CREATE EXTENSION IF NOT EXISTS btree_gist;
CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS pgf_workers (
    worker_id text PRIMARY KEY,
    epoch bigint NOT NULL,
    can_dispatch boolean NOT NULL DEFAULT true,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS pgf_ledger (
    ledger_id bigserial PRIMARY KEY,
    marker text NOT NULL UNIQUE,
    clinic_id bigint NOT NULL,
    principal text NOT NULL,
    patient_key text NOT NULL,
    provider_id bigint NOT NULL,
    chair_id bigint NOT NULL,
    start_at timestamptz NOT NULL,
    end_at timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','CANCELLED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (end_at > start_at)
);
CREATE INDEX IF NOT EXISTS pgf_ledger_patient_interval_idx
    ON pgf_ledger (patient_key, start_at, end_at) WHERE status = 'ACTIVE';
CREATE INDEX IF NOT EXISTS pgf_ledger_provider_interval_idx
    ON pgf_ledger (provider_id, start_at, end_at) WHERE status = 'ACTIVE';
CREATE INDEX IF NOT EXISTS pgf_ledger_chair_interval_idx
    ON pgf_ledger (chair_id, start_at, end_at) WHERE status = 'ACTIVE';
CREATE INDEX IF NOT EXISTS pgf_ledger_clinic_principal_velocity_idx
    ON pgf_ledger (clinic_id, principal, created_at) WHERE status = 'ACTIVE';

CREATE TABLE IF NOT EXISTS pgf_grants (
    grant_id uuid PRIMARY KEY,
    session_id uuid NOT NULL UNIQUE,
    intent_hash bytea NOT NULL,
    clinic_id bigint NOT NULL,
    principal text NOT NULL,
    patient_key text NOT NULL,
    provider_id bigint NOT NULL,
    chair_id bigint NOT NULL,
    start_at timestamptz NOT NULL,
    end_at timestamptz NOT NULL,
    marker text NOT NULL UNIQUE,
    snapshot_revision bigint NOT NULL,
    snapshot_observed_at timestamptz NOT NULL,
    worker_id text NOT NULL,
    epoch bigint NOT NULL,
    status text NOT NULL CHECK (status IN ('PREFLIGHT','DISPATCH_FENCED','PENDING_VERIFY','BOOKED','UNKNOWN','NEEDS_REVIEW','DENIED','REPLAY')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    deadline_at timestamptz NOT NULL,
    CHECK (end_at > start_at)
);
CREATE INDEX IF NOT EXISTS pgf_grants_resources_idx
    ON pgf_grants (clinic_id, start_at, end_at, status);
CREATE INDEX IF NOT EXISTS pgf_velocity_principal_idx ON pgf_grants(clinic_id,principal,created_at);
CREATE INDEX IF NOT EXISTS pgf_velocity_clinic_idx ON pgf_grants(clinic_id,created_at);
CREATE INDEX IF NOT EXISTS pgf_grants_session_intent_idx
    ON pgf_grants (session_id, intent_hash);

CREATE TABLE IF NOT EXISTS pgf_claims (
    claim_id bigserial PRIMARY KEY,
    grant_id uuid NOT NULL REFERENCES pgf_grants(grant_id),
    resource_key text NOT NULL,
    slot_range tstzrange NOT NULL,
    UNIQUE (grant_id, resource_key)
);
CREATE INDEX IF NOT EXISTS pgf_claims_resource_interval_idx
    ON pgf_claims USING gist (resource_key, slot_range);
ALTER TABLE pgf_claims DROP CONSTRAINT IF EXISTS pgf_claims_no_overlap;
ALTER TABLE pgf_claims ADD CONSTRAINT pgf_claims_no_overlap
    EXCLUDE USING gist (resource_key WITH =, slot_range WITH &&);

CREATE TABLE IF NOT EXISTS pgf_outbox (
    outbox_id bigserial PRIMARY KEY,
    grant_id uuid NOT NULL UNIQUE REFERENCES pgf_grants(grant_id),
    method text NOT NULL CHECK (method = 'GET'),
    route text NOT NULL,
    request_marker text NOT NULL,
    request_body_hash bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS pgf_outbox_grant_idx ON pgf_outbox (grant_id, created_at);

CREATE TABLE IF NOT EXISTS pgf_poll_attempts (
    poll_id bigserial PRIMARY KEY,
    grant_id uuid NOT NULL REFERENCES pgf_grants(grant_id),
    worker_id text NOT NULL,
    epoch bigint NOT NULL,
    attempt_no integer NOT NULL,
    phase text NOT NULL CHECK (phase IN ('START','RESULT')),
    outcome text,
    http_status integer,
    observed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (grant_id, attempt_no, phase)
);
CREATE INDEX IF NOT EXISTS pgf_poll_grant_idx ON pgf_poll_attempts (grant_id, attempt_no);

CREATE TABLE IF NOT EXISTS pgf_receipt_head (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    seq bigint NOT NULL,
    head_hash bytea NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO pgf_receipt_head(singleton, seq, head_hash)
VALUES (true, 0, decode(repeat('00', 32), 'hex'))
ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS pgf_receipts (
    seq bigint PRIMARY KEY,
    grant_id uuid NOT NULL REFERENCES pgf_grants(grant_id),
    verdict text NOT NULL CHECK (verdict IN ('DISPATCH_FENCED','BOOKED','PENDING_VERIFY','NEEDS_REVIEW','DENIED','UNKNOWN')),
    previous_hash bytea NOT NULL,
    receipt_hash bytea NOT NULL UNIQUE,
    canonical_bytes bytea NOT NULL,
    signature bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS pgf_receipts_grant_seq_idx ON pgf_receipts (grant_id, seq);
CREATE INDEX IF NOT EXISTS pgf_receipts_seq_hash_idx ON pgf_receipts (seq, previous_hash, receipt_hash);

-- Stripe proof state is deliberately separate from the appointment ledger.
-- No dental resource or velocity constraint is a finance policy.
CREATE TABLE IF NOT EXISTS pgf_stripe_grants (
    grant_id uuid PRIMARY KEY,
    action_key text NOT NULL UNIQUE,
    stripe_account_id text NOT NULL,
    payment_intent_id text NOT NULL,
    currency text NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    principal text NOT NULL,
    marker text NOT NULL UNIQUE CHECK (marker LIKE 'FDR1:%'),
    stripe_idempotency_key text NOT NULL UNIQUE,
    worker_id text NOT NULL,
    epoch bigint NOT NULL,
    status text NOT NULL CHECK (status IN ('DISPATCH_FENCED','PENDING_VERIFY','ACCEPTED','UNKNOWN','NEEDS_REVIEW','DENIED')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE pgf_stripe_grants ADD COLUMN IF NOT EXISTS preflight_refund_ids text[];
CREATE INDEX IF NOT EXISTS pgf_stripe_grants_lookup_idx
    ON pgf_stripe_grants (stripe_account_id, payment_intent_id, marker);

CREATE TABLE IF NOT EXISTS pgf_stripe_outbox (
    outbox_id bigserial PRIMARY KEY,
    grant_id uuid NOT NULL UNIQUE REFERENCES pgf_stripe_grants(grant_id),
    method text NOT NULL CHECK (method = 'GET'),
    route text NOT NULL CHECK (route = '/v1/refunds'),
    request_marker text NOT NULL,
    request_body_hash bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

ALTER TABLE pgf_stripe_outbox DROP CONSTRAINT IF EXISTS pgf_stripe_outbox_method_check;
UPDATE pgf_stripe_outbox SET method='GET' WHERE method='POST';
ALTER TABLE pgf_stripe_outbox ADD CONSTRAINT pgf_stripe_outbox_method_check CHECK (method='GET');

CREATE TABLE IF NOT EXISTS pgf_stripe_receipt_head (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    seq bigint NOT NULL,
    head_hash bytea NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO pgf_stripe_receipt_head(singleton, seq, head_hash)
VALUES (true, 0, decode(repeat('00', 32), 'hex'))
ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS pgf_stripe_receipts (
    seq bigint PRIMARY KEY,
    grant_id uuid NOT NULL REFERENCES pgf_stripe_grants(grant_id),
    verdict text NOT NULL CHECK (verdict IN ('DISPATCH_FENCED','ACCEPTED','UNKNOWN','NEEDS_REVIEW','DENIED')),
    previous_hash bytea NOT NULL,
    receipt_hash bytea NOT NULL UNIQUE,
    canonical_bytes bytea NOT NULL,
    signature bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS pgf_stripe_receipts_grant_seq_idx ON pgf_stripe_receipts (grant_id, seq);

DROP FUNCTION IF EXISTS pgf_stripe_mint_and_fence(uuid,text,text,text,text,bigint,text,text,text,text,bigint,boolean,bigint,bytea,bytea,bytea,bytea);
CREATE OR REPLACE FUNCTION pgf_stripe_mint_and_fence(
  p_grant_id uuid, p_action_key text, p_account text, p_intent text,
  p_currency text, p_amount bigint, p_principal text, p_marker text,
  p_idempotency_key text, p_worker_id text, p_epoch bigint, p_can_dispatch boolean,
  p_prev_seq bigint, p_prev_hash bytea, p_raw bytea, p_sig bytea, p_hash bytea, p_preflight_ids text[]
) RETURNS TABLE(outcome text, grant_id uuid, reason text) LANGUAGE plpgsql AS $$
DECLARE existing pgf_stripe_grants%ROWTYPE; worker pgf_workers%ROWTYPE; h pgf_stripe_receipt_head%ROWTYPE;
BEGIN
  SELECT * INTO worker FROM pgf_workers WHERE worker_id=p_worker_id FOR UPDATE;
  IF NOT FOUND OR worker.epoch <> p_epoch THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'STALE_EPOCH'; RETURN;
  END IF;
  IF NOT worker.can_dispatch OR NOT p_can_dispatch THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'RECOVERY_CANNOT_DISPATCH'; RETURN;
  END IF;
  IF p_account !~ '^acct_[A-Za-z0-9]+$' OR p_intent !~ '^pi_[A-Za-z0-9]+$'
     OR p_currency !~ '^[a-z]{3}$' OR p_amount <= 0 OR p_principal = ''
     OR p_marker !~ '^FDR1:[0-9a-f]{64}$' THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'INVALID_STRIPE_GRANT'; RETURN;
  END IF;
  PERFORM pg_advisory_xact_lock(hashtextextended(p_action_key, 31));
  SELECT * INTO existing FROM pgf_stripe_grants WHERE action_key=p_action_key FOR UPDATE;
  IF FOUND THEN
    IF existing.stripe_account_id=p_account AND existing.payment_intent_id=p_intent
       AND existing.currency=p_currency AND existing.amount=p_amount
       AND existing.principal=p_principal AND existing.marker=p_marker
       AND existing.stripe_idempotency_key=p_idempotency_key THEN
      RETURN QUERY SELECT 'REPLAY', existing.grant_id, existing.status; RETURN;
    END IF;
    IF existing.amount <> p_amount OR existing.currency <> p_currency THEN
      RETURN QUERY SELECT 'DENIED', existing.grant_id, 'AMOUNT_DRIFT_REJECTED'; RETURN;
    END IF;
    RETURN QUERY SELECT 'DENIED', existing.grant_id, 'STRIPE_ACTION_INTENT_IMMUTABLE'; RETURN;
  END IF;
  SELECT * INTO h FROM pgf_stripe_receipt_head WHERE singleton FOR UPDATE;
  IF h.seq<>p_prev_seq OR h.head_hash<>p_prev_hash THEN
    RETURN QUERY SELECT 'RETRY', p_grant_id, 'HEAD_MOVED'; RETURN;
  END IF;
  IF digest(p_raw,'sha256')<>p_hash THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'RECEIPT_HASH_MISMATCH'; RETURN;
  END IF;
  INSERT INTO pgf_stripe_grants(grant_id,action_key,stripe_account_id,payment_intent_id,currency,amount,
      principal,marker,stripe_idempotency_key,worker_id,epoch,status,preflight_refund_ids)
    VALUES(p_grant_id,p_action_key,p_account,p_intent,p_currency,p_amount,p_principal,p_marker,
      p_idempotency_key,p_worker_id,p_epoch,'DISPATCH_FENCED',p_preflight_ids);
  INSERT INTO pgf_stripe_outbox(grant_id,method,route,request_marker,request_body_hash)
    VALUES(p_grant_id,'GET','/v1/refunds',p_marker,digest(p_idempotency_key || ':' || p_marker,'sha256'));
  INSERT INTO pgf_stripe_receipts(seq,grant_id,verdict,previous_hash,receipt_hash,canonical_bytes,signature)
    VALUES(h.seq+1,p_grant_id,'DISPATCH_FENCED',h.head_hash,p_hash,p_raw,p_sig);
  UPDATE pgf_stripe_receipt_head SET seq=h.seq+1, head_hash=p_hash, updated_at=clock_timestamp() WHERE singleton;
  RETURN QUERY SELECT 'DISPATCH', p_grant_id, 'DISPATCH_FENCED';
END $$;

CREATE OR REPLACE FUNCTION pgf_stripe_claim_dispatch(p_grant uuid, p_worker text, p_epoch bigint)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  UPDATE pgf_stripe_grants SET status='PENDING_VERIFY', worker_id=p_worker, epoch=p_epoch,
      updated_at=clock_timestamp()
    WHERE grant_id=p_grant AND status='DISPATCH_FENCED' AND worker_id=p_worker AND epoch=p_epoch
      AND EXISTS(SELECT 1 FROM pgf_workers w WHERE w.worker_id=p_worker AND w.epoch=p_epoch AND w.can_dispatch);
  RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION pgf_stripe_take_recovery(p_grant uuid, p_worker text, p_epoch bigint)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE w pgf_workers%ROWTYPE;
BEGIN
  SELECT * INTO w FROM pgf_workers WHERE worker_id=p_worker FOR UPDATE;
  IF NOT FOUND OR w.epoch<>p_epoch OR w.can_dispatch THEN RETURN false; END IF;
  UPDATE pgf_stripe_grants g SET worker_id=p_worker,epoch=p_epoch,updated_at=clock_timestamp()
    WHERE g.grant_id=p_grant AND g.status IN ('DISPATCH_FENCED','PENDING_VERIFY','UNKNOWN')
      AND g.updated_at <= clock_timestamp()-interval '250 milliseconds'
      AND EXISTS(SELECT 1 FROM pgf_stripe_outbox o WHERE o.grant_id=p_grant AND o.method='GET');
  RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION pgf_stripe_append_receipt(
  p_grant uuid, p_worker text, p_epoch bigint, p_verdict text,
  p_raw bytea, p_sig bytea, p_prev_seq bigint, p_prev_hash bytea, p_hash bytea
) RETURNS TABLE(outcome text, seq bigint, head_hash bytea, reason text) LANGUAGE plpgsql AS $$
DECLARE w pgf_workers%ROWTYPE; g pgf_stripe_grants%ROWTYPE; h pgf_stripe_receipt_head%ROWTYPE; n bigint;
BEGIN
  SELECT * INTO w FROM pgf_workers WHERE worker_id=p_worker FOR UPDATE;
  IF NOT FOUND OR w.epoch<>p_epoch THEN RETURN QUERY SELECT 'DENIED',NULL::bigint,NULL::bytea,'STALE_EPOCH'; RETURN; END IF;
  SELECT * INTO g FROM pgf_stripe_grants WHERE grant_id=p_grant FOR UPDATE;
  IF NOT FOUND THEN RETURN QUERY SELECT 'DENIED',NULL::bigint,NULL::bytea,'UNKNOWN_GRANT'; RETURN; END IF;
  IF g.worker_id<>p_worker OR g.epoch<>p_epoch THEN
    RETURN QUERY SELECT 'DENIED',NULL::bigint,NULL::bytea,'STALE_GRANT_EPOCH'; RETURN;
  END IF;
  SELECT * INTO h FROM pgf_stripe_receipt_head WHERE singleton FOR UPDATE;
  IF g.status IN ('ACCEPTED','NEEDS_REVIEW','DENIED') THEN
    RETURN QUERY SELECT 'REPLAY',NULL::bigint,h.head_hash,'VERDICT_ALREADY_COMMITTED'; RETURN;
  END IF;
  IF h.seq<>p_prev_seq OR h.head_hash<>p_prev_hash THEN
    RETURN QUERY SELECT 'RETRY',h.seq,h.head_hash,'HEAD_MOVED'; RETURN;
  END IF;
  IF p_verdict NOT IN ('ACCEPTED','UNKNOWN','NEEDS_REVIEW','DENIED') OR digest(p_raw,'sha256')<>p_hash THEN
    RETURN QUERY SELECT 'DENIED',h.seq,h.head_hash,'RECEIPT_INVALID'; RETURN;
  END IF;
  n := h.seq + 1;
  INSERT INTO pgf_stripe_receipts(seq,grant_id,verdict,previous_hash,receipt_hash,canonical_bytes,signature)
    VALUES(n,p_grant,p_verdict,p_prev_hash,p_hash,p_raw,p_sig);
  UPDATE pgf_stripe_receipt_head SET seq=n,head_hash=p_hash,updated_at=clock_timestamp() WHERE singleton;
  UPDATE pgf_stripe_grants SET status=p_verdict,updated_at=clock_timestamp() WHERE grant_id=p_grant;
  RETURN QUERY SELECT 'APPENDED',n,p_hash,'SIGNED_RECEIPT_COMMITTED';
END $$;

CREATE OR REPLACE FUNCTION pgf_start_worker(p_worker_id text, p_can_dispatch boolean)
RETURNS TABLE(epoch bigint, can_dispatch boolean) LANGUAGE plpgsql AS $$
DECLARE e bigint;
BEGIN
  INSERT INTO pgf_workers(worker_id, epoch, can_dispatch)
  VALUES (p_worker_id, 1, p_can_dispatch)
  ON CONFLICT (worker_id) DO UPDATE
    SET epoch = pgf_workers.epoch + 1,
        can_dispatch = EXCLUDED.can_dispatch,
        updated_at = clock_timestamp()
  RETURNING pgf_workers.epoch, pgf_workers.can_dispatch INTO e, can_dispatch;
  epoch := e;
  RETURN NEXT;
END $$;

CREATE OR REPLACE FUNCTION pgf_admit_and_fence(
  p_grant_id uuid, p_session_id uuid, p_intent_hash bytea,
  p_worker_id text, p_epoch bigint, p_can_dispatch boolean,
  p_clinic_id bigint, p_principal text, p_patient_key text,
  p_provider_id bigint, p_chair_id bigint, p_start_at timestamptz,
  p_end_at timestamptz, p_marker text, p_snapshot_revision bigint,
  p_snapshot_observed_at timestamptz, p_deadline_at timestamptz,
  p_max_snapshot_age interval, p_velocity_cap integer, p_clinic_cap integer,
  p_prev_seq bigint, p_prev_hash bytea, p_raw bytea, p_sig bytea, p_hash bytea
) RETURNS TABLE(outcome text, grant_id uuid, reason text) LANGUAGE plpgsql AS $$
DECLARE existing pgf_grants%ROWTYPE; worker pgf_workers%ROWTYPE; r text; h pgf_receipt_head%ROWTYPE;
BEGIN
  SELECT * INTO worker FROM pgf_workers WHERE worker_id = p_worker_id FOR UPDATE;
  IF NOT FOUND OR worker.epoch <> p_epoch THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'STALE_EPOCH'; RETURN;
  END IF;

  PERFORM pg_advisory_xact_lock(hashtextextended(p_session_id::text, 8));
  PERFORM pg_advisory_xact_lock(hashtextextended(p_clinic_id::text, 9));
  SELECT * INTO existing FROM pgf_grants g WHERE g.session_id = p_session_id FOR UPDATE;
  IF FOUND THEN
    IF existing.intent_hash <> p_intent_hash THEN
      RETURN QUERY SELECT 'DENIED', existing.grant_id, 'SESSION_INTENT_IMMUTABLE'; RETURN;
    END IF;
    RETURN QUERY SELECT 'REPLAY', existing.grant_id, existing.status; RETURN;
  END IF;
  IF NOT worker.can_dispatch OR NOT p_can_dispatch THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'RECOVERY_CANNOT_DISPATCH'; RETURN;
  END IF;
  IF p_snapshot_observed_at < clock_timestamp() - p_max_snapshot_age THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'STALE_SNAPSHOT'; RETURN;
  END IF;
  IF p_snapshot_observed_at > clock_timestamp() + interval '5 seconds' THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'SNAPSHOT_CLOCK_SKEW'; RETURN;
  END IF;
  IF p_end_at <= p_start_at OR p_deadline_at <= clock_timestamp() THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'INVALID_WINDOW'; RETURN;
  END IF;
  IF EXISTS (SELECT 1 FROM pgf_ledger l WHERE l.status='ACTIVE' AND
      (l.patient_key=p_patient_key OR l.provider_id=p_provider_id OR l.chair_id=p_chair_id OR
       (l.clinic_id=p_clinic_id AND l.principal=p_principal)) AND
      tstzrange(l.start_at,l.end_at,'[)') && tstzrange(p_start_at,p_end_at,'[)')) THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'LEDGER_OVERLAP'; RETURN;
  END IF;
  IF (SELECT count(*) FROM pgf_grants g WHERE g.clinic_id=p_clinic_id AND g.principal=p_principal
      AND g.created_at > clock_timestamp() - interval '5 minutes') >= p_velocity_cap THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'PRINCIPAL_VELOCITY_CAP'; RETURN;
  END IF;
  IF (SELECT count(*) FROM pgf_grants g WHERE g.clinic_id=p_clinic_id
      AND g.created_at > clock_timestamp() - interval '1 hour') >= p_clinic_cap THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'CLINIC_VELOCITY_CAP'; RETURN;
  END IF;
  SELECT * INTO h FROM pgf_receipt_head WHERE singleton FOR UPDATE;
  IF h.seq<>p_prev_seq OR h.head_hash<>p_prev_hash THEN
    RETURN QUERY SELECT 'RETRY', p_grant_id, 'HEAD_MOVED'; RETURN;
  END IF;
  IF digest(p_raw,'sha256')<>p_hash THEN
    RETURN QUERY SELECT 'DENIED', p_grant_id, 'RECEIPT_HASH_MISMATCH'; RETURN;
  END IF;
  INSERT INTO pgf_grants(grant_id,session_id,intent_hash,clinic_id,principal,patient_key,provider_id,chair_id,
      start_at,end_at,marker,snapshot_revision,snapshot_observed_at,worker_id,epoch,status,deadline_at)
    VALUES (p_grant_id,p_session_id,p_intent_hash,p_clinic_id,p_principal,p_patient_key,p_provider_id,p_chair_id,
      p_start_at,p_end_at,p_marker,p_snapshot_revision,p_snapshot_observed_at,p_worker_id,p_epoch,'PREFLIGHT',p_deadline_at);
  FOREACH r IN ARRAY ARRAY['patient:'||p_patient_key, 'provider:'||p_provider_id::text,
                            'chair:'||p_chair_id::text]
  LOOP
    INSERT INTO pgf_claims(grant_id, resource_key, slot_range)
      VALUES (p_grant_id, r, tstzrange(p_start_at,p_end_at,'[)'));
  END LOOP;
  UPDATE pgf_grants g SET status='DISPATCH_FENCED' WHERE g.grant_id=p_grant_id AND g.status='PREFLIGHT' AND g.epoch=p_epoch;
  IF NOT FOUND THEN RAISE EXCEPTION 'fence CAS lost'; END IF;
  INSERT INTO pgf_outbox(grant_id,method,route,request_marker,request_body_hash)
    VALUES(p_grant_id,'GET','/appointments',p_marker,digest(p_marker,'sha256'));
  INSERT INTO pgf_receipts(seq,grant_id,verdict,previous_hash,receipt_hash,canonical_bytes,signature)
    VALUES(h.seq+1,p_grant_id,'DISPATCH_FENCED',h.head_hash,p_hash,p_raw,p_sig);
  UPDATE pgf_receipt_head SET seq=h.seq+1, head_hash=p_hash WHERE singleton;
  RETURN QUERY SELECT 'DISPATCH', p_grant_id, 'DISPATCH_FENCED';
EXCEPTION WHEN exclusion_violation THEN
  RETURN QUERY SELECT 'DENIED', p_grant_id, 'RESOURCE_OVERLAP';
END $$;

DROP FUNCTION IF EXISTS pgf_dispatch_fenced(uuid,text,bigint);

CREATE OR REPLACE FUNCTION pgf_take_recovery(p_grant uuid, p_worker text, p_epoch bigint)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE w pgf_workers%ROWTYPE;
BEGIN
  SELECT * INTO w FROM pgf_workers WHERE worker_id=p_worker FOR UPDATE;
  IF NOT FOUND OR w.epoch<>p_epoch OR w.can_dispatch THEN RETURN false; END IF;
  UPDATE pgf_grants g SET worker_id=p_worker,epoch=p_epoch,
        deadline_at=clock_timestamp()+interval '2 seconds',updated_at=clock_timestamp()
    WHERE g.grant_id=p_grant AND g.status IN ('DISPATCH_FENCED','UNKNOWN','PENDING_VERIFY')
      AND g.deadline_at <= clock_timestamp()
      AND EXISTS(SELECT 1 FROM pgf_outbox o WHERE o.grant_id=p_grant AND o.method='GET');
  RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION pgf_claim_dispatch(p_grant uuid,p_worker text,p_epoch bigint)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  UPDATE pgf_grants g SET status='PENDING_VERIFY',updated_at=clock_timestamp()
    WHERE g.grant_id=p_grant AND g.worker_id=p_worker AND g.epoch=p_epoch
      AND g.status='DISPATCH_FENCED' AND g.deadline_at > clock_timestamp()
      AND EXISTS(SELECT 1 FROM pgf_workers w WHERE w.worker_id=p_worker
        AND w.epoch=p_epoch AND w.can_dispatch);
  RETURN FOUND;
END $$;

CREATE OR REPLACE FUNCTION pgf_release_claim(p_grant uuid, p_worker text, p_epoch bigint)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE w pgf_workers%ROWTYPE; g pgf_grants%ROWTYPE;
BEGIN
  SELECT * INTO w FROM pgf_workers WHERE worker_id=p_worker FOR UPDATE;
  SELECT * INTO g FROM pgf_grants WHERE grant_id=p_grant FOR UPDATE;
  IF w.worker_id IS NULL OR g.grant_id IS NULL OR w.epoch<>p_epoch OR g.worker_id<>p_worker OR g.epoch<>p_epoch
     OR g.status NOT IN ('PREFLIGHT','DENIED') THEN
    RETURN false;
  END IF;
  DELETE FROM pgf_claims WHERE grant_id=p_grant;
  RETURN true;
END $$;

CREATE OR REPLACE FUNCTION pgf_record_poll(p_grant_id uuid, p_worker_id text, p_epoch bigint,
                                           p_attempt integer, p_phase text, p_outcome text, p_http_status integer)
RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE w pgf_workers%ROWTYPE; g pgf_grants%ROWTYPE;
BEGIN
  SELECT * INTO w FROM pgf_workers WHERE worker_id=p_worker_id FOR UPDATE;
  SELECT * INTO g FROM pgf_grants WHERE grant_id=p_grant_id;
  IF w.worker_id IS NULL OR g.grant_id IS NULL OR w.epoch<>p_epoch OR
     (w.can_dispatch AND (g.worker_id<>p_worker_id OR g.epoch<>p_epoch)) THEN RETURN false; END IF;
  INSERT INTO pgf_poll_attempts(grant_id,worker_id,epoch,attempt_no,phase,outcome,http_status)
    VALUES (p_grant_id,p_worker_id,p_epoch,p_attempt,p_phase,p_outcome,p_http_status)
    ON CONFLICT (grant_id,attempt_no,phase) DO UPDATE SET outcome=EXCLUDED.outcome,http_status=EXCLUDED.http_status;
  RETURN true;
END $$;

CREATE OR REPLACE FUNCTION pgf_append_verdict_receipt(
  p_grant_id uuid, p_worker_id text, p_epoch bigint, p_verdict text,
  p_canonical_bytes bytea, p_signature bytea, p_previous_seq bigint,
  p_previous_hash bytea, p_receipt_hash bytea)
RETURNS TABLE(outcome text, seq bigint, head_hash bytea, reason text) LANGUAGE plpgsql AS $$
DECLARE w pgf_workers%ROWTYPE; g pgf_grants%ROWTYPE; h pgf_receipt_head%ROWTYPE; n bigint;
BEGIN
  SELECT * INTO w FROM pgf_workers WHERE worker_id=p_worker_id FOR UPDATE;
  IF NOT FOUND OR w.epoch<>p_epoch THEN RETURN QUERY SELECT 'DENIED',NULL::bigint,NULL::bytea,'STALE_EPOCH'; RETURN; END IF;
  SELECT * INTO g FROM pgf_grants WHERE grant_id=p_grant_id FOR UPDATE;
  IF NOT FOUND THEN RETURN QUERY SELECT 'DENIED',NULL::bigint,NULL::bytea,'UNKNOWN_GRANT'; RETURN; END IF;
  IF g.worker_id<>p_worker_id OR g.epoch<>p_epoch THEN
    RETURN QUERY SELECT 'DENIED',NULL::bigint,NULL::bytea,'STALE_GRANT_EPOCH'; RETURN;
  END IF;
  SELECT * INTO h FROM pgf_receipt_head WHERE singleton FOR UPDATE;
  IF g.status IN ('BOOKED','NEEDS_REVIEW','DENIED') THEN
    RETURN QUERY SELECT 'REPLAY',NULL::bigint,h.head_hash,'VERDICT_ALREADY_COMMITTED'; RETURN;
  END IF;
  IF h.seq<>p_previous_seq OR h.head_hash<>p_previous_hash THEN
    RETURN QUERY SELECT 'RETRY',h.seq,h.head_hash,'HEAD_MOVED'; RETURN;
  END IF;
  IF digest(p_canonical_bytes,'sha256')<>p_receipt_hash THEN
    RETURN QUERY SELECT 'DENIED',h.seq,h.head_hash,'RECEIPT_HASH_MISMATCH'; RETURN;
  END IF;
  n := h.seq + 1;
  INSERT INTO pgf_receipts(seq,grant_id,verdict,previous_hash,receipt_hash,canonical_bytes,signature)
    VALUES(n,p_grant_id,p_verdict,p_previous_hash,p_receipt_hash,p_canonical_bytes,p_signature);
  UPDATE pgf_receipt_head SET seq=n,head_hash=p_receipt_hash,updated_at=clock_timestamp() WHERE singleton;
  UPDATE pgf_grants SET status=p_verdict,updated_at=clock_timestamp() WHERE grant_id=p_grant_id;
  RETURN QUERY SELECT 'APPENDED',n,p_receipt_hash,'SIGNED_RECEIPT_COMMITTED';
END $$;
"""


@dataclass(frozen=True)
class Grant:
    grant_id: str
    session_id: str
    marker: str
    outcome: str
    reason: str
    epoch: int


class Database:
    """Thin psycopg wrapper with a bounded real-PostgreSQL psql fallback."""

    def __init__(self, dsn: str, *, before_commit=None):
        try:
            import psycopg
        except ImportError:  # pragma: no cover - exercised on restricted hosts
            self.psycopg = None
            self._psql = PsqlDatabase(dsn)
        else:
            self.psycopg = psycopg
            self._psql = None
        self.dsn = dsn
        self.before_commit = before_commit

    def connect(self):
        if self._psql is not None:
            return self._psql.connect()
        conn = self.psycopg.connect(self.dsn, autocommit=False, prepare_threshold=0)
        with conn.cursor() as cur:
            cur.execute("SET synchronous_commit = on")
            cur.execute("SELECT current_setting('fsync'), current_setting('full_page_writes')")
            if cur.fetchone() != ("on", "on"):
                raise RuntimeError("database durability settings must be on")
        conn.commit()
        return conn

    def open_pool(self, size: int = 4, *, min_size: int | None = None) -> "PooledDatabase":
        if self._psql is not None:
            raise RuntimeError("warmed psycopg pool unavailable; install the pg-fence optional dependencies")
        return PooledDatabase(self, size, min_size=size if min_size is None else min_size)

    def install(self) -> None:
        if self._psql is not None:
            self._psql.install()
            return
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute(SCHEMA_SQL, prepare=False)
            conn.commit()

    def call(self, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        if self._psql is not None:
            return self._psql.call(sql, params)
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall() if cur.description else []
            if self.before_commit is not None:
                self.before_commit(conn, sql, params)
            conn.commit()
            return rows

    def start_worker(self, worker_id: str, can_dispatch: bool = True) -> tuple[int, bool]:
        row = self.call("SELECT epoch, can_dispatch FROM pgf_start_worker(%s,%s)", (worker_id, can_dispatch))[0]
        return int(row[0]), bool(row[1])

    def seed_ledger(self, *, marker: str, clinic_id: int, principal: str, patient_key: str,
                    provider_id: int, chair_id: int, start_at: datetime, end_at: datetime) -> None:
        self.call("""INSERT INTO pgf_ledger(marker,clinic_id,principal,patient_key,provider_id,chair_id,start_at,end_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT(marker) DO UPDATE SET status='ACTIVE', start_at=EXCLUDED.start_at, end_at=EXCLUDED.end_at""",
                  (marker, clinic_id, principal, patient_key, provider_id, chair_id, start_at, end_at))

    def mutate_ledger(self, marker: str, *, action: str) -> None:
        if action == "edit":
            self.call("UPDATE pgf_ledger SET patient_key='edited-synthetic-key' WHERE marker=%s", (marker,))
        elif action == "delete":
            self.call("DELETE FROM pgf_ledger WHERE marker=%s", (marker,))
        else:
            raise ValueError(action)

    def clear_demo(self) -> None:
        if self._psql is not None:
            self.call("TRUNCATE pgf_receipts,pgf_poll_attempts,pgf_outbox,pgf_claims,pgf_grants,pgf_ledger RESTART IDENTITY CASCADE")
            self.call("UPDATE pgf_receipt_head SET seq=0, head_hash=decode(repeat('00',32),'hex') WHERE singleton")
            return
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute("TRUNCATE pgf_receipts,pgf_poll_attempts,pgf_outbox,pgf_claims,pgf_grants,pgf_ledger RESTART IDENTITY CASCADE")
                cur.execute("UPDATE pgf_receipt_head SET seq=0, head_hash=decode(repeat('00',32),'hex') WHERE singleton")
            conn.commit()

    def clear_stripe_demo(self) -> None:
        """Clear only this proof's tables; never reset the appointment prototype."""
        if self._psql is not None:
            self.call("TRUNCATE pgf_stripe_receipts,pgf_stripe_outbox,pgf_stripe_grants RESTART IDENTITY CASCADE")
            self.call("UPDATE pgf_stripe_receipt_head SET seq=0, head_hash=decode(repeat('00',32),'hex') WHERE singleton")
            return
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute("TRUNCATE pgf_stripe_receipts,pgf_stripe_outbox,pgf_stripe_grants RESTART IDENTITY CASCADE")
                cur.execute("UPDATE pgf_stripe_receipt_head SET seq=0, head_hash=decode(repeat('00',32),'hex') WHERE singleton")
            conn.commit()

    def head(self) -> tuple[int, bytes]:
        row = self.call("SELECT seq, head_hash FROM pgf_receipt_head WHERE singleton")[0]
        return int(row[0]), bytes(row[1])

    def stripe_head(self) -> tuple[int, bytes]:
        row = self.call("SELECT seq, head_hash FROM pgf_stripe_receipt_head WHERE singleton")[0]
        return int(row[0]), bytes(row[1])

    def receipts(self) -> list[tuple[Any, ...]]:
        return self.call("SELECT seq,grant_id,verdict,previous_hash,receipt_hash,canonical_bytes,signature FROM pgf_receipts ORDER BY seq")

    def stripe_receipts(self) -> list[tuple[Any, ...]]:
        return self.call("SELECT seq,grant_id,verdict,previous_hash,receipt_hash,canonical_bytes,signature FROM pgf_stripe_receipts ORDER BY seq")

    def count(self, table: str) -> int:
        if table not in {"pgf_outbox", "pgf_receipts", "pgf_grants", "pgf_poll_attempts",
                         "pgf_stripe_outbox", "pgf_stripe_receipts", "pgf_stripe_grants"}:
            raise ValueError(table)
        return int(self.call(f"SELECT count(*) FROM {table}")[0][0])

    def grant_status(self, grant_id: str) -> str:
        return str(self.call("SELECT status FROM pgf_grants WHERE grant_id=%s", (grant_id,))[0][0])


class PsqlDatabase:
    """Real PostgreSQL fallback when the package index is unavailable.

    Every call is a separate `psql` process, so this backend is intentionally
    not eligible for the warmed connection-pool benchmark.
    """

    def __init__(self, dsn: str):
        self.dsn = dsn
        self.psql = shutil.which("psql") or shutil.which("psql.exe")
        if not self.psql:
            raise RuntimeError("psycopg unavailable and psql executable was not found")
        pairs = dict(re.findall(r"(\w+)=('(?:[^']|'')*'|[^\s]+)", dsn))
        self.args: list[str] = []
        for key, option in (("host", "--host"), ("port", "--port"), ("user", "--username"), ("dbname", "--dbname")):
            if key in pairs:
                value = pairs[key]
                if value.startswith("'") and value.endswith("'"):
                    value = value[1:-1].replace("''", "'")
                self.args += [option, value]

    @staticmethod
    def _literal(value: Any) -> str:
        if value is None: return "NULL"
        if isinstance(value, bool): return "TRUE" if value else "FALSE"
        if isinstance(value, bytes): return "decode('" + value.hex() + "','hex')"
        if isinstance(value, timedelta): return "interval '" + str(value.total_seconds()) + " seconds'"
        if isinstance(value, datetime): return "'" + value.isoformat() + "'::timestamptz"
        if isinstance(value, (int, float)): return str(value)
        return "'" + str(value).replace("'", "''") + "'"

    def _bind(self, sql: str, params: tuple[Any, ...]) -> str:
        for value in params:
            if "%s" not in sql:
                raise ValueError("parameter count exceeds placeholders")
            sql = sql.replace("%s", self._literal(value), 1)
        return sql

    def _run(self, sql: str) -> subprocess.CompletedProcess[str]:
        command = [self.psql, "-X", "-q", "-A", "-t", "-F", "\t", "-v", "ON_ERROR_STOP=1", *self.args, "-c", sql]
        return subprocess.run(command, capture_output=True, text=True, timeout=30,
                              env={**os.environ, "PGCONNECT_TIMEOUT": "3"})

    def connect(self):
        raise RuntimeError("psycopg connection objects are unavailable in psql fallback")

    def install(self) -> None:
        result = self._run(SCHEMA_SQL)
        if result.returncode:
            raise RuntimeError(result.stderr.strip())

    def call(self, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        statement = "SET synchronous_commit=on; SET bytea_output='hex'; " + self._bind(sql, params)
        result = self._run(statement)
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        rows: list[tuple[Any, ...]] = []
        for line in result.stdout.splitlines():
            if not line:
                continue
            values = line.split("\t")
            parsed: list[Any] = []
            for value in values:
                if value == "NULL": parsed.append(None)
                elif value.startswith("\\x"): parsed.append(bytes.fromhex(value[2:]))
                elif value in {"t", "f"}: parsed.append(value == "t")
                else: parsed.append(value)
            rows.append(tuple(parsed))
        return rows


class PooledDatabase:
    """Small local connection pool with server-side prepared statements on."""

    def __init__(self, base: Database, size: int, *, min_size: int | None = None):
        from threading import Condition
        if size < 1 or min_size is not None and not 0 <= min_size <= size:
            raise ValueError("expected 0 <= min_size <= size and size > 0")
        self.base = base
        self.dsn = base.dsn
        self._ready = Condition()
        self._max_size = size
        self._created = 0
        self._available = []
        self._closed = False
        for _ in range(size if min_size is None else min_size):
            try:
                conn = base.connect()
            except BaseException:
                self.close()
                raise
            self._available.append(conn)
            self._created += 1

    def _checkout(self):
        with self._ready:
            if not self._ready.wait_for(
                lambda: self._closed or self._available or self._created < self._max_size,
                timeout=5.0,
            ):
                raise TimeoutError("PostgreSQL connection pool exhausted")
            if self._closed:
                raise RuntimeError("PostgreSQL pool closed")
            if self._available:
                return self._available.pop()
            self._created += 1  # Reserve capacity, connect outside pool lock.
        try:
            return self.base.connect()
        except BaseException:
            with self._ready:
                self._created -= 1
                self._ready.notify()
            raise

    def call(self, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        conn = self._checkout()
        reusable = True
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall() if cur.description else []
            if self.base.before_commit is not None:
                self.base.before_commit(conn, sql, params)
            conn.commit()
            return rows
        except BaseException:
            try:
                conn.rollback()
            except Exception:
                reusable = False
            raise
        finally:
            with self._ready:
                if reusable and not conn.closed and not self._closed:
                    self._available.append(conn)
                else:
                    conn.close()
                    self._created -= 1
                self._ready.notify()

    def head(self) -> tuple[int, bytes]:
        row = self.call("SELECT seq, head_hash FROM pgf_receipt_head WHERE singleton")[0]
        return int(row[0]), bytes(row[1])

    def stripe_head(self) -> tuple[int, bytes]:
        row = self.call("SELECT seq, head_hash FROM pgf_stripe_receipt_head WHERE singleton")[0]
        return int(row[0]), bytes(row[1])

    def start_worker(self, worker_id: str, can_dispatch: bool = True) -> tuple[int, bool]:
        row = self.call("SELECT epoch, can_dispatch FROM pgf_start_worker(%s,%s)", (worker_id, can_dispatch))[0]
        return int(row[0]), bool(row[1])

    def grant_status(self, grant_id: str) -> str:
        return str(self.call("SELECT status FROM pgf_grants WHERE grant_id=%s", (grant_id,))[0][0])

    def close(self) -> None:
        with self._ready:
            self._closed = True
            for conn in self._available:
                conn.close()
            self._created -= len(self._available)
            self._available.clear()
            self._ready.notify_all()

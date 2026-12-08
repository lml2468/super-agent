-- Initial MySQL 8.4 schema. Tables are declared in foreign-key order.

CREATE TABLE IF NOT EXISTS connector_instances (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  name VARCHAR(200) NOT NULL,
  state ENUM('active','paused','revoked') NOT NULL,
  revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
  PRIMARY KEY (tenant_id, workspace_id, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ingress_events (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  external_id VARBINARY(255) NOT NULL,
  source_revision VARBINARY(128) NOT NULL,
  digest BINARY(32) NOT NULL,
  event_type VARCHAR(127) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  schema_version SMALLINT UNSIGNED NOT NULL,
  event_document JSON NOT NULL,
  accepted_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id, workspace_id, id),
  UNIQUE KEY ingress_source_event (tenant_id, workspace_id, connector_id, external_id, source_revision),
  FOREIGN KEY (tenant_id, workspace_id, connector_id)
    REFERENCES connector_instances (tenant_id, workspace_id, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS event_work (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  queue_name ENUM('attention','routing') NOT NULL,
  event_id BINARY(16) NOT NULL,
  status ENUM('pending','claimed','done') NOT NULL DEFAULT 'pending',
  available_at DATETIME(6) NOT NULL,
  claim_id BINARY(16) NULL,
  claim_until DATETIME(6) NULL,
  attempts INT UNSIGNED NOT NULL DEFAULT 0,
  completed_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id, workspace_id, id),
  UNIQUE KEY event_consumer (tenant_id, workspace_id, queue_name, event_id),
  KEY event_ready (tenant_id,workspace_id,queue_name,status,available_at,id),
  KEY event_claim_expiry (tenant_id,workspace_id,queue_name,status,claim_until,id),
  FOREIGN KEY (tenant_id,workspace_id,event_id)
    REFERENCES ingress_events (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS event_decisions (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  queue_name ENUM('attention','routing') NOT NULL,
  event_id BINARY(16) NOT NULL,
  disposition VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  decision_document JSON NOT NULL,
  decided_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id, workspace_id, queue_name, event_id),
  FOREIGN KEY (tenant_id,workspace_id,queue_name,event_id)
    REFERENCES event_work (tenant_id,workspace_id,queue_name,event_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS event_rules (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  event_type VARCHAR(127) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  target ENUM('critical_inbox','ticket') NOT NULL,
  recipient_id BINARY(16) NOT NULL,
  business_field VARCHAR(100) NULL,
  revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
  enabled BOOLEAN NOT NULL DEFAULT TRUE,
  PRIMARY KEY (tenant_id, workspace_id, id),
  UNIQUE KEY event_rule_source (tenant_id, workspace_id, connector_id, event_type, target),
  FOREIGN KEY (tenant_id, workspace_id, connector_id)
    REFERENCES connector_instances (tenant_id, workspace_id, id),
  CHECK (target <> 'ticket' OR business_field IS NOT NULL)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS attention_inbox (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  recipient_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  event_id BINARY(16) NOT NULL,
  rule_id BINARY(16) NOT NULL,
  rule_revision BIGINT UNSIGNED NOT NULL,
  published_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id, workspace_id, id),
  UNIQUE KEY attention_once (tenant_id, workspace_id, recipient_id, event_id, rule_id),
  KEY recipient_inbox (tenant_id, workspace_id, recipient_id, published_at, id),
  FOREIGN KEY (tenant_id,workspace_id,event_id) REFERENCES ingress_events (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,rule_id) REFERENCES event_rules (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS tickets (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  rule_id BINARY(16) NOT NULL,
  rule_revision BIGINT UNSIGNED NOT NULL,
  business_key VARBINARY(255) NOT NULL,
  owner_id BINARY(16) NOT NULL,
  first_event_id BINARY(16) NOT NULL,
  state ENUM('open','closed') NOT NULL DEFAULT 'open',
  revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id, workspace_id, id),
  UNIQUE KEY ticket_slot (tenant_id, workspace_id, rule_id, business_key),
  FOREIGN KEY (tenant_id,workspace_id,rule_id) REFERENCES event_rules (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,first_event_id) REFERENCES ingress_events (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_mandates (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
  mode ENUM('prepare') NOT NULL,
  state ENUM('active','revoked') NOT NULL,
  PRIMARY KEY (tenant_id, workspace_id, ticket_id),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_turns (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  turn_number BIGINT UNSIGNED NOT NULL,
  state ENUM('queued','running','waiting','paused','completed','canceled','failed') NOT NULL,
  queued_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id, workspace_id, id),
  UNIQUE KEY turn_number (tenant_id, workspace_id, ticket_id, turn_number),
  KEY queued_turns (tenant_id,workspace_id,state,queued_at,id),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_leases (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  epoch BIGINT UNSIGNED NOT NULL DEFAULT 0,
  holder_id BINARY(16) NULL,
  attempt_id BINARY(16) NULL,
  until_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id, workspace_id, ticket_id),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets (tenant_id,workspace_id,id),
  CHECK ((holder_id IS NULL AND attempt_id IS NULL AND until_at IS NULL)
      OR (holder_id IS NOT NULL AND attempt_id IS NOT NULL AND until_at IS NOT NULL))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_attempts (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  turn_id BINARY(16) NOT NULL,
  worker_id BINARY(16) NOT NULL,
  epoch BIGINT UNSIGNED NOT NULL,
  state ENUM('leased','released','expired','finished') NOT NULL,
  started_at DATETIME(6) NOT NULL,
  ended_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY turn_epoch (tenant_id,workspace_id,turn_id,epoch),
  FOREIGN KEY (tenant_id,workspace_id,turn_id) REFERENCES ticket_turns (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS turn_waits (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  turn_id BINARY(16) NOT NULL,
  attempt_id BINARY(16) NOT NULL,
  prompt VARCHAR(1000) NOT NULL,
  checkpoint JSON NOT NULL,
  state ENUM('open','answered','timed_out','canceled') NOT NULL,
  deadline_at DATETIME(6) NOT NULL,
  revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
  command_id BINARY(16) NULL,
  answer TEXT NULL,
  answer_digest BINARY(32) NULL,
  settled_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY wait_attempt (tenant_id,workspace_id,attempt_id),
  KEY wait_due (tenant_id,workspace_id,state,deadline_at,id),
  FOREIGN KEY (tenant_id,workspace_id,turn_id) REFERENCES ticket_turns (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,attempt_id) REFERENCES ticket_attempts (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_outputs (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  turn_id BINARY(16) NOT NULL,
  attempt_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  document JSON NOT NULL,
  digest BINARY(32) NOT NULL,
  created_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY attempt_output (tenant_id,workspace_id,attempt_id),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,turn_id) REFERENCES ticket_turns (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,attempt_id) REFERENCES ticket_attempts (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS output_verdicts (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  output_id BINARY(16) NOT NULL,
  verification_id BINARY(16) NOT NULL,
  verifier_id BINARY(16) NOT NULL,
  verdict ENUM('accepted','needs_revision') NOT NULL,
  evidence TEXT NOT NULL,
  recorded_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,output_id,verification_id),
  KEY output_history (tenant_id,workspace_id,output_id,recorded_at,verification_id),
  FOREIGN KEY (tenant_id,workspace_id,output_id) REFERENCES ticket_outputs (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS effect_permissions (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  capability VARCHAR(127) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  capability_version SMALLINT UNSIGNED NOT NULL,
  target_key VARBINARY(255) NOT NULL,
  state ENUM('active','revoked') NOT NULL,
  revision BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY exact_effect_permission (tenant_id,workspace_id,connector_id,capability,capability_version,target_key),
  FOREIGN KEY (tenant_id,workspace_id,connector_id) REFERENCES connector_instances (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_actions (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  output_id BINARY(16) NOT NULL,
  permission_id BINARY(16) NOT NULL,
  permission_revision BIGINT UNSIGNED NOT NULL,
  slot_key VARBINARY(160) NOT NULL,
  proposal_revision BIGINT UNSIGNED NOT NULL,
  approval_digest BINARY(32) NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  approval_actor_id BINARY(16) NULL,
  execution_id BINARY(16) NULL,
  state ENUM('proposed','ready','dispatching','blocked','succeeded','failed','unknown') NOT NULL,
  effect ENUM('none','applied','unknown') NOT NULL DEFAULT 'none',
  evidence_conflict BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY ticket_action_slot (tenant_id,workspace_id,ticket_id,slot_key),
  UNIQUE KEY action_execution (tenant_id,workspace_id,execution_id),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,output_id) REFERENCES ticket_outputs (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,permission_id) REFERENCES effect_permissions (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS action_dispatches (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  action_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  recovery_generation VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  issued_at DATETIME(6) NOT NULL,
  valid_until DATETIME(6) NOT NULL,
  consumed_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY action_dispatch_once (tenant_id,workspace_id,action_id),
  FOREIGN KEY (tenant_id,workspace_id,action_id) REFERENCES ticket_actions (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS action_observations (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  action_id BINARY(16) NOT NULL,
  observation_id BINARY(16) NOT NULL,
  digest BINARY(32) NOT NULL,
  outcome ENUM('applied','definite_none','unknown','not_observed') NOT NULL,
  evidence VARCHAR(2000) NOT NULL,
  observed_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,action_id,observation_id),
  FOREIGN KEY (tenant_id,workspace_id,action_id) REFERENCES ticket_actions (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS delegations (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  owner_id BINARY(16) NOT NULL,
  source_id BINARY(16) NOT NULL,
  event_type VARCHAR(127) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  state ENUM('active','revoked') NOT NULL,
  revision BIGINT UNSIGNED NOT NULL,
  remaining_wakes INT UNSIGNED NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,source_id) REFERENCES connector_instances (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS schedules (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  delegation_id BINARY(16) NOT NULL,
  delegation_revision BIGINT UNSIGNED NOT NULL,
  slot_key VARBINARY(160) NOT NULL,
  revision BIGINT UNSIGNED NOT NULL,
  spec JSON NOT NULL,
  spec_digest BINARY(32) NOT NULL,
  state ENUM('active','paused','closed') NOT NULL,
  next_no BIGINT UNSIGNED NOT NULL,
  next_due_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY schedule_slot (tenant_id,workspace_id,delegation_id,slot_key),
  KEY schedules_for_scan (tenant_id,workspace_id,state,next_due_at,id),
  FOREIGN KEY (tenant_id,workspace_id,delegation_id) REFERENCES delegations (tenant_id,workspace_id,id),
  CHECK (state <> 'active' OR next_due_at IS NOT NULL)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS schedule_occurrences (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  schedule_id BINARY(16) NOT NULL,
  occurrence_no BIGINT UNSIGNED NOT NULL,
  schedule_revision BIGINT UNSIGNED NOT NULL,
  nominal_due_at DATETIME(6) NOT NULL,
  skipped_from DATETIME(6) NULL,
  event_id BINARY(16) NULL,
  disposition ENUM('accepted','suppressed') NOT NULL,
  reason_code VARCHAR(80) NULL,
  PRIMARY KEY (tenant_id,workspace_id,schedule_id,occurrence_no),
  UNIQUE KEY schedule_event (tenant_id,workspace_id,event_id),
  FOREIGN KEY (tenant_id,workspace_id,schedule_id) REFERENCES schedules (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,event_id) REFERENCES ingress_events (tenant_id,workspace_id,id),
  CHECK ((disposition='accepted' AND event_id IS NOT NULL)
      OR (disposition='suppressed' AND event_id IS NULL AND reason_code IS NOT NULL))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS user_preferences (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  owner_id BINARY(16) NOT NULL,
  preference_key VARBINARY(127) NOT NULL,
  revision BIGINT UNSIGNED NOT NULL,
  state ENUM('active','forgotten') NOT NULL,
  preference_value JSON NULL,
  source_id BINARY(16) NULL,
  updated_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,owner_id,preference_key),
  FOREIGN KEY (tenant_id,workspace_id,source_id) REFERENCES connector_instances (tenant_id,workspace_id,id),
  CHECK ((state='active' AND preference_value IS NOT NULL) OR (state='forgotten' AND preference_value IS NULL))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS attempt_preference_inputs (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  attempt_id BINARY(16) NOT NULL,
  owner_id BINARY(16) NOT NULL,
  preference_key VARBINARY(127) NOT NULL,
  preference_revision BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,attempt_id,owner_id,preference_key),
  FOREIGN KEY (tenant_id,workspace_id,attempt_id) REFERENCES ticket_attempts (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,owner_id,preference_key) REFERENCES user_preferences (tenant_id,workspace_id,owner_id,preference_key)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS connector_streams (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  stream_key VARBINARY(160) NOT NULL,
  generation BIGINT UNSIGNED NOT NULL,
  revision BIGINT UNSIGNED NOT NULL,
  cursor_value VARBINARY(4096) NULL,
  lease_id BINARY(16) NULL,
  lease_until DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,connector_id,stream_key),
  FOREIGN KEY (tenant_id,workspace_id,connector_id)
    REFERENCES connector_instances (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS poll_batches (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  stream_key VARBINARY(160) NOT NULL,
  generation BIGINT UNSIGNED NOT NULL,
  batch_id BINARY(16) NOT NULL,
  digest BINARY(32) NOT NULL,
  receipt JSON NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,connector_id,stream_key,generation,batch_id),
  FOREIGN KEY (tenant_id,workspace_id,connector_id,stream_key)
    REFERENCES connector_streams (tenant_id,workspace_id,connector_id,stream_key)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS recovery_restrictions (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  command_id BINARY(16) NOT NULL,
  kind ENUM('connector_disconnected','schedule_stopped','effect_revoked','preference_forgotten','ticket_stopped') NOT NULL,
  subject_id BINARY(16) NOT NULL,
  object_key VARBINARY(127) NOT NULL DEFAULT '',
  revision BIGINT UNSIGNED NOT NULL,
  accepted_at DATETIME(6) NOT NULL,
  protected_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,command_id),
  KEY restrictions_for_archive (tenant_id,workspace_id,protected_at,accepted_at,command_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS notice_grants (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  rule_id BINARY(16) NOT NULL,
  rule_revision BIGINT UNSIGNED NOT NULL,
  permission_id BINARY(16) NOT NULL,
  permission_revision BIGINT UNSIGNED NOT NULL,
  recipient_id BINARY(16) NOT NULL,
  revision BIGINT UNSIGNED NOT NULL,
  state ENUM('active','revoked') NOT NULL,
  remaining INT UNSIGNED NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY notice_for_rule (tenant_id,workspace_id,rule_id,permission_id),
  FOREIGN KEY (tenant_id,workspace_id,rule_id) REFERENCES event_rules (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,permission_id) REFERENCES effect_permissions (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS notice_deliveries (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  event_id BINARY(16) NOT NULL,
  grant_id BINARY(16) NOT NULL,
  grant_revision BIGINT UNSIGNED NOT NULL,
  execution_id BINARY(16) NOT NULL,
  body JSON NOT NULL,
  state ENUM('ready','dispatching','blocked','succeeded','failed','unknown') NOT NULL,
  effect ENUM('none','applied','unknown') NOT NULL DEFAULT 'none',
  evidence_conflict BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY notice_event_delivery (tenant_id,workspace_id,event_id,grant_id),
  UNIQUE KEY notice_execution (tenant_id,workspace_id,execution_id),
  FOREIGN KEY (tenant_id,workspace_id,event_id) REFERENCES ingress_events (tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,grant_id) REFERENCES notice_grants (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS notice_dispatches (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  action_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  recovery_generation VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  issued_at DATETIME(6) NOT NULL,
  valid_until DATETIME(6) NOT NULL,
  consumed_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY notice_dispatch_once (tenant_id,workspace_id,action_id),
  FOREIGN KEY (tenant_id,workspace_id,action_id) REFERENCES notice_deliveries (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS notice_observations (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  action_id BINARY(16) NOT NULL,
  observation_id BINARY(16) NOT NULL,
  digest BINARY(32) NOT NULL,
  outcome ENUM('applied','definite_none','unknown','not_observed') NOT NULL,
  evidence VARCHAR(2000) NOT NULL,
  observed_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,action_id,observation_id),
  FOREIGN KEY (tenant_id,workspace_id,action_id) REFERENCES notice_deliveries (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS paused_turns (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  turn_id BINARY(16) NOT NULL,
  prior_state ENUM('queued','running','waiting') NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,turn_id),
  FOREIGN KEY (tenant_id,workspace_id,turn_id) REFERENCES ticket_turns (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_events (
  seq BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  kind VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  details JSON NOT NULL,
  recorded_at DATETIME(6) NOT NULL,
  PRIMARY KEY (seq),
  KEY ticket_event_cursor (tenant_id,workspace_id,ticket_id,seq),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_control_receipts (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  command_id BINARY(16) NOT NULL,
  digest BINARY(32) NOT NULL,
  accepted_revision BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,ticket_id,command_id),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS source_coverage (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  check_id BINARY(16) NOT NULL,
  covered_from DATETIME(6) NOT NULL,
  covered_to DATETIME(6) NOT NULL,
  status ENUM('complete','partial','unavailable') NOT NULL,
  digest BINARY(32) NOT NULL,
  reported_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,connector_id,check_id),
  KEY covers_time (tenant_id,workspace_id,connector_id,status,covered_from,covered_to),
  FOREIGN KEY (tenant_id,workspace_id,connector_id) REFERENCES connector_instances(tenant_id,workspace_id,id),
  CHECK (covered_from<covered_to)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS brief_windows (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  recipient_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  policy_key VARBINARY(160) NOT NULL,
  window_no BIGINT UNSIGNED NOT NULL,
  starts_at DATETIME(6) NOT NULL,
  ends_at DATETIME(6) NOT NULL,
  zone_name VARCHAR(100) NOT NULL,
  digest BINARY(32) NOT NULL,
  frozen_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY brief_window (tenant_id,workspace_id,recipient_id,policy_key,window_no),
  CHECK (starts_at<ends_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS brief_items (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  brief_id BINARY(16) NOT NULL,
  item_id BINARY(16) NOT NULL,
  disposition ENUM('new_attention','delivery_unconfirmed') NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,brief_id,item_id),
  FOREIGN KEY (tenant_id,workspace_id,brief_id) REFERENCES brief_windows(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,item_id) REFERENCES attention_inbox(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS brief_source_coverage (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  brief_id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  disposition ENUM('covered','coverage_unproven') NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,brief_id,connector_id),
  FOREIGN KEY (tenant_id,workspace_id,brief_id) REFERENCES brief_windows(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,connector_id) REFERENCES connector_instances(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS artifacts (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  sha256 BINARY(32) NOT NULL,
  bytes BIGINT UNSIGNED NOT NULL,
  state ENUM('uploading','staged','referenced','deleting','deleted') NOT NULL,
  expires_at DATETIME(6) NOT NULL,
  retained_until DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  KEY artifact_cleanup (tenant_id,workspace_id,state,expires_at,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS artifact_references (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  artifact_id BINARY(16) NOT NULL,
  reference_id BINARY(16) NOT NULL,
  recorded_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,artifact_id,reference_id),
  FOREIGN KEY (tenant_id,workspace_id,artifact_id) REFERENCES artifacts(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS action_retry_permits (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  action_id BINARY(16) NOT NULL,
  prior_permit_id BINARY(16) NOT NULL,
  recovery_generation VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  authorization JSON NOT NULL,
  proof_digest BINARY(32) NOT NULL,
  valid_until DATETIME(6) NOT NULL,
  consumed_at DATETIME(6) NULL,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY retry_for_action (tenant_id,workspace_id,action_id),
  FOREIGN KEY (tenant_id,workspace_id,action_id) REFERENCES ticket_actions(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,prior_permit_id) REFERENCES action_dispatches(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS attention_feedback (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  author_id BINARY(16) NOT NULL,
  command_id BINARY(16) NOT NULL,
  event_id BINARY(16) NOT NULL,
  kind ENUM('seen','skip','edit','approve','missed') NOT NULL,
  rationale VARCHAR(1000) NOT NULL,
  digest BINARY(32) NOT NULL,
  recorded_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,author_id,command_id),
  KEY feedback_event (tenant_id,workspace_id,event_id,recorded_at,command_id),
  FOREIGN KEY (tenant_id,workspace_id,event_id) REFERENCES ingress_events(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS replay_reports (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  author_id BINARY(16) NOT NULL,
  definition JSON NOT NULL,
  summary JSON NOT NULL,
  generated_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS attempt_artifacts (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  artifact_id BINARY(16) NOT NULL,
  attempt_id BINARY(16) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,artifact_id),
  FOREIGN KEY (tenant_id,workspace_id,artifact_id) REFERENCES artifacts(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,attempt_id) REFERENCES ticket_attempts(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS semantic_sources (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  event_type VARCHAR(127) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
  is_enabled BOOLEAN NOT NULL,
  fields JSON NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,connector_id,event_type),
  FOREIGN KEY (tenant_id,workspace_id,connector_id) REFERENCES connector_instances(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS semantic_assessments (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  event_id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  event_type VARCHAR(127) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  source_revision BIGINT UNSIGNED NOT NULL,
  status ENUM('pending','leased','completed','exhausted') NOT NULL DEFAULT 'pending',
  runs TINYINT UNSIGNED NOT NULL DEFAULT 0,
  queued_at DATETIME(6) NOT NULL,
  claim_until DATETIME(6) NULL,
  claim_id BINARY(16) NULL,
  router_id BINARY(16) NULL,
  facts JSON NOT NULL,
  assessment JSON NULL,
  PRIMARY KEY (tenant_id,workspace_id,event_id),
  KEY semantic_ready (tenant_id,workspace_id,status,claim_until,queued_at,event_id),
  FOREIGN KEY (tenant_id,workspace_id,event_id) REFERENCES ingress_events(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,connector_id,event_type) REFERENCES semantic_sources(tenant_id,workspace_id,connector_id,event_type)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS signal_policies (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  rule_id BINARY(16) NOT NULL,
  occurrence_field VARCHAR(100) NOT NULL,
  severity_field VARCHAR(100) NOT NULL,
  delivery_levels JSON NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,rule_id),
  FOREIGN KEY (tenant_id,workspace_id,rule_id) REFERENCES event_rules(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS signal_occurrences (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  id BINARY(16) NOT NULL,
  rule_id BINARY(16) NOT NULL,
  source_occurrence BINARY(32) NOT NULL,
  highest_level TINYINT UNSIGNED NOT NULL DEFAULT 0,
  last_event_id BINARY(16) NOT NULL,
  observations BIGINT UNSIGNED NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id,workspace_id,id),
  UNIQUE KEY signal_by_source (tenant_id,workspace_id,rule_id,source_occurrence),
  FOREIGN KEY (tenant_id,workspace_id,rule_id) REFERENCES event_rules(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,last_event_id) REFERENCES ingress_events(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS signal_evidence (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  event_id BINARY(16) NOT NULL,
  occurrence_id BINARY(16) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,event_id),
  FOREIGN KEY (tenant_id,workspace_id,event_id) REFERENCES ingress_events(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,occurrence_id) REFERENCES signal_occurrences(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS effect_lookup_limits (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  effect_kind ENUM('ticket','notice') NOT NULL,
  action_id BINARY(16) NOT NULL,
  next_lookup_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,effect_kind,action_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS connector_manifests (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  connector_id BINARY(16) NOT NULL,
  manifest JSON NOT NULL,
  digest BINARY(32) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,connector_id),
  FOREIGN KEY (tenant_id,workspace_id,connector_id) REFERENCES connector_instances(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_rule_context (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  rule_id BINARY(16) NOT NULL,
  fields JSON NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,rule_id),
  FOREIGN KEY (tenant_id,workspace_id,rule_id) REFERENCES event_rules(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ticket_inputs (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  ticket_id BINARY(16) NOT NULL,
  event_id BINARY(16) NOT NULL,
  facts JSON NOT NULL,
  attached_at DATETIME(6) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,ticket_id,event_id),
  KEY ticket_input_timeline (tenant_id,workspace_id,ticket_id,attached_at,event_id),
  FOREIGN KEY (tenant_id,workspace_id,ticket_id) REFERENCES tickets(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,event_id) REFERENCES ingress_events(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS attempt_input_watermarks (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  attempt_id BINARY(16) NOT NULL,
  through_seq BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,attempt_id),
  FOREIGN KEY (tenant_id,workspace_id,attempt_id) REFERENCES ticket_attempts(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS turn_effect_waits (
  tenant_id BINARY(16) NOT NULL,
  workspace_id BINARY(16) NOT NULL,
  wait_id BINARY(16) NOT NULL,
  action_id BINARY(16) NOT NULL,
  PRIMARY KEY (tenant_id,workspace_id,wait_id),
  KEY effect_waits_by_action (tenant_id,workspace_id,action_id),
  FOREIGN KEY (tenant_id,workspace_id,wait_id) REFERENCES turn_waits(tenant_id,workspace_id,id),
  FOREIGN KEY (tenant_id,workspace_id,action_id) REFERENCES ticket_actions(tenant_id,workspace_id,id)
) ENGINE=InnoDB;

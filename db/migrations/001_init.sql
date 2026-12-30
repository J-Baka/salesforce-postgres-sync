-- Every change event received, in order. Pruned after EVENT_RETENTION_DAYS.
create table change_events (
  id              bigint generated always as identity primary key,
  event_id        text not null unique,          -- Salesforce's event UUID: a redelivered event is ignored
  replay_id       bytea not null,
  entity          text not null,
  record_ids      text[] not null,
  change_type     text not null,
  change_origin   text not null,                 -- which API client made the change
  commit_user     text not null,
  transaction_key text not null,
  sequence_number int not null,
  committed_at    timestamptz not null,
  changed_fields  text[] not null,
  data            jsonb not null,
  received_at     timestamptz not null default now()
);
create index change_events_received_at on change_events (received_at);

-- The current state of each Salesforce record. One jsonb document per record, so syncing another
-- object needs no schema change. See the accounts and contacts views for typed columns.
create table sf_records (
  entity        text not null,
  record_id     text not null,
  data          jsonb not null default '{}',
  is_deleted    boolean not null default false,
  committed_at  timestamptz,                     -- Salesforce time of the newest change applied
  needs_refetch boolean not null default false,  -- the event didn't carry the full change: read it over REST
  updated_at    timestamptz not null default now(),
  primary key (entity, record_id)
);
create index sf_records_refetch on sf_records (entity) where needs_refetch;
create index sf_records_recent on sf_records (entity, committed_at desc);

-- Where to resume. Written in the same transaction as the events it covers.
create table sync_state (
  topic      text primary key,
  replay_id  bytea,
  updated_at timestamptz not null default now()
);

-- Which objects need a full copy (first start, or after events were missed).
create table sync_objects (
  entity          text primary key,
  snapshot_needed boolean not null default true,
  snapshot_at     timestamptz,
  snapshot_rows   int
);

-- Events that could not be decoded, kept so one bad event can't block the stream.
create table dead_letters (
  event_id    text primary key,
  replay_id   bytea not null,
  schema_id   text not null,
  payload     bytea not null,
  error       text not null,
  received_at timestamptz not null default now()
);

-- Edits waiting to go back to Salesforce (transactional outbox).
create table outbox (
  id              bigint generated always as identity primary key,
  entity          text not null,
  record_id       text not null,
  changes         jsonb not null,
  previous        jsonb not null,                -- values the editor saw, to detect conflicting edits
  status          text not null default 'pending'
                  check (status in ('pending', 'sent', 'confirmed', 'failed', 'conflict')),
  attempts        int not null default 0,
  next_attempt_at timestamptz not null default now(),
  error           text,
  created_at      timestamptz not null default now(),
  sent_at         timestamptz,
  confirmed_at    timestamptz                    -- our own change came back as a change event
);
create index outbox_due on outbox (next_attempt_at) where status = 'pending';
create index outbox_open on outbox (entity, record_id) where status in ('pending', 'sent');

create view accounts with (security_invoker = true) as
select record_id as id,
       data->>'Name' as name,
       data->>'Industry' as industry,
       data->>'Phone' as phone,
       data->>'Website' as website,
       (data->>'AnnualRevenue')::numeric as annual_revenue,
       data->>'BillingCity' as billing_city,
       data->>'OwnerId' as owner_id,
       committed_at
from sf_records where entity = 'Account' and not is_deleted;

create view contacts with (security_invoker = true) as
select record_id as id,
       data->>'AccountId' as account_id,
       data->>'FirstName' as first_name,
       data->>'LastName' as last_name,
       data->>'Email' as email,
       data->>'Phone' as phone,
       data->>'Title' as title,
       committed_at
from sf_records where entity = 'Contact' and not is_deleted;

-- Supabase publishes the public schema through its REST API. RLS with no policies blocks that;
-- the worker connects as the table owner, which RLS doesn't restrict.
alter table change_events enable row level security;
alter table sf_records enable row level security;
alter table sync_state enable row level security;
alter table sync_objects enable row level security;
alter table dead_letters enable row level security;
alter table outbox enable row level security;

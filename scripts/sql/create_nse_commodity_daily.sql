-- ============================================================================
-- nse_commodity_daily: NSE's commodity derivatives, per day, underlying and segment
-- ============================================================================
-- Written by ExchangesDash's NSE commodity pipeline (scripts/nse_commodity_pipeline.py,
-- supabase_rows / push_supabase) after each of its daily runs; read by this repo's
-- Revenue > Competition page (lib/competition.py, /api/commodity_dashboard?view=competition).
-- ExchangesDash's own Supabase project does not let this repo's keys read it, so the rows
-- come here.
--
-- One row per trading_date, underlying (ExchangesDash's UNDERLYINGS keys: crude, natgas,
-- gold, silver, electricity, brent ...) and segment ('fut' | 'opt'). contracts = lots;
-- notional_cr and premium_cr in Rs Cr (premium null where unknown; null on futures).
-- options_expiry is true on an underlying's NSE options expiry day (an 'opt' row of zeros
-- carries it when nothing traded). parser is the pipeline's parser version (2 = expiries read).
--
-- Run once in the MCX project's (avqwpebveqetwwzkmtux) SQL editor. Safe to run again.
-- Then, in ExchangesDash's GitHub settings:
--   secret   MCX_SUPABASE_WRITE_KEY = this project's secret key (sb_secret_...)
--   variable ENABLE_NSE_COMMODITY_SUPABASE = true
-- and run "Exchange update" once by hand (workflow_dispatch): a manual run upserts every
-- stored day (from 2 Sep 2024); scheduled runs upsert the changed days and the last 45.
-- Rollback: drop table public.nse_commodity_daily;
-- ============================================================================

begin;

create table if not exists public.nse_commodity_daily (
  trading_date    date        not null,
  underlying      text        not null,
  segment         text        not null check (segment in ('fut', 'opt')),
  contracts       bigint      not null default 0,
  notional_cr     numeric     not null default 0,
  premium_cr      numeric,
  options_expiry  boolean     not null default false,
  parser          smallint    not null default 1,
  pipeline_source text,
  updated_at      timestamptz not null default now(),
  primary key (trading_date, underlying, segment)
);

create or replace function public.nse_commodity_daily_touch() returns trigger
language plpgsql as $$
begin
  new.updated_at := now();
  return new;
end $$;

drop trigger if exists nse_commodity_daily_touch on public.nse_commodity_daily;
create trigger nse_commodity_daily_touch before update on public.nse_commodity_daily
  for each row execute function public.nse_commodity_daily_touch();

-- Public read, secret-key write (as lock_mcx_other_tables.sql)
alter table public.nse_commodity_daily enable row level security;
drop policy if exists public_read_nse_commodity_daily on public.nse_commodity_daily;
create policy public_read_nse_commodity_daily on public.nse_commodity_daily
  for select to anon, authenticated using (true);
revoke insert, update, delete, truncate on public.nse_commodity_daily from anon, authenticated;

commit;

-- Checks
-- select count(*), min(trading_date), max(trading_date) from public.nse_commodity_daily;
-- select policyname, cmd, roles from pg_policies where tablename = 'nse_commodity_daily';

-- ============================================================================
-- Keep every revision of mcx_daily_revenue (first-print revenue)
-- ============================================================================
-- Until now a revenue row was simply overwritten: daily_verify replaces the
-- relay's late-night figure when MCX's settled report differs by more than 1%,
-- and the value the dashboard and the signals saw that night is gone. Backtests
-- then run on revised figures nobody could have known at the time.
--
-- This adds:
--   * mcx_daily_revenue_revisions: one row per real change to a revenue row
--     (UPDATE that changes any column other than updated_at, or DELETE), with
--     the whole old row and the new one as jsonb, plus the headline columns;
--   * a trigger, AFTER UPDATE OR DELETE, so it sees every writer (relay,
--     daily_verify, bhav_refresh, operator SQL) and only writes that actually
--     happened: an update the mcx_daily_revenue_guard trigger refuses never
--     reaches it, and a re-upsert of the same values is not logged;
--   * mcx_daily_revenue_first_print: per date, the first value written (the
--     oldest revision's old row) or, if never revised, the stored row.
--
-- Logging never blocks a revenue write: the insert is SECURITY DEFINER (anon
-- writers can't write the table themselves) and a failure only raises a WARNING.
-- Readable by anon / authenticated; nobody but the trigger writes it.
--
-- History starts when this is run: revisions before that were not kept, so
-- first_print equals the stored row for those dates whether or not they were
-- revised. (mcx_snapshots holds the relay's intraday captures from Mar 2026,
-- from which earlier first prints can be rebuilt if needed.)
--
-- Run in the MCX project's Supabase SQL editor. Safe to run more than once.
-- Undo: drop trigger mcx_daily_revenue_revisions_log on public.mcx_daily_revenue;
--       drop view public.mcx_daily_revenue_first_print;
--       drop table public.mcx_daily_revenue_revisions;
-- ============================================================================

begin;

create table if not exists public.mcx_daily_revenue_revisions (
  id               bigserial primary key,
  trading_date     date        not null,
  op               text        not null check (op in ('UPDATE', 'DELETE')),
  revised_at       timestamptz not null default now(),
  old_source       text,
  new_source       text,
  old_data_source  text,
  new_data_source  text,
  old_total_rev_cr double precision,
  new_total_rev_cr double precision,
  old_row          jsonb       not null,
  new_row          jsonb,
  db_role          text        not null default current_user
);
create index if not exists mcx_daily_revenue_revisions_date
  on public.mcx_daily_revenue_revisions (trading_date, revised_at, id);

alter table public.mcx_daily_revenue_revisions enable row level security;
drop policy if exists public_read_mcx_daily_revenue_revisions on public.mcx_daily_revenue_revisions;
create policy public_read_mcx_daily_revenue_revisions on public.mcx_daily_revenue_revisions
  for select to anon, authenticated using (true);
revoke insert, update, delete, truncate on public.mcx_daily_revenue_revisions from anon, authenticated;
grant select on public.mcx_daily_revenue_revisions to anon, authenticated;

create or replace function public.mcx_daily_revenue_log_revision()
returns trigger
language plpgsql
security definer
set search_path = public, pg_temp
as $$
declare
  o jsonb;
  n jsonb;
begin
  begin
    o := to_jsonb(old);
    n := case when tg_op = 'UPDATE' then to_jsonb(new) end;
    if tg_op = 'UPDATE' and (o - 'updated_at') = (n - 'updated_at') then
      return null;                     -- same values re-upserted: not a revision
    end if;
    insert into public.mcx_daily_revenue_revisions
      (trading_date, op, old_source, new_source, old_data_source, new_data_source,
       old_total_rev_cr, new_total_rev_cr, old_row, new_row, db_role)
    values
      (old.trading_date, tg_op, old.source, n->>'source', old.data_source, n->>'data_source',
       old.total_rev_cr, (n->>'total_rev_cr')::double precision, o, n,
       -- the role the request ran as (PostgREST sets anon / service_role); current_user here is the owner
       coalesce(nullif(current_setting('role', true), 'none'), session_user));
  exception when others then
    -- Never block a revenue write because the log failed: the relay's upsert is not
    -- caught and an error would stop it (see guard_mcx_daily_revenue.sql). Deliberate
    -- fail-open; the WARNING lands in the Postgres log.
    raise warning 'mcx_daily_revenue_revisions: could not log % for %: %', tg_op, old.trading_date, sqlerrm;
  end;
  return null;                         -- AFTER trigger: the return value is ignored
end;
$$;
revoke all on function public.mcx_daily_revenue_log_revision() from public;
-- Supabase also grants EXECUTE on new public functions to anon / authenticated by default
-- (the advisor flags it). A trigger function can't be called directly, and EXECUTE is checked
-- when the trigger is created, not when it fires, so revoking it costs writers nothing.
revoke execute on function public.mcx_daily_revenue_log_revision() from anon, authenticated;

drop trigger if exists mcx_daily_revenue_revisions_log on public.mcx_daily_revenue;
create trigger mcx_daily_revenue_revisions_log
  after update or delete on public.mcx_daily_revenue
  for each row execute function public.mcx_daily_revenue_log_revision();

-- First print: the oldest revision's old values (an UPDATE's or a DELETE's, so a row deleted
-- and written again still shows what was there first), else the stored row.
create or replace view public.mcx_daily_revenue_first_print
with (security_invoker = true) as
select r.trading_date,
       coalesce((f.old_row->>'total_rev_cr')::double precision, r.total_rev_cr) as total_rev_cr,
       coalesce((f.old_row->>'fut_rev_cr')::double precision, r.fut_rev_cr)     as fut_rev_cr,
       coalesce((f.old_row->>'opt_rev_cr')::double precision, r.opt_rev_cr)     as opt_rev_cr,
       coalesce(f.old_row->>'source', r.source)                                as source,
       coalesce(f.old_row->>'data_source', r.data_source)                      as data_source,
       coalesce((f.old_row->>'updated_at')::timestamptz, r.updated_at)         as written_at,
       f.revised_at is not null                                                as revised,
       exists (select 1 from public.mcx_daily_revenue_revisions d
               where d.trading_date = r.trading_date and d.op = 'DELETE')      as deleted_and_rewritten,
       r.total_rev_cr                                                          as current_total_rev_cr
from public.mcx_daily_revenue r
left join lateral (
  select v.old_row, v.revised_at
  from public.mcx_daily_revenue_revisions v
  where v.trading_date = r.trading_date
  order by v.revised_at, v.id
  limit 1
) f on true;
grant select on public.mcx_daily_revenue_first_print to anon, authenticated;

commit;

-- Check: select tgname from pg_trigger where tgname = 'mcx_daily_revenue_revisions_log';
--        select * from public.mcx_daily_revenue_first_print where revised order by trading_date desc;

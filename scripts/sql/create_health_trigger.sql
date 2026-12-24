-- ============================================================================
-- Start the GitHub health monitor on time (pg_cron + pg_net)
-- ============================================================================
-- GitHub delays or drops scheduled workflow runs: on the ten trading days from
-- 9 to 22 Dec 2026 the health monitor ran 0-3 times a session, not about 30.
-- These jobs start the same workflow (.github/workflows/health-monitor.yml) by
-- its API. GitHub's own schedule stays as a fallback, and the monitor alerts
-- (kind `trigger`, scripts/health_monitor.py) when runs started here stop.
--
-- Before part 2: save a fine-grained GitHub token (this repository only,
-- permission Actions: read and write) in Vault as `github_health_monitor_token`,
-- in the dashboard. Never write it in this file or in a query. Renewing it:
-- edit that secret; nothing here changes.
--
-- pg_net keeps each request, headers and so the token included, in
-- net.http_request_queue until it is sent. Part 1 ends with an error, and
-- nothing is scheduled, if a role that cannot already read Vault could read it.
--
-- Safe to run more than once. Undo:
--   select cron.unschedule(jobname) from cron.job where jobname like 'health-monitor-%';
--   drop function private.trigger_health_monitor(boolean);
-- then delete the token on GitHub and in Vault.
--
-- Has it run?  select status, return_message, start_time from cron.job_run_details
--              order by start_time desc limit 5;
-- Did GitHub accept (204)?  select status_code, error_msg, created from
--              net._http_response order by created desc limit 5;

-- ── Part 1: extensions, the function, who can read what ─────────────────────
create extension if not exists pg_cron with schema pg_catalog;
create extension if not exists pg_net with schema extensions;

create schema if not exists private;
revoke all on schema private from public, anon, authenticated, service_role;

create or replace function private.trigger_health_monitor(p_full boolean default false)
returns bigint
language plpgsql
security invoker
set search_path = ''
as $$
declare
  token text;
begin
  -- without the line break or spaces a paste can leave
  select btrim(decrypted_secret, E' \t\r\n') into token
    from vault.decrypted_secrets where name = 'github_health_monitor_token';
  if coalesce(token, '') = '' then
    raise exception 'github_health_monitor_token is not in Vault';
  end if;
  return net.http_post(
    url := 'https://api.github.com/repos/sucaanalytics-max/mcx-vercel/actions/workflows/health-monitor.yml/dispatches',
    headers := jsonb_build_object(
      'Authorization', 'Bearer ' || token,
      'Accept', 'application/vnd.github+json',
      'Content-Type', 'application/json',
      'User-Agent', 'health-monitor-trigger',
      'X-GitHub-Api-Version', '2022-11-28'),
    body := jsonb_build_object(
      'ref', 'main',
      'inputs', jsonb_build_object('full', p_full, 'source', 'supabase-cron')),
    timeout_milliseconds := 20000);
end;
$$;
revoke all on function private.trigger_health_monitor(boolean) from public, anon, authenticated, service_role;

revoke all on all tables in schema net from public, anon, authenticated;

do $$
declare
  leaky text;
begin
  select string_agg(r.rolname, ', ') into leaky
    from pg_roles r
   where not r.rolsuper
     and r.rolname not like 'pg\_%'
     and has_schema_privilege(r.oid, 'net', 'usage')
     and has_table_privilege(r.oid, 'net.http_request_queue', 'select')
     and not (has_schema_privilege(r.oid, 'vault', 'usage')
              and has_table_privilege(r.oid, 'vault.decrypted_secrets', 'select'));
  if leaky is not null then
    raise exception 'these roles could read the token in net.http_request_queue: %', leaky;
  end if;
end;
$$;

-- ── Part 2: once `select private.trigger_health_monitor(false)` has worked ──
-- pg_cron runs on UTC. The same times as the workflow's own schedule.
select cron.schedule('health-monitor-30min', '0,30 4-18 * * 1-5', 'select private.trigger_health_monitor(false)');  -- 09:30-00:00 IST
select cron.schedule('health-monitor-close', '45 18 * * 1-5',     'select private.trigger_health_monitor(false)');  -- 00:15 IST
select cron.schedule('health-monitor-daily', '45 3 * * *',        'select private.trigger_health_monitor(true)');   -- 09:15 IST, full

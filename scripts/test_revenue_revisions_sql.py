#!/usr/bin/env python3
"""scripts/sql/create_revenue_revisions.sql against a throwaway local Postgres.

Builds mcx_daily_revenue with the production columns, applies the existing guard
(guard_mcx_daily_revenue.sql) and the revisions SQL, then writes as the anon role the way
the relay, daily_verify and bhav_refresh do. Checks that every real change keeps the old
row, that refused or unchanged writes keep nothing, that the first-print view returns the
first value written, and that a failure to log never blocks a write.

SKIPs (exit 0) when initdb / pg_ctl / psql aren't installed (e.g. a cloud session).
"""
from __future__ import annotations
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SQL = ROOT / "scripts" / "sql"
BIN = {b: shutil.which(b) or (f"/opt/homebrew/bin/{b}" if os.path.exists(f"/opt/homebrew/bin/{b}") else None)
       for b in ("initdb", "pg_ctl", "psql")}
failed = 0


def check(name, ok, detail=""):
    global failed
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    failed += not ok


if not all(BIN.values()):
    print("SKIP: local Postgres (initdb, pg_ctl, psql) not found")
    sys.exit(0)

TABLE = """
create table public.mcx_daily_revenue (
  id bigserial primary key, trading_date date not null unique,
  fut_notl_cr double precision, opt_prem_cr double precision, opt_notl_cr double precision,
  fut_rev_cr double precision, opt_rev_cr double precision, total_rev_cr double precision,
  day_type text, day_description text, source text, is_actual boolean,
  created_at timestamptz not null default now(), updated_at timestamptz not null default now(),
  nontx_rev_cr double precision, active_futures integer, active_options integer, data_source text);
do $$ begin
  if not exists (select from pg_roles where rolname = 'anon') then create role anon nologin; end if;
  if not exists (select from pg_roles where rolname = 'authenticated') then create role authenticated nologin; end if;
end $$;
grant usage on schema public to anon, authenticated;
grant select, insert, update, delete on public.mcx_daily_revenue to anon;   -- today's anon writers (pre-lock)
grant usage, select on sequence public.mcx_daily_revenue_id_seq to anon;
alter default privileges in schema public grant execute on functions to anon, authenticated;   -- as Supabase does
"""


def upsert(date, total, source, data_source="relay_live"):
    """What PostgREST's on_conflict=trading_date upsert does."""
    return (f"insert into public.mcx_daily_revenue (trading_date, total_rev_cr, fut_rev_cr, source, data_source, is_actual) "
            f"values ('{date}', {total}, {total * 0.8:.4f}, '{source}', '{data_source}', true) "
            f"on conflict (trading_date) do update set total_rev_cr = excluded.total_rev_cr, fut_rev_cr = excluded.fut_rev_cr, "
            f"source = excluded.source, data_source = excluded.data_source, is_actual = excluded.is_actual;")


def main():
    tmp = Path(tempfile.mkdtemp(prefix="mcx_pg_"))
    data, sock = tmp / "data", tmp
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
    env = {**os.environ, "PGHOST": str(sock), "PGPORT": str(port), "PGUSER": "postgres", "PGDATABASE": "postgres",
           "LC_ALL": "C", "LANG": "C"}                     # Postgres won't start without a valid locale
    run = lambda *a, **k: subprocess.run(a, env=env, capture_output=True, text=True, **k)
    try:
        r = run(BIN["initdb"], "-D", str(data), "-U", "postgres", "--auth=trust", "-E", "UTF8", "--locale=C")
        assert r.returncode == 0, r.stderr
        r = run(BIN["pg_ctl"], "-D", str(data), "-l", str(tmp / "log"), "-w", "start",
                "-o", f"-p {port} -k {sock} -c listen_addresses=''")
        assert r.returncode == 0, r.stderr + (tmp / "log").read_text()

        def psql(sql, role=None, ok=True):
            pre = f"set role {role};\n" if role else ""
            r = run(BIN["psql"], "-v", "ON_ERROR_STOP=1", "-X", "-q", "-At", "-c", pre + sql)
            if ok and r.returncode != 0:
                raise AssertionError(r.stderr)
            return r

        q = lambda sql, role=None: psql(sql, role).stdout.strip()
        psql(TABLE)
        for f in ("guard_mcx_daily_revenue.sql", "create_revenue_revisions.sql"):
            r = run(BIN["psql"], "-v", "ON_ERROR_STOP=1", "-X", "-q", "-f", str(SQL / f))
            check(f"{f} applies", r.returncode == 0, r.stderr)
        r = run(BIN["psql"], "-v", "ON_ERROR_STOP=1", "-X", "-q", "-f", str(SQL / "create_revenue_revisions.sql"))
        check("revisions SQL is safe to run twice", r.returncode == 0, r.stderr)
        ex = q("select has_function_privilege('anon', 'public.mcx_daily_revenue_log_revision()', 'execute')")
        check("anon has no EXECUTE on the logging function", ex == "f", ex)

        n = lambda d: int(q(f"select count(*) from public.mcx_daily_revenue_revisions where trading_date = '{d}'"))
        psql(upsert("2026-12-01", 14.10, "mcx_relay_eod"), role="anon")
        check("insert: a new row is not a revision", n("2026-12-01") == 0)
        psql(upsert("2026-12-01", 14.10, "mcx_relay_eod"), role="anon")
        check("re-upsert of the same values: not a revision", n("2026-12-01") == 0)
        psql(upsert("2026-12-01", 13.20, "mcx_historical", "mcx_historical_detailed"), role="anon")
        check("guard-refused overwrite: row kept, nothing logged",
              n("2026-12-01") == 0 and q("select total_rev_cr from public.mcx_daily_revenue where trading_date = '2026-12-01'") == "14.1")
        psql(upsert("2026-12-01", 14.60, "mcx_historical", "mcx_historical_reconciled"), role="anon")
        row = q("select op, old_source, new_source, old_total_rev_cr, new_total_rev_cr, old_row->>'data_source' "
                "from public.mcx_daily_revenue_revisions where trading_date = '2026-12-01'")
        check("reconciliation replace: the relay's value is kept", row == "UPDATE|mcx_relay_eod|mcx_historical|14.1|14.6|relay_live", row)
        who = q("select distinct db_role from public.mcx_daily_revenue_revisions")
        check("the writer's role is recorded (not the function owner)", who == "anon", who)
        psql(upsert("2026-12-01", 14.65, "mcx_historical", "mcx_historical_reconciled"), role="anon")
        check("a second correction adds a second revision", n("2026-12-01") == 2)
        fp = q("select total_rev_cr, source, revised, current_total_rev_cr from public.mcx_daily_revenue_first_print "
               "where trading_date = '2026-12-01'")
        check("first-print view: first value, its source, revised, and today's value", fp == "14.1|mcx_relay_eod|t|14.65", fp)
        psql(upsert("2026-12-02", 15.00, "mcx_relay_eod"), role="anon")
        fp2 = q("select total_rev_cr, revised from public.mcx_daily_revenue_first_print where trading_date = '2026-12-02'")
        check("first-print view: an unrevised day is the stored row", fp2 == "15|f", fp2)
        psql("delete from public.mcx_daily_revenue where trading_date = '2026-12-02';", role="anon")
        dl = q("select op, old_total_rev_cr, new_row is null from public.mcx_daily_revenue_revisions where trading_date = '2026-12-02'")
        check("delete: the deleted row is kept", dl == "DELETE|15|t", dl)
        psql(upsert("2026-12-02", 99.0, "mcx_relay_eod"), role="anon")      # written again after the delete
        fp3 = q("select total_rev_cr, revised, deleted_and_rewritten, current_total_rev_cr "
                "from public.mcx_daily_revenue_first_print where trading_date = '2026-12-02'")
        check("delete then re-insert: first print is the original, flagged", fp3 == "15|t|t|99", fp3)
        fp4 = q("select deleted_and_rewritten from public.mcx_daily_revenue_first_print where trading_date = '2026-12-01'")
        check("an updated-only day is not flagged as deleted", fp4 == "f", fp4)
        check("anon can read the revisions", q("select count(*) from public.mcx_daily_revenue_revisions", role="anon") == "3")
        r = psql("insert into public.mcx_daily_revenue_revisions (trading_date, op, old_row) values ('2026-12-03', 'UPDATE', '{}');",
                 role="anon", ok=False)
        check("anon cannot write the revisions directly", r.returncode != 0 and "denied" in r.stderr.lower(), r.stderr)
        r = psql("update public.mcx_daily_revenue_revisions set old_total_rev_cr = 0;", role="anon", ok=False)
        check("anon cannot rewrite history", r.returncode != 0 or q("select count(*) from public.mcx_daily_revenue_revisions "
                                                                    "where old_total_rev_cr = 0") == "0", r.stderr)
        # A logging failure must never block a revenue write
        psql("alter table public.mcx_daily_revenue_revisions rename to mcx_daily_revenue_revisions_x;")
        r = psql(upsert("2026-12-01", 14.70, "mcx_historical", "mcx_historical_reconciled"), role="anon", ok=False)
        val = q("select total_rev_cr from public.mcx_daily_revenue where trading_date = '2026-12-01'")
        check("logging failure: the write still lands, with a warning", r.returncode == 0 and val == "14.7"
              and "could not log" in r.stderr, (r.returncode, val, r.stderr))
    finally:
        run(BIN["pg_ctl"], "-D", str(data), "-m", "immediate", "stop")
        shutil.rmtree(tmp, ignore_errors=True)
    print(f"\n{'ALL PASS' if not failed else str(failed) + ' FAILED'}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

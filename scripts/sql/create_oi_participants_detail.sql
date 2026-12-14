-- ============================================================================
-- Create mcx_oi_participants_detail: open interest and turnover by participant
-- category, from MCX's daily "Disclosure of Open Interest and Turnover for
-- various categories of market participants" workbook.
-- ============================================================================
-- mcx_oi_participants keeps only the participant COUNTS (the last table of
-- PART A). This table keeps the rest that we used to discard:
--   measure 'oi'        PART A, first table: open interest by category, long
--                       and short, in the contract's unit (KGS, BBL, MMBTU, ...)
--   measure 'turnover'  PART B, first table: turnover by category, INR crore
--
-- Read it carefully:
--   * Turnover is two-sided (buy plus sell). For options MCX reports NOTIONAL
--     turnover (strike plus premium), not premium. A category's share of it is
--     never a share of exchange fees: fees are charged on option premium.
--   * Open interest is a position snapshot; turnover is a flow.
--   * A blank or missing cell is NULL, never 0. A suppressed cell ("<10") is
--     NULL with the column name listed in `censored`.
--   * Directional columns (*_long / *_short) are filled where the sheet has a
--     long/short split; undirected columns (fpo, vcp, ...) where it does not.
--
-- Writers: scripts/mcx_relay.py (refresh_oi_participants_local) and
-- scripts/backfill_oi_participants.py, both with the service-role key.
-- Composite primary key (no id) so PostgREST merge-duplicates upserts work
-- without an on_conflict hint, as for mcx_commodity_daily.
--
-- Run ONCE in the MCX project's SQL editor. Idempotent. Rollback:
--   drop table if exists public.mcx_oi_participants_detail;
-- ============================================================================

create table if not exists public.mcx_oi_participants_detail (
  report_date    date        not null,
  commodity      text        not null,   -- as MCX writes it, same as mcx_oi_participants
  instrument     text        not null,   -- Futures | Options
  measure        text        not null check (measure in ('oi', 'turnover')),
  unit           text,                   -- oi: the contract unit; turnover: 'INR crore'
  total          numeric,
  fpo_long       numeric,  fpo_short     numeric,
  vcp_long       numeric,  vcp_short     numeric,
  prop_long      numeric,  prop_short    numeric,
  dfi_long       numeric,  dfi_short     numeric,
  foreign_long   numeric,  foreign_short numeric,
  others_long    numeric,  others_short  numeric,
  fpo            numeric,
  vcp            numeric,
  prop           numeric,
  dfi            numeric,
  "foreign"      numeric,
  others         numeric,
  censored       text[]      not null default '{}',
  source         text        not null default 'mcx_xlsx',
  source_sha256  text,                   -- SHA-256 of the workbook the row came from
  created_at     timestamptz not null default now(),
  primary key (report_date, commodity, instrument, measure)
);

comment on table public.mcx_oi_participants_detail is
  'MCX category disclosure: OI (PART A) and two-sided turnover (PART B) by participant category. '
  'Options turnover is notional, never a fee share. NULL = missing; censored lists "<10" cells.';

-- Public read, service-role write (same as lock_mcx_other_tables.sql).
do $$
begin
  execute 'alter table public.mcx_oi_participants_detail enable row level security;';
  execute 'drop policy if exists "public_read_mcx_oi_participants_detail" on public.mcx_oi_participants_detail;';
  execute 'create policy "public_read_mcx_oi_participants_detail" on public.mcx_oi_participants_detail
             for select to anon, authenticated using (true);';
  execute 'revoke insert, update, delete, truncate on public.mcx_oi_participants_detail from anon, authenticated;';
end $$;

-- ============================================================================
-- Then, on the relay Mac (MCX refuses cloud IPs):
--   scripts/mcx_uv.sh python scripts/backfill_oi_participants.py --check-reference <csv> --dates ...
--   scripts/mcx_uv.sh python scripts/backfill_oi_participants.py --from 2024-09-02
-- See docs/MCX_Handover_Integration.md section 6.
-- ============================================================================

import React, { useState, useEffect } from 'react';
import { motion } from 'framer-motion';
import { ShieldAlert, RefreshCw, Brain } from 'lucide-react';

const API_BASE = import.meta.env.VITE_API_URL || 'http://localhost:8000';

const RISK_GRID = '90px 110px 240px 130px 110px 1fr';
const card = { background: 'rgba(255,255,255,0.04)', border: '1px solid rgba(255,255,255,0.08)', borderRadius: 12 };
const label = { fontFamily: "'Outfit', sans-serif", fontWeight: 700, fontSize: 10, textTransform: 'uppercase', letterSpacing: '0.06em', opacity: 0.5 };

const riskColor = (r) => (r >= 0.5 ? '#ef4444' : r >= 0.3 ? '#f59e0b' : '#00cc96');
const teamStyle = (team) => ({
    fontSize: 10, padding: '2px 8px', borderRadius: 999, textTransform: 'uppercase', letterSpacing: '0.05em', fontWeight: 700,
    fontFamily: "'Outfit', sans-serif",
    background: team === 'fraud' ? 'rgba(239,68,68,0.15)' : team === 'payments' ? 'rgba(245,158,11,0.15)' : 'rgba(255,255,255,0.06)',
    color: team === 'fraud' ? '#ef4444' : team === 'payments' ? '#f59e0b' : 'rgba(255,255,255,0.5)',
});

// The same adjudication runs on TWO engines with the SAME adapter contract:
// RW scores each purchase as it streams (ai_risk UDF inside a materialized
// view); StarRocks runs the identical UDF contract as user code (its native
// ai_complete is gated off for private endpoints) on a 10-second SUBMIT TASK (SR's minimum task interval).
// The toggle switches the read; the verdicts, questions and stats identical.
const SOURCE_META = {
    rw: {
        chip: 'LLM in the streaming path',
        chipStyle: { background: 'rgba(167,139,250,0.15)', color: '#a78bfa' },
        body: (
            <>An <strong style={{ color: '#a78bfa' }}>AI model</strong> (GLM-5.3, served through the team&apos;s LLM
                gateway) adjudicates <strong>every purchase</strong> as it streams through RisingWave: the
                database&apos;s <code style={{ fontFamily: 'monospace' }}>ai_decide</code> UDF sends each event&apos;s context
                to the model with three typed questions and gets back a{' '}
                <strong>fraud probability</strong>, the <strong>reviewing team</strong>, and an{' '}
                <strong>urgency score</strong> — as queryable SQL columns, not free text. The verdicts below are
                the 10 most recent, refreshed every 5 seconds.</>
        ),
        degraded: (
            <><strong style={{ opacity: 1 }}>RisingWave is required for this tab.</strong> The{' '}
                <code style={{ fontFamily: 'monospace' }}>purchase_risk</code> materialized view (the LLM
                adjudication) lives in RisingWave, so no verdicts can be scored while it&apos;s not running —
                start it via <code style={{ fontFamily: 'monospace' }}>⏯️ Pause/Resume RisingWave</code> in the
                script runner and the verdicts backfill automatically. Every other card on this dashboard
                works without it by design.</>
        ),
        engineStep: { name: 'RisingWave', text: 'the star: ingests the stream, and a materialized view calls the LLM per event as just another column. Verdicts are stored incrementally and queried like a normal table — no orchestrator, no cron.', udf: { name: 'ai_risk UDF', text: 'packs each row’s context + three typed questions into one HTTP call (native ai_decide() from RW 3.1.2 — our alpha predates it).' } },
        footer: 'Kafka carries events; RisingWave turns "call an LLM per event" into a column in a materialized view; the adapter makes the LLM answer in a database-grade contract; the dashboard just reads rows.',
    },
    sr: {
        chip: 'LLM on a 10-second task',
        chipStyle: { background: 'rgba(0,204,150,0.15)', color: '#00cc96' },
        body: (
            <>The <strong style={{ color: '#00cc96' }}>same adjudication on StarRocks</strong>: the identical
                adapter contract runs as a <code style={{ fontFamily: 'monospace' }}>type=&apos;Python&apos;</code> UDF
                (SR&apos;s native <code style={{ fontFamily: 'monospace' }}>ai_complete</code> is gated off for
                private endpoints — user code is not), and a{' '}
                <code style={{ fontFamily: 'monospace' }}>SUBMIT TASK</code> every 10 seconds scores purchases the
                verdict table has never seen. The same three typed questions, the same{' '}
                <strong>fraud probability</strong> / <strong>team</strong> / <strong>urgency</strong> verdict
                columns — batch-scheduled instead of per-event streaming. Toggle back to compare engines on
                the same stream.</>
        ),
        degraded: (
            <><strong style={{ opacity: 1 }}>StarRocks is required for this tab.</strong> The{' '}
                <code style={{ fontFamily: 'monospace' }}>sr_purchase_risk</code> view (the LLM adjudication)
                lives in StarRocks, and the Python UDF needs the CN&apos;s Python worker — check the stack is
                up. Every other card on this dashboard works without it by design.</>
        ),
        engineStep: { name: 'StarRocks', text: 'the twin: a SUBMIT TASK every 10 seconds (the SR floor) INSERTs newly-seen purchases through the UDF into a PRIMARY KEY verdict table — the page-3 pattern doing the LLM orchestration, no external scheduler.', udf: { name: 'ai_risk UDF (type=Python)', text: 'the identical contract as RW’s: state + three typed questions → /v1/systemone → schema-valid answers. SR validates its python_envs at startup and runs the worker on the CN.' } },
        footer: 'Kafka carries events; StarRocks turns "call an LLM per 10-second batch" into rows in a PRIMARY KEY table via a scheduled task; the adapter makes the LLM answer in a database-grade contract; the dashboard just reads rows.',
    },
};

const RiskTab = () => {
    const [data, setData] = useState({ degraded: true, items: [], stats: null });
    const [error, setError] = useState(false);
    const [lastFetch, setLastFetch] = useState(null);
    const [flaggedOnly, setFlaggedOnly] = useState(false);
    // SR first and default — its verdicts exist even with RisingWave down
    // (the SUBMIT TASK adjudications live in StarRocks), so the tab that
    // always works should greet the user (user catch 2026-12-27)
    const [source, setSource] = useState('sr');
    const meta = SOURCE_META[source];

    const fetchRisk = () => {
        fetch(`${API_BASE}/api/risk/current?source=${source}`)
            .then((r) => r.json())
            .then((d) => { setData(d); setError(false); setLastFetch(new Date()); })
            .catch(() => setError(true));
    };

    useEffect(() => {
        setData({ degraded: true, items: [], stats: null });
        fetchRisk();
        const id = setInterval(fetchRisk, 5000);
        return () => clearInterval(id);
    }, [source]);

    const stats = data.stats;
    const shown = flaggedOnly
        ? data.items.filter((it) => it.team && it.team !== 'none')
        : data.items;

    return (
        <div style={{ width: '100%', padding: '16px 24px', display: 'flex', gap: 24, overflow: 'auto', alignItems: 'stretch' }}>
            {/* Left: live verdicts */}
            <div style={{ flex: 1, minWidth: 0, display: 'flex', flexDirection: 'column', gap: 12 }}>
            {/* Explainer */}
            <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
                    <Brain size={20} style={{ color: '#a78bfa' }} />
                    <span style={{ fontFamily: "'Outfit', sans-serif", fontWeight: 700, fontSize: 20, color: 'rgba(255,255,255,0.95)' }}>
                        AI Risk Review
                    </span>
                    <span style={{
                        ...teamStyle('ai'), fontSize: 10, padding: '3px 10px', ...meta.chipStyle,
                    }}>
                        {meta.chip}
                    </span>
                    {/* The engine toggle: same adapter contract, two schedulers */}
                    <div style={{ display: 'flex', marginLeft: 'auto', gap: 0, border: '1px solid rgba(255,255,255,0.12)', borderRadius: 999, overflow: 'hidden' }}>
                        {[
                            { id: 'sr', logo: '/logos/starrocks.svg', text: '— task' },
                            { id: 'rw', logo: '/logos/risingwave.svg', text: '— streaming' },
                        ].map((t) => (
                            <button key={t.id} onClick={() => setSource(t.id)}
                                style={{
                                    cursor: 'pointer', border: 'none', padding: '5px 14px',
                                    fontFamily: "'Outfit', sans-serif", fontSize: 11, fontWeight: 700,
                                    background: source === t.id ? (t.id === 'rw' ? 'rgba(167,139,250,0.25)' : 'rgba(0,204,150,0.22)') : 'transparent',
                                    color: source === t.id ? (t.id === 'rw' ? '#a78bfa' : '#00cc96') : 'rgba(255,255,255,0.45)',
                                }}>
                                {t.logo && <img src={t.logo} alt=""
                                    style={{ height: 13, marginRight: 6,
                                        verticalAlign: '-2px' }} />}
                                {t.text}
                            </button>
                        ))}
                    </div>
                </div>
                <div style={{ opacity: 0.75, fontSize: 13, lineHeight: 1.45, fontFamily: "'Outfit', sans-serif" }}>
                    {meta.body}
                </div>
            </div>

            {/* Stats row */}
            <div style={{ display: 'flex', gap: 16 }}>
                {[
                    { label: 'Scored purchases', value: stats ? stats.scored : '—', color: '#ffffff' },
                    { label: 'Avg risk', value: stats && stats.avg_high_risk != null ? stats.avg_high_risk.toFixed(2) : '—', color: riskColor(stats?.avg_high_risk ?? 0) },
                    { label: 'Flagged (≥0.5)', value: stats ? stats.flagged : '—', color: '#ef4444' },
                    { label: 'Latest verdict', value: stats && stats.latest ? new Date(stats.latest).toLocaleTimeString() : '—', color: '#ffffff' },
                ].map((s) => (
                    <div key={s.label} style={{ ...card, flex: 1, padding: '9px 14px' }}>
                        <div style={label}>{s.label}</div>
                        <div style={{ fontFamily: 'monospace', fontSize: 21, fontWeight: 700, color: s.color }}>{s.value}</div>
                    </div>
                ))}
                <div style={{ display: 'flex', alignItems: 'center', opacity: 0.4, fontSize: 12, fontFamily: 'monospace' }}>
                    <RefreshCw size={12} style={{ marginRight: 6 }} />
                    <span>5s poll{lastFetch ? ` · ${lastFetch.toLocaleTimeString()}` : ''}</span>
                </div>
            </div>

            {data.degraded && !error && (
                <div style={{ ...card, padding: 16, fontSize: 13, opacity: data.rw_down ? 1 : 0.6, background: data.rw_down ? 'rgba(239,68,68,0.18)' : 'rgba(245,158,11,0.08)', borderColor: data.rw_down ? 'rgba(239,68,68,0.55)' : 'rgba(245,158,11,0.2)' }}>
                    {data.rw_down
                        ? <><span style={{ marginRight: 8 }}>⛔</span><strong style={{ opacity: 1 }}>RisingWave is down right now</strong> — the purchase_risk materialized view lives there, so no verdicts can be scored. Start it via <code style={{ fontFamily: 'monospace' }}>⏯️ Pause/Resume RisingWave</code> in the script runner and the verdicts backfill automatically. The StarRocks tab keeps adjudicating meanwhile.</>
                        : meta.degraded}
                </div>
            )}
            {error && (
                <div style={{ ...card, padding: 16, fontSize: 13, opacity: 0.6, background: 'rgba(239,68,68,0.08)', borderColor: 'rgba(239,68,68,0.2)' }}>
                    API unreachable — retrying every 5s.
                </div>
            )}

            {/* Top risky purchases */}
            {/* flex-grow + a definite max-height: the card takes the leftover
                space between the stats row and the questions strip, while the
                max-height clamps its intrinsic size — without it the 200-row
                content inflates the page to full table height. */}
            <div style={{ ...card, overflow: 'hidden', flex: 1, minHeight: 0, maxHeight: 'calc(100vh - 440px)', display: 'flex', flexDirection: 'column' }}>
                <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', padding: '12px 16px', borderBottom: '1px solid rgba(255,255,255,0.08)' }}>
                    <span style={{ display: 'flex', alignItems: 'center' }}>
                        <ShieldAlert size={14} style={{ marginRight: 8, color: '#ef4444' }} />
                        <span style={{ ...label, fontSize: 11, opacity: 0.7 }}>LLM-adjudicated purchases — most recent</span>
                    </span>
                    <button
                        onClick={() => setFlaggedOnly((v) => !v)}
                        style={{
                            display: 'flex', alignItems: 'center', gap: 6, cursor: 'pointer',
                            fontFamily: "'Outfit', sans-serif", fontSize: 10, fontWeight: 700,
                            textTransform: 'uppercase', letterSpacing: '0.05em',
                            padding: '4px 10px', borderRadius: 999, border: '1px solid',
                            borderColor: flaggedOnly ? 'rgba(239,68,68,0.5)' : 'rgba(255,255,255,0.12)',
                            background: flaggedOnly ? 'rgba(239,68,68,0.15)' : 'transparent',
                            color: flaggedOnly ? '#ef4444' : 'rgba(255,255,255,0.5)',
                        }}
                        title="Hide purchases the model routed to no team">
                        <span style={{
                            width: 22, height: 12, borderRadius: 999, position: 'relative',
                            background: flaggedOnly ? '#ef4444' : 'rgba(255,255,255,0.15)',
                        }}>
                            <span style={{
                                position: 'absolute', top: 2, left: flaggedOnly ? 12 : 2,
                                width: 8, height: 8, borderRadius: 999, background: '#fff',
                            }} />
                        </span>
                        Needs review
                    </button>
                </div>
                <div style={{ padding: '4px 16px', flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
                    <div style={{ display: 'grid', gridTemplateColumns: RISK_GRID, columnGap: 14, padding: '8px 0', ...label }}>
                        <span>User</span>
                        <span>Amount</span>
                        <span>Risk</span>
                        <span>Team</span>
                        <span>Urgency</span>
                        <span>Time</span>
                    </div>
                    {/* Rows scroll inside the card (older verdicts stay reachable);
                        the column header above stays pinned; the rows fill the
                        card's height exactly (no dead space). */}
                    <div style={{ flex: 1, minHeight: 0, overflowY: 'auto' }}>
                    {shown.length === 0 && !data.degraded && !error && (
                        <div style={{ padding: '24px 0', fontSize: 13, opacity: 0.4, fontFamily: 'monospace' }}>
                            {flaggedOnly ? 'no purchases routed to a team yet' : 'waiting for decisions…'}
                        </div>
                    )}
                    {shown.map((it) => {
                        const flagged = (it.high_risk ?? 0) >= 0.5;
                        return (
                        <motion.div key={`${it.user_id}-${it.event_time}`}
                            initial={{ opacity: 0, x: -12 }}
                            animate={{ opacity: 1, x: 0 }}
                            transition={{ duration: 0.25 }}
                            style={{
                                display: 'grid', gridTemplateColumns: RISK_GRID, columnGap: 14, alignItems: 'center',
                                padding: '5px 0 5px 8px', borderTop: '1px solid rgba(255,255,255,0.05)',
                                background: flagged ? 'rgba(239,68,68,0.10)' : 'transparent',
                                borderLeft: flagged ? '3px solid #ef4444' : '3px solid transparent',
                                borderRadius: 6,
                            }}>
                            <span style={{ fontFamily: 'monospace', fontSize: 13, color: 'rgba(255,255,255,0.8)' }}>#{it.user_id}</span>
                            <span style={{ fontFamily: 'monospace', fontSize: 13, color: 'rgba(255,255,255,0.9)' }}>${Number(it.amount).toFixed(2)}</span>
                            <span style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                                <span style={{
                                    fontFamily: 'monospace', fontSize: 13, fontWeight: 700,
                                    color: it.high_risk != null ? riskColor(it.high_risk) : 'rgba(255,255,255,0.30)',
                                }}>
                                    {it.high_risk != null ? it.high_risk.toFixed(2) : 'null'}
                                </span>
                                <span style={{ flex: 1, height: 6, borderRadius: 999, overflow: 'hidden', background: 'rgba(255,255,255,0.08)', maxWidth: 120, minWidth: 70 }}>
                                    {it.high_risk != null && (
                                        <span style={{ display: 'block', height: '100%', borderRadius: 999, width: `${Math.round(it.high_risk * 100)}%`, background: riskColor(it.high_risk) }} />
                                    )}
                                </span>
                            </span>
                            <span>
                                <span style={teamStyle(it.team)}>{it.team ?? '—'}</span>
                            </span>
                            <span style={{ fontFamily: 'monospace', fontSize: 13, color: 'rgba(255,255,255,0.7)' }}>
                                {it.urgency != null ? it.urgency.toFixed(1) : '—'}
                            </span>
                            <span style={{ fontFamily: 'monospace', fontSize: 12, color: 'rgba(255,255,255,0.4)' }}>
                                {it.event_time ? new Date(it.event_time).toLocaleTimeString() : '—'}
                            </span>
                        </motion.div>
                        );
                    })}
                    </div>
                </div>
            </div>

            {/* The typed question set — compact strip; marginTop auto pins its
                bottom edge to the bottom of the (taller) right sidebar */}
            <div style={{ ...card, padding: '10px 16px 12px', marginTop: 'auto' }}>
                <div style={{ ...label, fontSize: 11, opacity: 0.7, marginBottom: 8 }}>
                    The three questions (SQL constant, in sql/ai_decide_demo.sql) — the model may refuse any of them, which surfaces as SQL NULL (unanswered ≠ zero)
                </div>
                <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr', gap: 12 }}>
                    {[
                        { name: 'high_risk', type: 'noul', color: '#00cc96', desc: 'Does this purchase look like bot or fraud activity? Consider whether the amount is unusual (very high, or suspiciously round like 99.00/100.00) for an e-commerce funnel event. Answer: probability in [0, 1] — SQL gates alerts on WHERE high_risk > 0.5.' },
                        { name: 'team', type: 'choice', color: '#f59e0b', desc: 'Which team should review this purchase? Exactly one declared label: payments / fraud / none — closed-world, so verdicts join against a routing table.' },
                        { name: 'urgency', type: 'score', color: '#a78bfa', desc: 'How urgently should this purchase be reviewed? A fractional position on the ordered levels routine → today → immediate (0 / 1 / 2), not a probability.' },
                    ].map((q) => (
                        <div key={q.name} style={{ background: 'rgba(0,0,0,0.3)', padding: '8px 10px', borderRadius: 8, borderLeft: `2px solid ${q.color}`, height: '100%', boxSizing: 'border-box' }}>
                            <span style={{ fontFamily: 'monospace', fontSize: 11, fontWeight: 700, color: q.color }}>{q.name}</span>
                            <span style={{ fontFamily: 'monospace', fontSize: 10, opacity: 0.45, marginLeft: 8 }}>{q.type}</span>
                            <div style={{ fontSize: 10.5, lineHeight: 1.4, opacity: 0.65, fontFamily: "'Outfit', sans-serif", marginTop: 3 }}>{q.desc}</div>
                        </div>
                    ))}
                </div>
            </div>
            </div>

            {/* Right: how it works */}
            <div style={{ width: 360, flexShrink: 0, display: 'flex', flexDirection: 'column', gap: 16 }}>
                <div style={{ ...card, padding: 20, flex: 1 }}>
                <div style={{ ...label, fontSize: 11, opacity: 0.7, marginBottom: 14 }}>How it works — component by component</div>
                <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
                    {[
                        { n: 1, name: 'Producer', text: 'generates synthetic purchases, one per second, into Kafka.' },
                        { n: 2, name: 'Kafka (Redpanda)', text: 'the durable event log — one topic feeds the dashboard, the syncs, and this pipeline independently.' },
                        { n: 3, name: meta.engineStep.name, text: meta.engineStep.text, star: true },
                        { n: 4, name: meta.engineStep.udf.name, text: meta.engineStep.udf.text },
                        { n: 5, name: 'Adapter (:8011)', text: 'protocol shim: forces schema-valid JSON answers (never prose) and holds the only copy of the gateway token.' },
                        { n: 6, name: 'LLM (GLM-5.3)', text: 'the judge — fraud probability, reviewing team, urgency score, per event.' },
                        { n: 7, name: 'This dashboard', text: 'just reads rows. No ML code, no AI SDK — all intelligence happened upstream, inside the database.' },
                    ].map((s) => (
                        <div key={s.n} style={{
                            display: 'flex', gap: 10, padding: '8px 10px', borderRadius: 8,
                            background: s.star ? 'rgba(167,139,250,0.08)' : 'transparent',
                            border: s.star ? '1px solid rgba(167,139,250,0.25)' : '1px solid transparent',
                        }}>
                            <span style={{
                                flexShrink: 0, width: 20, height: 20, borderRadius: 999, display: 'flex',
                                alignItems: 'center', justifyContent: 'center', fontSize: 11, fontWeight: 700,
                                fontFamily: "'Outfit', sans-serif",
                                background: s.star ? '#a78bfa' : 'rgba(255,255,255,0.08)',
                                color: s.star ? '#0b0e14' : 'rgba(255,255,255,0.6)',
                            }}>{s.n}</span>
                            <span style={{ fontSize: 12.5, lineHeight: 1.45, color: 'rgba(255,255,255,0.75)', fontFamily: "'Outfit', sans-serif" }}>
                                <strong style={{ color: s.star ? '#a78bfa' : 'rgba(255,255,255,0.92)' }}>{s.name}</strong>
                                {' — '}{s.text}
                            </span>
                        </div>
                    ))}
                </div>
                <div style={{ marginTop: 14, paddingTop: 12, borderTop: '1px solid rgba(255,255,255,0.08)', fontSize: 11.5, lineHeight: 1.5, fontStyle: 'italic', opacity: 0.55, fontFamily: "'Outfit', sans-serif" }}>
                    {meta.footer}
                </div>
                </div>
            </div>
        </div>
    );
};

export default RiskTab;

import React, { useState, useEffect } from 'react';
import { motion } from 'framer-motion';
import { ShieldAlert, RefreshCw, Brain } from 'lucide-react';

const API_BASE = import.meta.env.VITE_API_URL || 'http://localhost:8000';

const RISK_GRID = '90px 110px 240px 130px 110px 1fr';
const card = { background: 'rgba(255,255,255,0.04)', border: '1px solid rgba(255,255,255,0.08)', borderRadius: 12 };
const label = { fontFamily: "'Outfit', sans-serif", fontWeight: 700, fontSize: 10, textTransform: 'uppercase', letterSpacing: '0.06em', opacity: 0.5 };

const riskColor = (r) => (r >= 0.8 ? '#ef4444' : r >= 0.5 ? '#f59e0b' : '#00cc96');
const teamStyle = (team) => ({
    fontSize: 10, padding: '2px 8px', borderRadius: 999, textTransform: 'uppercase', letterSpacing: '0.05em', fontWeight: 700,
    fontFamily: "'Outfit', sans-serif",
    background: team === 'fraud' ? 'rgba(239,68,68,0.15)' : team === 'payments' ? 'rgba(245,158,11,0.15)' : 'rgba(255,255,255,0.06)',
    color: team === 'fraud' ? '#ef4444' : team === 'payments' ? '#f59e0b' : 'rgba(255,255,255,0.5)',
});

const RiskTab = () => {
    const [data, setData] = useState({ degraded: true, items: [], stats: null });
    const [error, setError] = useState(false);
    const [lastFetch, setLastFetch] = useState(null);

    const fetchRisk = () => {
        fetch(`${API_BASE}/api/risk/current`)
            .then((r) => r.json())
            .then((d) => { setData(d); setError(false); setLastFetch(new Date()); })
            .catch(() => setError(true));
    };

    useEffect(() => {
        fetchRisk();
        const id = setInterval(fetchRisk, 5000);
        return () => clearInterval(id);
    }, []);

    const stats = data.stats;

    return (
        <div style={{ width: '100%', padding: 24, display: 'flex', gap: 24, overflow: 'auto', alignItems: 'flex-start' }}>
            {/* Left: live verdicts */}
            <div style={{ flex: 1, minWidth: 0, display: 'flex', flexDirection: 'column', gap: 16 }}>
            {/* Explainer */}
            <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
                    <Brain size={20} style={{ color: '#a78bfa' }} />
                    <span style={{ fontFamily: "'Outfit', sans-serif", fontWeight: 700, fontSize: 20, color: 'rgba(255,255,255,0.95)' }}>
                        AI Risk Review
                    </span>
                    <span style={{
                        ...teamStyle('ai'), fontSize: 10, padding: '3px 10px',
                        background: 'rgba(167,139,250,0.15)', color: '#a78bfa',
                    }}>
                        LLM in the streaming path
                    </span>
                </div>
                <div style={{ opacity: 0.75, fontSize: 13.5, lineHeight: 1.5, fontFamily: "'Outfit', sans-serif", maxWidth: 1100 }}>
                    An <strong style={{ color: '#a78bfa' }}>AI model</strong> (GLM-5.3, served through the team's LLM
                    gateway) adjudicates <strong>every purchase</strong> as it streams through RisingWave: the
                    database's <code style={{ fontFamily: 'monospace' }}>ai_decide</code> UDF sends each event's context
                    to the model with three typed questions and gets back a{' '}
                    <strong>fraud probability</strong>, the <strong>reviewing team</strong>, and an{' '}
                    <strong>urgency score</strong> — as queryable SQL columns, not free text. The verdicts below are
                    the 10 most recent, refreshed every 5 seconds.
                </div>
            </div>

            {/* Stats row */}
            <div style={{ display: 'flex', gap: 16 }}>
                {[
                    { label: 'Scored purchases', value: stats ? stats.scored : '—', color: '#ffffff' },
                    { label: 'Avg risk', value: stats && stats.avg_high_risk != null ? stats.avg_high_risk.toFixed(2) : '—', color: riskColor(stats?.avg_high_risk ?? 0) },
                    { label: 'Flagged (>0.8)', value: stats ? stats.flagged : '—', color: '#ef4444' },
                    { label: 'Latest verdict', value: stats && stats.latest ? new Date(stats.latest).toLocaleTimeString() : '—', color: '#ffffff' },
                ].map((s) => (
                    <div key={s.label} style={{ ...card, flex: 1, padding: '14px 16px' }}>
                        <div style={label}>{s.label}</div>
                        <div style={{ fontFamily: 'monospace', fontSize: 24, fontWeight: 700, color: s.color }}>{s.value}</div>
                    </div>
                ))}
                <div style={{ display: 'flex', alignItems: 'center', opacity: 0.4, fontSize: 12, fontFamily: 'monospace' }}>
                    <RefreshCw size={12} style={{ marginRight: 6 }} />
                    <span>5s poll{lastFetch ? ` · ${lastFetch.toLocaleTimeString()}` : ''}</span>
                </div>
            </div>

            {data.degraded && !error && (
                <div style={{ ...card, padding: 16, fontSize: 13, opacity: 0.6, background: 'rgba(245,158,11,0.08)', borderColor: 'rgba(245,158,11,0.2)' }}>
                    Degraded: RisingWave (the ai_decide materialized view) is unreachable —
                    every other card on this dashboard works without it by design.
                </div>
            )}
            {error && (
                <div style={{ ...card, padding: 16, fontSize: 13, opacity: 0.6, background: 'rgba(239,68,68,0.08)', borderColor: 'rgba(239,68,68,0.2)' }}>
                    API unreachable — retrying every 5s.
                </div>
            )}

            {/* Top risky purchases */}
            <div style={{ ...card, overflow: 'hidden' }}>
                <div style={{ display: 'flex', alignItems: 'center', padding: '12px 16px', borderBottom: '1px solid rgba(255,255,255,0.08)' }}>
                    <ShieldAlert size={14} style={{ marginRight: 8, color: '#ef4444' }} />
                    <span style={{ ...label, fontSize: 11, opacity: 0.7 }}>LLM-adjudicated purchases — most recent</span>
                </div>
                <div style={{ padding: '4px 16px' }}>
                    <div style={{ display: 'grid', gridTemplateColumns: RISK_GRID, columnGap: 14, padding: '8px 0', ...label }}>
                        <span>User</span>
                        <span>Amount</span>
                        <span>Risk</span>
                        <span>Team</span>
                        <span>Urgency</span>
                        <span>Time</span>
                    </div>
                    {data.items.length === 0 && !data.degraded && !error && (
                        <div style={{ padding: '24px 0', fontSize: 13, opacity: 0.4, fontFamily: 'monospace' }}>waiting for decisions…</div>
                    )}
                    {data.items.map((it, idx) => {
                        const flagged = (it.high_risk ?? 0) >= 0.8;
                        return (
                        <motion.div key={`${it.user_id}-${it.event_time}-${idx}`}
                            initial={{ opacity: 0, x: -12 }}
                            animate={{ opacity: 1, x: 0 }}
                            transition={{ delay: idx * 0.03 }}
                            style={{
                                display: 'grid', gridTemplateColumns: RISK_GRID, columnGap: 14, alignItems: 'center',
                                padding: '8px 0 8px 8px', borderTop: '1px solid rgba(255,255,255,0.05)',
                                background: flagged ? 'rgba(239,68,68,0.10)' : 'transparent',
                                borderLeft: flagged ? '3px solid #ef4444' : '3px solid transparent',
                                borderRadius: 6,
                            }}>
                            <span style={{ fontFamily: 'monospace', fontSize: 13, color: 'rgba(255,255,255,0.8)' }}>#{it.user_id}</span>
                            <span style={{ fontFamily: 'monospace', fontSize: 13, color: 'rgba(255,255,255,0.9)' }}>${Number(it.amount).toFixed(2)}</span>
                            <span style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
                                <span style={{ fontFamily: 'monospace', fontSize: 13, fontWeight: 700, color: riskColor(it.high_risk ?? 0) }}>
                                    {it.high_risk != null ? it.high_risk.toFixed(2) : 'null'}
                                </span>
                                <span style={{ flex: 1, height: 6, borderRadius: 999, overflow: 'hidden', background: 'rgba(255,255,255,0.08)', maxWidth: 120, minWidth: 70 }}>
                                    <span style={{ display: 'block', height: '100%', borderRadius: 999, width: `${Math.round((it.high_risk ?? 0) * 100)}%`, background: riskColor(it.high_risk ?? 0) }} />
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

            {/* The typed question set */}
            <div style={{ ...card, padding: 16 }}>
                <div style={{ ...label, fontSize: 11, opacity: 0.7, marginBottom: 10 }}>The three questions (SQL constant)</div>
                <div style={{ display: 'flex', gap: 16 }}>
                    <pre style={{
                        margin: 0, flex: 1, fontFamily: 'monospace', fontSize: 10.5, lineHeight: 1.55,
                        color: 'rgba(255,255,255,0.75)', whiteSpace: 'pre-wrap',
                        background: 'rgba(0,0,0,0.3)', padding: 12, borderRadius: 8, overflowX: 'auto',
                    }}>{`{
  "high_risk": {
    "type": "noul",
    "instructions": "Does this purchase look like bot or
     fraud activity? Consider whether the amount
     is unusual (very high or suspiciously round
     like 99.00/100.00) for an e-commerce funnel
     event."
  },
  "team": {
    "type": "choice",
    "instructions": "Which team should review this
     purchase?",
    "options": ["payments", "fraud", "none"]
  },
  "urgency": {
    "type": "score",
    "instructions": "How urgently should this purchase
     be reviewed?",
    "levels": ["routine", "today", "immediate"]
  }
}`}</pre>
                    <div style={{ width: 220, fontSize: 11.5, lineHeight: 1.5, opacity: 0.65, fontFamily: "'Outfit', sans-serif", display: 'flex', flexDirection: 'column', gap: 8 }}>
                        <span><strong style={{ color: '#00cc96' }}>noul</strong> — a probability in [0, 1]; SQL gates on it (<code style={{ fontFamily: 'monospace' }}>WHERE high_risk &gt; 0.8</code>).</span>
                        <span><strong style={{ color: '#f59e0b' }}>choice</strong> — closed-world: exactly one declared label, so the verdict joins against a routing table.</span>
                        <span><strong style={{ color: '#a78bfa' }}>score</strong> — a fractional position on the ordered levels (0 = routine, 2 = immediate), not a probability.</span>
                        <span style={{ opacity: 0.7 }}>The model can refuse any question ({"{"}"type": "refusal"{'}'}), which surfaces as SQL NULL — unanswered ≠ zero. Full instructions in <code style={{ fontFamily: 'monospace' }}>sql/ai_decide_demo.sql</code>.</span>
                    </div>
                </div>
            </div>
            </div>

            {/* Right: how it works */}
            <div style={{ width: 360, flexShrink: 0, display: 'flex', flexDirection: 'column', gap: 16 }}>
                <div style={{ ...card, padding: 20 }}>
                <div style={{ ...label, fontSize: 11, opacity: 0.7, marginBottom: 14 }}>How it works — component by component</div>
                <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
                    {[
                        { n: 1, name: 'Producer', text: 'generates synthetic purchases, one per second, into Kafka.' },
                        { n: 2, name: 'Kafka (Redpanda)', text: 'the durable event log — one topic feeds the dashboard, the syncs, and this pipeline independently.' },
                        { n: 3, name: 'RisingWave', text: 'the star: ingests the stream, and a materialized view calls the LLM per event as just another column. Verdicts are stored incrementally and queried like a normal table — no orchestrator, no cron.', star: true },
                        { n: 4, name: 'ai_risk UDF', text: 'packs each row’s context + three typed questions into one HTTP call (native ai_decide() from RW 3.1.2 — our alpha predates it).' },
                        { n: 5, name: 'Adapter (:8010)', text: 'protocol shim: forces schema-valid JSON answers (never prose) and holds the only copy of the gateway token.' },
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
                    Kafka carries events; RisingWave turns "call an LLM per event" into a column in a
                    materialized view; the adapter makes the LLM answer in a database-grade contract;
                    the dashboard just reads rows.
                </div>
                </div>
            </div>
        </div>
    );
};

export default RiskTab;

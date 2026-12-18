"""Browser-independent checks for the shared reverse-ETL animation telemetry."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
TELEMETRY = ROOT / "docs" / "poc" / "js" / "reverse_etl_sync_telemetry.js"


def run_js(body: str) -> dict:
    script = f"""
const fs = require('fs');
const vm = require('vm');
const window = {{}};
const context = vm.createContext({{ window }});
vm.runInContext(fs.readFileSync({json.dumps(str(TELEMETRY))}, 'utf8'), context);
const view = window.ReverseEtlTelemetry.createDetailsView();
const output = (() => {{
{body}
}})();
process.stdout.write(JSON.stringify(output));
"""
    result = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is needed to execute the shared browser telemetry")
def test_initialization_is_delivery_evidence_without_claiming_a_kafka_flush():
    result = run_js(
        """
const before = view.hasDelivery();
view.applyInitialization({
  id: 'company:initialization-verified',
  type: 'initialization_verified',
  target_rows: { postgres: 33, risingwave: 33, starrocks: 33 },
  jdbc_lag: 0,
});
const initialized = {
  hasDelivery: view.hasDelivery(),
  hasKafkaDelivery: view.hasKafkaDelivery(),
  targetsSettled: view.targetsSettled(),
  sourceRows: view.getSourceRows(),
  summary: view.summary(),
};
view.reset();
return { before, initialized, afterReset: view.hasDelivery() };
"""
    )
    assert result["before"] is False
    assert result["initialized"] == {
        "hasDelivery": True,
        "hasKafkaDelivery": False,
        "targetsSettled": True,
        "sourceRows": 33,
        "summary": "Initialization verified · PG delivered · RW delivered · SR delivered",
    }
    assert "Kafka confirmed" not in result["initialized"]["summary"]
    assert result["afterReset"] is False


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is needed to execute the shared browser telemetry")
def test_kafka_flush_evidence_still_works_without_initialization():
    result = run_js(
        """
view.confirmDelivery({ id: 'company:kafka-delivery', type: 'kafka_delivery' });
return { hasDelivery: view.hasDelivery(), hasKafkaDelivery: view.hasKafkaDelivery(), summary: view.summary() };
"""
    )
    assert result == {"hasDelivery": True, "hasKafkaDelivery": True, "summary": "Kafka confirmed"}


def test_company_setup_marks_the_source_working_in_both_pages():
    two_d = (ROOT / "docs" / "poc" / "reverse_etl_data_flow.html").read_text()
    three_d = (ROOT / "docs" / "poc" / "reverse_etl_3d.html").read_text()
    assert "if (['setup', 'rebuild'].includes(body.action)) stagesRun(['src'], 'running', true);" in two_d
    assert 'if (["setup", "rebuild"].includes(action)) stagesRun(["src"], "running");' in three_d
    assert 'if (SYNC !== "company") stagesRun(["src"], "running");' not in three_d
    assert "!CHANGELESS_SYNCS.has(SYNC)) stagesRun(['src'], 'running', true);" not in two_d


def page_function(html: str, start: str, end: str) -> str:
    return start + html.split(start, 1)[1].split(end, 1)[0]


def run_page_fragment(fragment: str, setup: str, body: str) -> dict:
    script = f"""
const vm = require('vm');
{setup}
vm.runInContext({json.dumps(fragment)}, context);
const output = (() => {{
{body}
}})();
process.stdout.write(JSON.stringify(output));
"""
    result = subprocess.run(["node", "-e", script], capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout)


def test_combined_kafka_reader_step_and_watermark_skip_in_both_pages():
    two_d = (ROOT / "docs" / "poc" / "reverse_etl_data_flow.html").read_text()
    three_d = (ROOT / "docs" / "poc" / "reverse_etl_3d.html").read_text()
    title = "Events go to Kafka; readers deliver independently"
    assert title in two_d and title in three_d
    assert "{ num: '6'" not in two_d
    assert '{ num: "6"' not in three_d
    assert "Run sync (steps 2 – 5)" in two_d and "Run sync (steps 2 – 5)" in three_d
    assert "showObservedStep(watermarkAdvanced ? 4 : 3);" in two_d
    assert "if (watermarkAdvanced) spawnTravelers(['e8']);" in two_d
    assert "showDeliveryCard" not in two_d and "showDeliveryCard" not in three_d


def test_3d_rebuild_completion_uses_terminal_evidence_cards():
    html = (ROOT / "docs" / "poc" / "reverse_etl_3d.html").read_text()
    chain = page_function(html, "async function runRebuildChain", "\n// one rebuild run")
    terminal = chain.split('} while (!["SUCCESS", "FAILURE", "CANCELED"].includes(st.status));', 1)[1]
    before_status_check = terminal.split('if (st.status !== "SUCCESS")', 1)[0]
    assert '$("info").style.display = "none";' not in before_status_check
    success = terminal.split('if (telemetryView.hasDelivery()) {', 1)[1]
    assert 'const watermarkAdvanced = telemetryView.hasKafkaDelivery();' in success
    assert 'showTerminalAndClose(generation, watermarkAdvanced ? "5" : "4");' in success
    assert success.index('if (watermarkAdvanced) {') < success.index('spawnObservedTravelers(["e8"]);')
    assert 'else {\n        $("info").style.display = "none";\n        stagesRun(["state", "sync"], "done");' in success


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is needed to execute the 3D page functions")
def test_3d_immediate_postgres_delivery_emits_one_finite_burst_and_stops_continuous_emission():
    html = (ROOT / "docs" / "poc" / "reverse_etl_3d.html").read_text()
    fragment = page_function(html, "function syncTargetEmission()", "\nfunction spawnObservedTravelers")
    fragment += page_function(html, "function applyTargetObservation", "\nfunction startTargetWatch")
    fragment += page_function(html, "function startTargetWatch", "\nfunction processTelemetryEvent")
    result = run_page_fragment(
        fragment,
        """
const calls = { bursts: [] };
const observations = new Map();
const context = vm.createContext({
  cancelTargetWatch: null,
  ReverseEtlTelemetry: { watchTargets() { return () => {}; } },
  telemetryGeneration: 1,
  targetMotionStopped: new Set(),
  TARGET_NODES: { postgres: 'pg' },
  TARGET_EDGES: { postgres: ['e5', 'e6'] },
  TARGET_REGISTRY_EDGES: { postgres: 'e9' },
  SYNC: 'delta',
  reducedMotion: false,
  nodes: {},
  edgeEmission: { e5: 26, e6: 26, e9: 26 },
  emitCarry: { e5: 1, e6: 1, e9: 1 },
  pState: [],
  telemetryView: {
    targetsSettled: () => false,
    totalEvents: () => 1,
    beginTargets(names) { for (const name of names) observations.set(name, { state: 'checking' }); },
    getTarget: (name) => observations.get(name) || null,
    setTarget: (name, observation) => observations.set(name, observation),
    hasDelivery: () => true,
    summary: () => '',
  },
  syncOperationNote() {}, setTableRows() {}, stagesRun() {},
  spawnObservedTravelers(edges) {
    calls.bursts.push([...edges]);
    for (const edge of edges) context.pState.push({ edge, delay: 0 });
  },
});
""",
        """
vm.runInContext("startTargetWatch({ sync: 'delta', targets: ['postgres'] }, 'run', 1)", context);
const checkingEmission = [context.edgeEmission.e5, context.edgeEmission.e6, context.edgeEmission.e9];
const delivered = "applyTargetObservation(1, 'postgres', { state: 'delivered', source_rows: 2, target_rows: 2, verification: 'row_count' })";
vm.runInContext(delivered, context);
context.syncTargetEmission();
vm.runInContext(delivered, context);  // already delivered: no second burst
context.syncTargetEmission();
return {
  bursts: calls.bursts,
  checkingEmission,
  liveParticles: context.pState.map((particle) => particle.edge),
  emission: [context.edgeEmission.e5, context.edgeEmission.e6, context.edgeEmission.e9],
};
""",
    )
    assert result == {
        "bursts": [["e5", "e6", "e9"]],
        "checkingEmission": [26, 26, 26],
        "liveParticles": ["e5", "e6", "e9"],
        "emission": [0, 0, 0],
    }


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is needed to execute the 2D page functions")
def test_2d_immediate_postgres_delivery_emits_one_finite_burst_and_stops_continuous_flow():
    html = (ROOT / "docs" / "poc" / "reverse_etl_data_flow.html").read_text()
    fragment = page_function(html, "function syncTargetFlows()", "\nfunction showObservedStep")
    fragment += page_function(html, "function applyTargetObservation", "\nfunction startTargetWatch")
    fragment += page_function(html, "function startTargetWatch", "\nasync function run(")
    result = run_page_fragment(
        fragment,
        """
const calls = { bursts: [], flows: [] };
const observations = new Map();
const context = vm.createContext({
  cancelTargetWatch: null,
  ReverseEtlTelemetry: { watchTargets() { return () => {}; } },
  telemetryGeneration: 1,
  targetMotionStopped: new Set(),
  TARGET_NODES: { postgres: 'pg' },
  TARGET_EDGES: { postgres: ['e5', 'e6'] },
  TARGET_REGISTRY_EDGES: { postgres: 'e9' },
  SYNC: 'delta',
  SYNC_ENCODING: { delta: 'avro' },
  activeTravelers: new Set(),
  telemetryView: {
    targetsSettled: () => false,
    totalEvents: () => 1,
    beginTargets(names) { for (const name of names) observations.set(name, { state: 'checking' }); },
    getTarget: (name) => observations.get(name) || null,
    setTarget: (name, observation) => observations.set(name, observation),
    hasDelivery: () => true,
    summary: () => '',
  },
  syncOperationNote() {}, setTableRows() {}, stagesRun() {},
  workingFlow(edges, on) { calls.flows.push({ edges: [...edges], on }); },
  spawnTravelers(edges) {
    calls.bursts.push([...edges]);
    for (const edge of edges) context.activeTravelers.add({ dataset: { edge } });
  },
});
""",
        """
vm.runInContext("startTargetWatch({ sync: 'delta', targets: ['postgres'] }, 'run', 1)", context);
const checkingFlow = calls.flows[calls.flows.length - 1];
const delivered = "applyTargetObservation(1, 'postgres', { state: 'delivered', source_rows: 2, target_rows: 2, verification: 'row_count' })";
vm.runInContext(delivered, context);
context.syncTargetFlows();
vm.runInContext(delivered, context);  // already delivered: no second burst
context.syncTargetFlows();
return {
  bursts: calls.bursts,
  checkingFlow,
  liveParticles: [...context.activeTravelers].map((traveler) => traveler.dataset.edge),
  lastFlow: calls.flows[calls.flows.length - 1],
};
""",
    )
    assert result == {
        "bursts": [["e5", "e6", "e9"]],
        "checkingFlow": {"edges": ["e5", "e6", "e9"], "on": True},
        "liveParticles": ["e5", "e6", "e9"],
        "lastFlow": {"edges": ["e5", "e6", "e9"], "on": False},
    }

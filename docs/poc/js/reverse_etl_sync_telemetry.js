/* Run-scoped, batch-accurate telemetry shared by the 2D and 3D demos. */
(function (global) {
  "use strict";

  function createTracker(runId, { adopt = false } = {}) {
    let cursor = null;
    let first = true;
    const seen = new Set();
    return {
      url() {
        const query = new URLSearchParams({ telemetry: "1" });
        if (cursor) query.set("cursor", cursor);
        if (first && adopt) query.set("adopt", "1");
        return `/api/run/${encodeURIComponent(runId)}?${query}`;
      },
      accept(status) {
        first = false;
        if (status.telemetry_cursor) cursor = status.telemetry_cursor;
        const fresh = [];
        for (const event of status.telemetry || []) {
          if (!event.id || seen.has(event.id)) continue;
          seen.add(event.id);
          fresh.push(event);
        }
        return fresh;
      },
    };
  }

  function watchTargets({ runId, sync, targets, onUpdate, timeoutMs = 180000 }) {
    let cancelled = false;
    const timers = new Set();
    const controllers = new Set();
    const deadline = Date.now() + timeoutMs;

    function cancel() {
      cancelled = true;
      for (const timer of timers) clearTimeout(timer);
      timers.clear();
      for (const controller of controllers) controller.abort();
      controllers.clear();
    }

    async function poll(target) {
      if (cancelled) return;
      const controller = new AbortController();
      controllers.add(controller);
      try {
        const response = await fetch(
          `/api/check/${encodeURIComponent(sync)}/delivery/${encodeURIComponent(target)}?run=${encodeURIComponent(runId)}`,
          { signal: controller.signal, cache: "no-store" },
        );
        if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);
        const observation = await response.json();
        if (cancelled) return;
        onUpdate(target, observation);
        if (["delivered", "failed", "unverified"].includes(observation.state)) return;
      } catch (error) {
        if (cancelled || error.name === "AbortError") return;
        onUpdate(target, {
          target,
          state: "unknown",
          observed_at: Date.now() / 1000,
          detail: `target observation failed (${error.name})`,
        });
      } finally {
        controllers.delete(controller);
      }
      if (cancelled) return;
      if (Date.now() >= deadline) {
        onUpdate(target, {
          target,
          state: "unknown",
          observed_at: Date.now() / 1000,
          detail: "delivery was not confirmed within 180 seconds",
        });
        return;
      }
      const timer = setTimeout(() => {
        timers.delete(timer);
        poll(target);
      }, 2000);
      timers.add(timer);
    }

    for (const target of targets || []) poll(target);
    return cancel;
  }

  /* Evidence lives in the existing operation card, never a separate panel. */
  function createDetailsView() {
    const batches = new Map();
    const targets = new Map();
    let kafka = null;
    let initialization = null;
    let sourceRows = null;
    let adopted = false;

    function countLabel(count, singular) {
      const plural = singular === "batch" ? "batches" : `${singular}s`;
      return `${count} ${count === 1 ? singular : plural}`;
    }

    function totalEvents() {
      return [...batches.values()].reduce((sum, batch) => sum + batch.events, 0);
    }

    function targetsSettled() {
      return targets.size > 0 && [...targets.values()].every((observation) =>
        ["delivered", "failed", "unknown", "unverified"].includes(observation.state)
      );
    }

    function summary() {
      const parts = [];
      const ordered = [...batches.values()].sort((a, b) => a.batch - b.batch);
      if (adopted) parts.push("earlier history skipped");
      if (ordered.length) {
        parts.push(`${countLabel(ordered.length, "batch")} · ${countLabel(totalEvents(), "event")} · latest ${versionLabel(ordered[ordered.length - 1])}`);
      }
      if (kafka) parts.push("Kafka confirmed");
      else if (initialization) parts.push("Initialization verified");
      const shortNames = { postgres: "PG", risingwave: "RW", starrocks: "SR" };
      for (const [name, observation] of targets) {
        const state = String(observation.state || "unknown").replaceAll("_", " ");
        parts.push(`${shortNames[name] || name} ${state}`);
      }
      return parts.join(" · ");
    }

    return {
      reset() {
        batches.clear();
        targets.clear();
        kafka = null;
        initialization = null;
        sourceRows = null;
        adopted = false;
      },
      markAdopted() { adopted = true; },
      addBatch(event) {
        const batch = { ...event, observed_at: Date.now() / 1000 };
        batches.set(batch.id, batch);
        return batch;
      },
      confirmDelivery(event) {
        kafka = { ...event, observed_at: Date.now() / 1000 };
      },
      beginTargets(names) {
        for (const name of names || []) {
          if (!targets.has(name)) targets.set(name, { state: "checking", detail: "waiting for independent target observation" });
        }
      },
      setTarget(name, observation) {
        const previous = targets.get(name) || null;
        if (Number.isFinite(observation.source_rows)) sourceRows = observation.source_rows;
        targets.set(name, observation);
        return previous;
      },
      getTarget(name) { return targets.get(name) || null; },
      getSourceRows() { return sourceRows; },
      applyInitialization(event, onTarget) {
        // A preserved-watermark rebuild can skip after_delivery when its forced
        // snapshot has the same version as the watermark. Initialization is the
        // stronger terminal proof: every selected target matched the snapshot.
        initialization = { ...event };
        for (const [name, rows] of Object.entries(event.target_rows || {})) {
          const observation = {
            state: "delivered",
            recorded_at: event.recorded_at,
            observed_at: Date.now() / 1000,
            source_rows: rows,
            target_rows: rows,
            detail: `setup initialization matched ${rows} rows${name === "postgres" ? `; JDBC lag ${event.jdbc_lag}` : ""}`,
          };
          if (Number.isFinite(rows)) sourceRows = rows;
          const previous = targets.get(name) || null;
          if (onTarget) onTarget(name, observation, previous);
          else this.setTarget(name, observation);
        }
      },
      totalEvents,
      targetsSettled,
      hasDelivery() { return Boolean(kafka || initialization); },
      hasKafkaDelivery() { return Boolean(kafka); },
      summary,
    };
  }

  function versionLabel(batch) {
    const range = batch.version_from === batch.version_to
      ? `v${batch.version_from}`
      : `v${batch.version_from}–${batch.version_to}`;
    return `${range} of ${batch.version_target}`;
  }

  function timeLabel(epoch) {
    if (!Number.isFinite(epoch)) return "unknown time";
    return new Date(epoch * 1000).toLocaleTimeString([], {
      hour: "2-digit", minute: "2-digit", second: "2-digit",
    });
  }

  global.ReverseEtlTelemetry = { createTracker, createDetailsView, watchTargets, versionLabel, timeLabel };
})(window);

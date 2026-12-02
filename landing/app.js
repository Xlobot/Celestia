// Celestia — Kinetic Telemetry DAG, Interactive Fault-to-Recovery Playback & Scroll Reveals

(function () {
  const SCENARIOS = {
    null_spike: {
      incidentId: "#327",
      triggerType: "null_rate_spike",
      culpritJob: "job_ingest_orders",
      faultBranch: "orders",
      score: 80,
      blastRadius: ["clean.orders", "analytics.customer_sales_summary"],
      executionOrder: ["job_ingest_orders", "job_build_sales_summary"],
      actionStrategy: "FILTER_QUARANTINE_AND_REPROCESS",
      safetyGate: "Preconditions met, ready for human approval",
      safetyPassed: true,
      summary: "Revenue null rate spiked to 59.9% vs 0.000% baseline median",
      evidence: [
        { text: "Direct upstream writer in DAG lineage for clean.orders", pts: 25, lead: false },
        { text: "Job completed with partial_load_warning (>10% nulls)", pts: 25, lead: true },
        { text: "Produces clean.orders exhibiting verified null spike", pts: 20, lead: false },
        { text: "Earliest failing node in dependency chain", pts: 10, lead: false }
      ]
    },
    missing_file: {
      incidentId: "#288",
      triggerType: "missing_file",
      culpritJob: "job_ingest_orders",
      faultBranch: "orders",
      score: 100,
      blastRadius: ["clean.orders", "analytics.customer_sales_summary"],
      executionOrder: ["job_ingest_orders", "job_build_sales_summary"],
      actionStrategy: "RESTORE_SOURCE_AND_RETRY",
      safetyGate: "Blocked until raw_orders CSV is restored on disk",
      safetyPassed: false,
      summary: "Orders CSV absent on disk; freshness check exceeded 25h SLA while summary skipped",
      evidence: [
        { text: "Job execution failed with FileNotFoundError", pts: 35, lead: true },
        { text: "Direct upstream writer in DAG lineage for orders", pts: 25, lead: false },
        { text: "Produces clean.orders violating freshness SLA", pts: 20, lead: false },
        { text: "Isolation Forest telemetry anomaly (0.0 rows/s)", pts: 10, lead: false },
        { text: "Earliest failing upstream component (no failed parent)", pts: 10, lead: false }
      ]
    },
    row_drop: {
      incidentId: "#280",
      triggerType: "row_count_anomaly",
      culpritJob: "job_ingest_customers",
      faultBranch: "customers",
      score: 65,
      blastRadius: ["clean.customers", "analytics.customer_sales_summary"],
      executionOrder: ["job_ingest_customers", "job_build_sales_summary"],
      actionStrategy: "VALIDATE_SOURCE_VOLUME_AND_BACKFILL",
      safetyGate: "Preconditions met, ready for human approval",
      safetyPassed: true,
      summary: "Customer volume dropped 80.9% (1,960 rows vs 10,273 median)",
      evidence: [
        { text: "Upstream writer feeding clean.customers and sales summary", pts: 25, lead: true },
        { text: "Produces dataset below Tukey lower fence (>15% variance)", pts: 20, lead: false },
        { text: "Isolation Forest flagged throughput (1,960.0 rows/s)", pts: 10, lead: false },
        { text: "Earliest anomalous branch node (no upstream failures)", pts: 10, lead: false }
      ]
    },
    schema_drift: {
      incidentId: "#293",
      triggerType: "schema_drift",
      culpritJob: "job_ingest_customers",
      faultBranch: "customers",
      score: 55,
      blastRadius: ["clean.customers", "analytics.customer_sales_summary"],
      executionOrder: ["job_ingest_customers"],
      actionStrategy: "SCHEMA_PATCH_AND_MIGRATE",
      safetyGate: "Warning: customer_id type drifted int64 to object",
      safetyPassed: true,
      summary: "MD5 schema fingerprint changed after customer_id became string 'CUST_1234'",
      evidence: [
        { text: "Direct upstream owner of drifted clean.customers schema", pts: 25, lead: true },
        { text: "Produces clean.customers with changed MD5 hash", pts: 20, lead: false },
        { text: "Earliest anomalous branch node (no upstream failures)", pts: 10, lead: false }
      ]
    }
  };

  let currentKey = "null_spike";
  let recoveryTimers = [];
  let isRecovered = false;
  const reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  function clearRecoveryTimers() {
    recoveryTimers.forEach((id) => clearTimeout(id));
    recoveryTimers = [];
  }

  function animateScoreReadout(el, target) {
    if (!el) return;
    if (reduceMotion) {
      el.textContent = `${target} / 100`;
      return;
    }
    const startVal = 0;
    const duration = 420;
    const t0 = performance.now();
    function frame(now) {
      const p = Math.min(1, (now - t0) / duration);
      const eased = 1 - Math.pow(1 - p, 3);
      const val = Math.round(startVal + (target - startVal) * eased);
      el.textContent = `${val} / 100`;
      if (p < 1) requestAnimationFrame(frame);
    }
    requestAnimationFrame(frame);
  }

  function updateHeroSvgState(branch, recovered) {
    const custFlow = document.getElementById("flow-customers");
    const ordFlow = document.getElementById("flow-orders");
    const sumFlow = document.getElementById("flow-summary");
    const nodeCust = document.getElementById("node-ingest-customers");
    const nodeOrd = document.getElementById("node-ingest-orders");
    const nodeSum = document.getElementById("node-sales-summary");
    const stateBadge = document.getElementById("svg-sim-state");
    const stageCaption = document.getElementById("svg-stage-caption");

    if (!custFlow || !ordFlow || !sumFlow) return;

    [custFlow, ordFlow, sumFlow].forEach((el) => el.classList.remove("is-fault", "is-blocked"));
    [nodeCust, nodeOrd, nodeSum].forEach((n) => {
      if (n) n.classList.remove("dag-node-fault", "dag-node-skipped");
    });

    if (recovered) {
      if (stateBadge) {
        stateBadge.textContent = "All pipelines nominal";
        stateBadge.className = "sim-state-label state-healthy";
      }
      if (stageCaption) stageCaption.textContent = "Post-recovery checks passed · resolved";
      return;
    }

    if (branch === "customers") {
      custFlow.classList.add("is-fault");
      sumFlow.classList.add("is-blocked");
      if (nodeCust) nodeCust.classList.add("dag-node-fault");
      if (nodeSum) nodeSum.classList.add("dag-node-skipped");
      if (stageCaption) stageCaption.textContent = "Fault isolated at job_ingest_customers";
    } else {
      ordFlow.classList.add("is-fault");
      sumFlow.classList.add("is-blocked");
      if (nodeOrd) nodeOrd.classList.add("dag-node-fault");
      if (nodeSum) nodeSum.classList.add("dag-node-skipped");
      if (stageCaption) stageCaption.textContent = "Fault isolated at job_ingest_orders";
    }

    if (stateBadge) {
      stateBadge.textContent = "Active triage";
      stateBadge.className = "sim-state-label state-fault";
    }
  }

  function resetCascadeStrip() {
    document.querySelectorAll(".cascade-step").forEach((s) => {
      s.classList.remove("is-active", "is-done");
    });
  }

  function renderScenario(key) {
    const sc = SCENARIOS[key];
    if (!sc) return;

    clearRecoveryTimers();
    currentKey = key;
    isRecovered = false;
    resetCascadeStrip();
    updateHeroSvgState(sc.faultBranch, false);

    document.querySelectorAll(".scenario-tab").forEach((btn) => {
      const active = btn.dataset.scenario === key;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-selected", String(active));
    });

    const elCulprit = document.getElementById("preview-culprit");
    const elScore = document.getElementById("preview-score");
    const elTrigger = document.getElementById("preview-trigger");
    const elSummary = document.getElementById("preview-summary");
    const elEvidence = document.getElementById("preview-evidence");
    const elBlast = document.getElementById("preview-blast");
    const elOrder = document.getElementById("preview-order");
    const elAction = document.getElementById("preview-action");
    const elGate = document.getElementById("preview-gate");
    const elGateState = document.getElementById("preview-gate-state");
    const recoverBtn = document.getElementById("btn-sim-recover");

    if (elCulprit) elCulprit.textContent = sc.culpritJob;
    animateScoreReadout(elScore, Math.min(sc.score, 100));
    if (elTrigger) elTrigger.textContent = `${sc.incidentId} · ${sc.triggerType}`;
    if (elSummary) elSummary.textContent = sc.summary;

    if (elEvidence) {
      elEvidence.innerHTML = sc.evidence
        .map((item) => {
          const w = Math.round((item.pts / 35) * 100);
          return `
          <li class="evidence-item">
            <span>${item.text}</span>
            <span class="bar-track" aria-hidden="true">
              <span class="bar-fill ${item.lead ? "is-lead" : ""}" data-width="${w}%"></span>
            </span>
            <span class="pts-col">+${item.pts} pts</span>
          </li>`;
        })
        .join("");

      requestAnimationFrame(() => {
        elEvidence.querySelectorAll(".bar-fill").forEach((bar) => {
          bar.style.width = bar.dataset.width || "0%";
        });
      });
    }

    if (elBlast) elBlast.textContent = sc.blastRadius.join(", ");
    if (elOrder) elOrder.textContent = sc.executionOrder.join(" -> ");
    if (elAction) elAction.textContent = sc.actionStrategy;
    if (elGate) elGate.textContent = sc.safetyGate;
    if (elGateState) {
      elGateState.textContent = sc.safetyPassed ? "Preconditions met" : "Execution blocked";
      elGateState.style.color = sc.safetyPassed ? "var(--positive-light)" : "var(--negative-light)";
    }

    if (recoverBtn) {
      recoverBtn.disabled = !sc.safetyPassed;
      recoverBtn.textContent = sc.safetyPassed ? "Simulate recovery" : "Blocked by safety gate";
    }
  }

  // Interactive 4-stage Recovery Animation inside the Workbench
  const recoverBtn = document.getElementById("btn-sim-recover");
  if (recoverBtn) {
    recoverBtn.addEventListener("click", () => {
      const sc = SCENARIOS[currentKey];
      if (!sc || !sc.safetyPassed || isRecovered) return;

      clearRecoveryTimers();
      resetCascadeStrip();
      recoverBtn.disabled = true;
      recoverBtn.textContent = "Running cascade";

      const steps = Array.from(document.querySelectorAll(".cascade-step"));
      const delayStep = reduceMotion ? 0 : 420;

      steps.forEach((stepEl, idx) => {
        const tActive = setTimeout(() => {
          steps.slice(0, idx).forEach((prev) => {
            prev.classList.remove("is-active");
            prev.classList.add("is-done");
          });
          stepEl.classList.add("is-active");
        }, idx * delayStep);
        recoveryTimers.push(tActive);
      });

      const tFinish = setTimeout(() => {
        steps.forEach((s) => {
          s.classList.remove("is-active");
          s.classList.add("is-done");
        });
        isRecovered = true;
        updateHeroSvgState(sc.faultBranch, true);

        const elGateState = document.getElementById("preview-gate-state");
        const elGate = document.getElementById("preview-gate");
        if (elGateState) {
          elGateState.textContent = "Resolved";
          elGateState.style.color = "var(--positive-light)";
        }
        if (elGate) {
          elGate.textContent = "All 4 health checks passed; resolved_at stamped";
        }
        recoverBtn.textContent = "Pipeline verified";
      }, steps.length * delayStep);
      recoveryTimers.push(tFinish);
    });
  }

  document.querySelectorAll(".scenario-tab").forEach((btn) => {
    btn.addEventListener("click", () => renderScenario(btn.dataset.scenario));
  });
  renderScenario("null_spike");

  // Mobile Menu Toggle
  const menuBtn = document.getElementById("menu-toggle");
  const mobileMenu = document.getElementById("mobile-menu");
  if (menuBtn && mobileMenu) {
    menuBtn.addEventListener("click", () => {
      const open = mobileMenu.classList.toggle("is-open");
      menuBtn.setAttribute("aria-expanded", String(open));
    });
    mobileMenu.querySelectorAll("a").forEach((a) => {
      a.addEventListener("click", () => {
        mobileMenu.classList.remove("is-open");
        menuBtn.setAttribute("aria-expanded", "false");
      });
    });
  }

  // Copy CLI Commands
  const copyBtn = document.getElementById("copy-cli");
  const cliText = document.getElementById("cli-commands");
  if (copyBtn && cliText) {
    const labelSpan = copyBtn.querySelector("span");
    copyBtn.addEventListener("click", async () => {
      const lines = cliText.innerText
        .split("\n")
        .filter((l) => l.trim() && !l.trim().startsWith("#"))
        .join("\n");
      try {
        await navigator.clipboard.writeText(lines);
        if (labelSpan) labelSpan.textContent = "Copied";
        setTimeout(() => {
          if (labelSpan) labelSpan.textContent = "Copy";
        }, 1600);
      } catch (_) {
        if (labelSpan) labelSpan.textContent = "Manual copy";
      }
    });
  }

  // Scroll Choreography: Stagger Reveal, Metric Count-Ups & Score Chart Bars
  const revealEls = document.querySelectorAll("[data-reveal]");
  const countEls = document.querySelectorAll("[data-count-to]");
  const chartBars = document.querySelectorAll(".chart-bar[data-width]");

  function animateCounter(el) {
    if (el.dataset.counted) return;
    el.dataset.counted = "1";
    const target = parseFloat(el.dataset.countTo || "0");
    const suffix = el.dataset.suffix || "";
    const decimals = parseInt(el.dataset.decimals || "1", 10);

    if (reduceMotion) {
      el.textContent = `${target.toFixed(decimals)}${suffix}`;
      return;
    }
    const t0 = performance.now();
    const duration = 680;
    function frame(now) {
      const p = Math.min(1, (now - t0) / duration);
      const eased = 1 - Math.pow(1 - p, 3);
      el.textContent = `${(target * eased).toFixed(decimals)}${suffix}`;
      if (p < 1) requestAnimationFrame(frame);
    }
    requestAnimationFrame(frame);
  }

  if ("IntersectionObserver" in window && !reduceMotion) {
    const io = new IntersectionObserver(
      (entries) => {
        entries.forEach((entry) => {
          if (!entry.isIntersecting) return;
          entry.target.classList.add("is-visible");
          entry.target.querySelectorAll("[data-count-to]").forEach(animateCounter);
          if (entry.target.hasAttribute("data-count-to")) animateCounter(entry.target);
          entry.target.querySelectorAll(".chart-bar[data-width]").forEach((b) => {
            b.style.width = b.dataset.width;
          });
          io.unobserve(entry.target);
        });
      },
      { threshold: 0.14 }
    );
    revealEls.forEach((el) => io.observe(el));
    countEls.forEach((el) => io.observe(el));
    const chartSection = document.getElementById("weights-chart");
    if (chartSection) io.observe(chartSection);
  } else {
    revealEls.forEach((el) => el.classList.add("is-visible"));
    countEls.forEach(animateCounter);
    chartBars.forEach((b) => (b.style.width = b.dataset.width));
  }
})();

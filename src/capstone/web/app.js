const byId = (id) => document.getElementById(id);
let playing = false;
let playbackTimer = null;
let tickInProgress = false;
let simulationState = null;
let ticksSinceStateRefresh = 0;
let legacyClockOnlyApi = false;
let pendingWalkIns = 0;
let stateGeneration = 0;
const escapeText = (value) => String(value).replace(/[&<>"']/g, (char) => ({
  "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
}[char]));

async function request(path, payload) {
  const response = await fetch(path, {
    method: payload ? "POST" : "GET",
    headers: payload ? { "Content-Type": "application/json" } : undefined,
    body: payload ? JSON.stringify(payload) : undefined,
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || "Request failed");
  return data;
}

function taskCard(task, active) {
  const badge = task.status === "processing"
    ? `Background process · until ${escapeText(task.processing_until || "")}`
    : active ? "In service" : `Waiting · ${escapeText(task.enqueued_at || "")}`;
  const assumption = task.assumption ? `<small>Assumption: ${escapeText(task.assumption)}</small>` : "";
  const priority = task.priority
    ? `<small>Queue score ${task.priority.score} · ${escapeText(task.priority.reason)}</small>${task.ai_priority_reason ? `<small>AI advisor: ${escapeText(task.ai_priority_reason)}</small>` : ""}`
    : "";
  return `<li class="task-card ${active ? "active" : ""}">
    <strong>${escapeText(task.ticket)} · ${escapeText(task.label)}</strong>
    <small>${escapeText(task.variant)} · ${badge}</small>
    ${priority}
    ${assumption}
  </li>`;
}

function stationStat(iconName, value, label) {
  const iconPaths = {
    waiting: '<circle cx="12" cy="12" r="8.5"></circle><path d="M12 7v5l3 2"></path>',
    dropoff: '<path d="M12 3v11m-4-4 4 4 4-4"></path><path d="M4 15v5h16v-5"></path>',
    tray: '<path d="M3 8h18l-2 11H5L3 8Z"></path><path d="m3 8 3-4h12l3 4M7 12h10"></path>',
    busy: '<circle cx="12" cy="7" r="3.5"></circle><path d="M4 21v-2a8 8 0 0 1 16 0v2"></path>',
  };
  return `<span class="station-stat" role="img" aria-label="${escapeText(label)}"><svg viewBox="0 0 24 24" aria-hidden="true" focusable="false">${iconPaths[iconName]}</svg><span aria-hidden="true">${escapeText(value)}</span></span>`;
}

function renderTable(container, headers, rows, emptyText) {
  if (!rows.length) {
    container.innerHTML = `<p class="empty">${escapeText(emptyText)}</p>`;
    return;
  }
  container.innerHTML = `<table><thead><tr>${headers.map((header) => `<th>${escapeText(header)}</th>`).join("")}</tr></thead>
    <tbody>${rows.map((row) => `<tr>${row.map((cell) => `<td>${escapeText(cell)}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
}

function renderSimulationClock(state) {
  const [dateText, timeText] = state.clock.split("T");
  const [year, month, day] = dateText.split("-").map(Number);
  const [hour, minute] = timeText.split(":").map(Number);
  const period = hour >= 12 ? "PM" : "AM";
  const displayHour = hour % 12 || 12;
  const date = new Date(year, month - 1, day);
  const clockTime = byId("clock-time");
  clockTime.textContent = `${displayHour}:${String(minute).padStart(2, "0")} ${period}`;
  clockTime.dateTime = state.clock;
  byId("clock-date").textContent = date.toLocaleDateString("en-PH", {
    weekday: "long", month: "long", day: "numeric", year: "numeric",
  });
  const status = byId("clock-status");
  status.textContent = state.overtime_mode ? "Overtime" : state.is_open ? "Open" : "Closed";
  status.classList.toggle("closed", !state.is_open && !state.overtime_mode);
  status.classList.toggle("overtime", Boolean(state.overtime_mode));
  byId("simulation-clock").classList.toggle("overtime", Boolean(state.overtime_mode));
}

function formatDuration(minutes) {
  const rounded = Math.max(0, Math.ceil(Number(minutes) || 0));
  const hours = Math.floor(rounded / 60);
  const remainder = rounded % 60;
  return hours ? `${hours}h ${remainder}m` : `${remainder} min`;
}

function projectedOvertime(state, estimate) {
  if (state.overtime_mode) return formatDuration(state.overtime_minutes);
  // Keep the actual overtime total visible after the active queue clears.
  if (!estimate?.visit_count) return formatDuration(state.overtime_minutes || 0);
  const earliest = estimate.overtime_earliest_minutes;
  const latest = estimate.overtime_latest_minutes;
  if (!Number.isFinite(earliest) || !Number.isFinite(latest)) return "Pending";
  if (latest === 0) return "0 min";
  if (earliest === latest) return `~${formatDuration(latest)}`;
  return `~${formatDuration(earliest)}–${formatDuration(latest)}`;
}

function render(state) {
  if (simulationState && !state.queue_finish_estimate) {
    state = { ...simulationState, ...state, queue_finish_estimate: simulationState.queue_finish_estimate };
  }
  simulationState = state;
  renderSimulationClock(state);
  byId("routing-policy").value = state.routing_policy || "queue_aware";
  byId("notice").textContent = state.routing_policy === "fifo"
    ? "FIFO baseline: each visit takes the first eligible service in workflow order, and station queues serve oldest work first. Clinic consultation remains last."
    : "Queue-aware orchestration selects the least-pressured eligible station and ranks station work by wait, pressure, and downstream impact. Clinic consultation remains last; guarded staff moves need approval unless auto-approval is enabled.";
  byId("auto-approve-staff").checked = Boolean(state.auto_approve_staff_moves);
  const arrivalFlow = state.automatic_arrivals || {};
  byId("automatic-arrivals").checked = Boolean(arrivalFlow.enabled);
  const arrivalRateText = Number.isFinite(arrivalFlow.rate_per_hour)
    ? `${arrivalFlow.rate_per_hour} estimated/hour (range ${arrivalFlow.rate_range_per_hour?.join("–") || ""}/hour)`
    : "no arrivals outside operating hours";
  byId("arrival-flow-status").textContent = arrivalFlow.enabled
    ? `On · ${arrivalFlow.day_type || "daily"} profile · ${arrivalRateText} · ${arrivalFlow.generated_count || 0} generated this run.`
    : `Off · ${arrivalFlow.generated_count || 0} automatic arrivals this run; use manual intake or bookings.`;
  const advisor = state.ai_advisor || {};
  byId("ai-advisor-enabled").checked = Boolean(advisor.enabled);
  byId("ai-advisor-status").textContent = advisor.enabled
    ? `On · ${advisor.status || "ready"} · ${advisor.model || "configured model"}${advisor.last_error ? ` · fallback (${advisor.last_error})` : ""}`
    : "Off · deterministic scheduler active";
  byId("ai-advisor-usage").textContent = `${advisor.request_count || 0} requests · ${advisor.total_tokens || 0} tokens (${advisor.prompt_tokens || 0} input / ${advisor.completion_tokens || 0} output)`;
  const playButton = byId("toggle-play");
  playButton.disabled = Boolean(state.staffed_queue_finished);
  if (state.staffed_queue_finished) playButton.textContent = "Staffed queue finished";
  else playButton.textContent = playing ? "Pause simulation" : "Start simulation";
  byId("add-walkin").disabled = !state.accepting_arrivals || pendingWalkIns > 0;
  byId("book-visit").disabled = !state.accepting_arrivals;
  byId("sample-cohort").disabled = !state.accepting_arrivals || pendingWalkIns > 0;
  const estimate = state.queue_finish_estimate;
  const batch = state.specimen_batch;
  if (batch) {
    byId("specimen-tray").textContent = `${batch.items_in_tray}/${batch.capacity} specimens in replacement tray (${batch.visits_in_tray} visit sample sets) · analyzer limit ${batch.analyzer_capacity} specimens per batch`;
    byId("specimen-transit").textContent = batch.batches_in_transit
      ? `${batch.batches_in_transit} batch(es), ${batch.items_in_transit} specimens, travelling to Lab · next delivery ${batch.next_lab_arrival} · ${batch.transport_minutes} minutes · next scheduled pickup ${batch.next_pickup_at} · replacement tray available now.`
      : `No tray in transit · next pickup ${batch.next_pickup_at} · every ${batch.pickup_interval_minutes} minutes or when full · tray replaced immediately · Lab delivery takes ${batch.transport_minutes} minutes.`;
  } else if (estimate) {
    byId("specimen-tray").textContent = "Batch handoff is not configured.";
  }
  if (!estimate) {
    byId("finish-estimate").textContent = "Restart the local simulation server to load the estimate feature.";
    byId("finish-basis").textContent = "The running server is using an earlier version of the simulation API.";
    byId("specimen-tray").textContent = "Restart the local simulation server to load tray tracking.";
    showMessage("The page is updated, but the local simulation server needs a restart to load the new controls.", true);
  } else if (!estimate.visit_count) {
    byId("finish-estimate").textContent = state.staffed_queue_finished && state.background_processing_count
      ? "Staffed queue finished; background jobs remain."
      : "No active visits in the service queue.";
    byId("finish-basis").textContent = state.staffed_queue_finished && state.background_processing_count
      ? "The simulation clock stops after staffed work. Background jobs remain tracked and do not add overtime."
      : arrivalFlow.enabled
        ? "No active visits to project yet. Future synthetic arrivals and bookings are excluded."
        : "Awaiting results are complete for queueing purposes; future bookings are excluded.";
  } else if (!estimate.earliest || !estimate.latest) {
    byId("finish-estimate").textContent = estimate.blocking_reason === "waiting_for_full_tray"
      ? "Waiting for a full specimen tray before lab processing can finish."
      : "Could not project completion within 30 simulated days.";
    byId("finish-basis").textContent = `Projection covers ${estimate.visit_count} active visits; excludes future synthetic arrivals and bookings.`;
  } else {
    byId("finish-estimate").textContent = `${estimate.earliest} to ${estimate.latest}`;
    byId("finish-basis").textContent = `Range for ${estimate.visit_count} active visits, based on minimum-to-maximum station and background process times; excludes future synthetic arrivals and bookings.`;
  }
  byId("visit-count").textContent = state.visit_count;
  byId("waiting-count").textContent = state.waiting_count;
  byId("service-count").textContent = state.in_service_count;
  byId("background-count").textContent = state.background_processing_count || 0;
  byId("results-count").textContent = state.awaiting_results_count;
  byId("overtime-value").textContent = projectedOvertime(state, estimate);
  byId("staff-working-count").textContent = `${state.staff_working_count ?? 0}/${state.staff_total_count ?? 0}`;
  byId("overtime-label").textContent = `Overtime needed: ${state.overtime_staff_required_count ?? 0} staff`;
  const evaluation = state.evaluation || {};
  const policyLabel = state.routing_policy === "fifo" ? "FIFO baseline" : "Queue-aware orchestration";
  byId("evaluation-summary").textContent = `${policyLabel} · seed ${state.seed ?? "unknown"} · ${evaluation.staffed_complete_visits || 0} visits finished staffed services · ${evaluation.completed_tasks || 0} staffed services completed · mean wait ${evaluation.mean_wait_minutes || 0} min · P95 wait ${evaluation.p95_wait_minutes || 0} min`;
  const stationWaits = Object.entries(evaluation.station_waits || {});
  renderTable(
    byId("station-wait-table"),
    ["Station", "Completed", "Mean wait (min)", "P95 wait (min)"],
    stationWaits.map(([stationId, stats]) => [stationId.replaceAll("_", " "), stats.completed_tasks, stats.mean_wait_minutes, stats.p95_wait_minutes]),
    "Station wait metrics appear after services complete.",
  );
  const breakRows = state.staff_breaks || [];
  byId("staff-break-list").innerHTML = breakRows.length
    ? breakRows.map((item) => `<li class="task-item${item.on_break ? " in-service" : ""}"><strong>${escapeText(item.staff_id)}</strong> · ${item.starts_at.slice(11)}–${item.ends_at.slice(11)} · ${item.on_break ? "On break" : "Scheduled"}</li>`).join("")
    : '<li class="empty">No staff break schedule configured.</li>';
  const moves = state.staff_moves || [];
  byId("staff-move-list").innerHTML = moves.length
    ? moves.slice().reverse().map((move) => `<li class="task-card">
        <strong>${escapeText(move.staff_id)}: ${escapeText(move.source_station)} → ${escapeText(move.target_station)}</strong>
        <small>${escapeText(move.reason)}</small>
        ${move.ai_recommended ? "<small>AI advisor selected this option.</small>" : ""}
        <small>Status: ${escapeText(move.status)}</small>
        ${move.status === "pending" ? `<div class="move-actions"><button type="button" data-move-id="${escapeText(move.recommendation_id)}" data-move-decision="approve">Approve move</button><button type="button" data-move-id="${escapeText(move.recommendation_id)}" data-move-decision="decline">Decline</button></div>` : ""}
      </li>`).join("")
    : '<li class="empty">No staff moves recommended. A recommendation appears when queues are under pressure and a qualified staff member can move without breaking source coverage.</li>';

  byId("station-grid").innerHTML = state.stations.map((station) => {
    const active = station.in_service.map((task) => taskCard(task, true)).join("");
    const queued = station.queue.map((task) => taskCard(task, false)).join("");
    const content = active + queued || '<li class="empty">No one waiting or in service.</li>';
    const assumption = station.assumption ? `<p class="assumption-note">Assumption: ${escapeText(station.assumption)}</p>` : "";
    const queueStat = stationStat("waiting", station.queue.length, `${station.queue.length} waiting`);
    const capacityStats = station.capacity_type === "tray"
      ? `${stationStat("dropoff", station.in_service.length, `${station.in_service.length} drop-offs`)}${stationStat("tray", `${batch?.items_in_tray || 0}/${batch?.capacity || 30}`, `Tray: ${batch?.items_in_tray || 0} of ${batch?.capacity || 30} specimens`)}`
      : stationStat("busy", `${station.in_service.length}/${station.staff_count}`, state.overtime_mode
        ? `${station.in_service.length} of ${station.staff_count} overtime staff busy`
        : `${station.in_service.length} of ${station.staff_count} staff busy${station.group_available_staff !== null && station.group_available_staff !== undefined ? ` · ${station.group_available_staff} available in shared unit` : ""}`);
    return `<article class="station"><h3>${escapeText(station.name)}<span class="station-count">${queueStat}${capacityStats}</span></h3>${assumption}<ul class="task-list">${content}</ul></article>`;
  }).join("");

  byId("background-grid").innerHTML = (state.background_processing || []).length
    ? state.background_processing.map((task) => taskCard(task, true)).join("")
    : '<li class="empty">No background processing jobs.</li>';

  byId("analyzer-grid").innerHTML = (state.analyzer_machines || []).map((machine) => {
    const active = machine.processing
      ? `Analyzing ${machine.processing}/${machine.capacity} ${machine.unit} · finishes ${machine.finishes_at}`
      : "Idle";
    const collectionStatus = machine.tray_capacity
      ? `Tray: ${machine.tray_items}/${machine.tray_capacity} specimens · `
      : `${machine.collecting}/${machine.capacity} ${escapeText(machine.unit)} collecting · `;
    return `<article class="station"><h3>${escapeText(machine.name)}</h3><p>${collectionStatus}${machine.waiting} waiting in ${machine.batches_waiting} analyzer batch(es) · limit ${machine.capacity}</p><p>${escapeText(active)}</p><p class="small">Batch process time: ${escapeText(machine.process_time)} · no station occupancy</p></article>`;
  }).join("");

  renderTable(byId("visit-table"), ["Visit", "Type", "Ticket", "Current step", "Specimen samples", "Status"],
    state.visits.map((visit) => [visit.visit_id, visit.variant, visit.ticket,
      visit.current_task ? `${visit.current_task.label} (${visit.current_task.status})` : "Awaiting results", visit.specimen_status, visit.status]),
    "No visits yet. Add a walk-in or book a visit to begin.");
  renderTable(byId("booking-table"), ["Booking", "Visit", "Scheduled", "Status"],
    state.bookings.map((booking) => [booking.booking_id, booking.visit_id, booking.scheduled_for, booking.status]),
    "No upcoming bookings.");
}

async function refresh(includeForecast = true) {
  const generation = stateGeneration;
  try {
    const path = includeForecast ? "/api/state" : "/api/state?forecast=0";
    const state = await request(path);
    if (generation === stateGeneration) render(state);
  } catch (error) {
    showMessage(error.message, true);
  }
}

function showMessage(message, isError = false) {
  const notice = byId("notice");
  notice.textContent = message;
  notice.classList.toggle("error", isError);
}

async function action(path, payload, message, options = {}) {
  const generation = stateGeneration;
  const button = options.buttonId ? byId(options.buttonId) : null;
  const originalLabel = button?.textContent;
  if (options.walkInCount) {
    pendingWalkIns += 1;
    byId("add-walkin").disabled = true;
    byId("sample-cohort").disabled = true;
  }
  if (button) {
    button.disabled = true;
    if (options.pendingLabel) button.textContent = options.pendingLabel;
  }
  try {
    const result = await request(path, payload);
    if (generation !== stateGeneration) return;
    const ids = result.visit_ids || (result.visit_id ? [result.visit_id] : []);
    if (result.state) {
      render(result.state);
      showMessage(`${message} ${ids.join(", ")}`.trim());
    } else if (options.walkInCount && ids.length) {
      if (simulationState) {
        simulationState = { ...simulationState, visit_count: simulationState.visit_count + ids.length };
        byId("visit-count").textContent = simulationState.visit_count;
      }
      showMessage(`${message} ${ids.join(", ")}. The running server confirmed these visits; station cards still show its last queue snapshot.`);
    } else {
      showMessage(message);
      if (!playing) await refresh();
    }
  } catch (error) {
    showMessage(error.message, true);
  } finally {
    if (button) {
      button.disabled = false;
      button.textContent = originalLabel;
    }
    if (options.walkInCount) {
      pendingWalkIns = Math.max(0, pendingWalkIns - 1);
      const accepting = simulationState?.accepting_arrivals !== false;
      byId("add-walkin").disabled = !accepting;
      byId("sample-cohort").disabled = !accepting;
    }
  }
}

function setPlaying(next, refreshOnPause = true) {
  playing = next;
  const button = byId("toggle-play");
  const staffedQueueFinished = Boolean(simulationState?.staffed_queue_finished);
  button.disabled = staffedQueueFinished;
  button.textContent = staffedQueueFinished ? "Staffed queue finished" : playing ? "Pause simulation" : "Start simulation";
  button.setAttribute("aria-pressed", String(playing));
  if (!playing && playbackTimer !== null) {
    window.clearTimeout(playbackTimer);
    playbackTimer = null;
  }
  if (playing) playbackTick();
  else if (!legacyClockOnlyApi && refreshOnPause) void refresh(false);
}

function updatePlaybackReadout(speed) {
  const secondsPerMinute = String(Number((1 / speed).toFixed(2)));
  byId("speed-readout").textContent = `${speed}×`;
  byId("playback-interval").textContent = `One simulated minute every ${secondsPerMinute} second${secondsPerMinute === "1" ? "" : "s"}.`;
}

async function playbackTick() {
  if (!playing || tickInProgress) return;
  const generation = stateGeneration;
  tickInProgress = true;
  const tickStartedAt = performance.now();
  try {
    const result = await request("/api/advance", { minutes: 1 });
    if (generation !== stateGeneration) return;
    if (result.state) {
      simulationState = {
        ...simulationState,
        ...result.state,
        queue_finish_estimate: result.state.queue_finish_estimate || simulationState?.queue_finish_estimate,
      };
      renderSimulationClock(simulationState);
      ticksSinceStateRefresh += 1;
      if (ticksSinceStateRefresh >= 10) {
        ticksSinceStateRefresh = 0;
        render(simulationState);
      }
    } else if (result.clock && simulationState) {
      simulationState = { ...simulationState, clock: result.clock };
      renderSimulationClock(simulationState);
      // Older running servers return only the clock. Their full state endpoint
      // may recalculate a costly forecast. Refresh occasionally so the queue
      // cards still reflect station progress without polling on every tick.
      legacyClockOnlyApi = true;
      ticksSinceStateRefresh += 1;
      if (ticksSinceStateRefresh >= 5) {
        ticksSinceStateRefresh = 0;
        await refresh(false);
      }
    } else {
      await refresh();
    }
    if (result.ended) setPlaying(false);
  } catch (error) {
    setPlaying(false);
    showMessage(error.message, true);
  } finally {
    tickInProgress = false;
  }
  if (playing) {
    const speed = Number(byId("playback-speed").value);
    const intervalMs = 1000 / speed;
    const elapsedMs = performance.now() - tickStartedAt;
    playbackTimer = window.setTimeout(playbackTick, Math.max(0, intervalMs - elapsedMs));
  }
}

byId("add-walkin").addEventListener("click", () => action("/api/walk-in", {
  samples_ready: byId("samples-ready").checked,
}, "APE walk-in added:", { buttonId: "add-walkin", pendingLabel: "Adding walk-in…", walkInCount: 1 }));
byId("automatic-arrivals").addEventListener("change", async (event) => {
  const checkbox = event.currentTarget;
  checkbox.disabled = true;
  try {
    const result = await request("/api/arrival-flow", {
      enabled: checkbox.checked,
      samples_ready: byId("samples-ready").checked,
    });
    if (result.state) render(result.state);
    showMessage(checkbox.checked
      ? "Synthetic arrivals enabled. Visitors will arrive during the configured operating hours."
      : "Synthetic arrivals disabled. Existing visits will continue through the workflow.");
  } catch (error) {
    checkbox.checked = !checkbox.checked;
    showMessage(error.message, true);
  } finally {
    checkbox.disabled = false;
  }
});
byId("samples-ready").addEventListener("change", async (event) => {
  try {
    const result = await request("/api/arrival-flow", {
      enabled: Boolean(simulationState?.automatic_arrivals?.enabled),
      samples_ready: event.currentTarget.checked,
    });
    if (result.state) render(result.state);
  } catch (error) {
    event.currentTarget.checked = !event.currentTarget.checked;
    showMessage(error.message, true);
  }
});
byId("book-visit").addEventListener("click", () => action("/api/bookings", {
  minutes_from_now: Number(byId("booking-offset").value),
  samples_ready: byId("samples-ready").checked,
}, "APE booking created."));
byId("toggle-play").addEventListener("click", () => setPlaying(!playing));
byId("auto-approve-staff").addEventListener("change", async (event) => {
  const checkbox = event.currentTarget;
  checkbox.disabled = true;
  try {
    const result = await request("/api/settings", {
      auto_approve_staff_moves: checkbox.checked,
    });
    if (result.state) render(result.state);
    showMessage(checkbox.checked
      ? "Automatic approval enabled. Eligible staff moves will apply as simulated time advances."
      : "Automatic approval disabled. Staff moves require supervisor review.");
  } catch (error) {
    checkbox.checked = !checkbox.checked;
    showMessage(error.message, true);
  } finally {
    checkbox.disabled = false;
  }
});
byId("routing-policy").addEventListener("change", async (event) => {
  const select = event.currentTarget;
  const previous = simulationState?.routing_policy || "queue_aware";
  select.disabled = true;
  try {
    const result = await request("/api/settings", { routing_policy: select.value });
    if (result.state) render(result.state);
    showMessage(select.value === "fifo"
      ? "FIFO baseline selected. Reset before starting a comparison run."
      : "Queue-aware orchestration selected. Reset before starting a comparison run.");
  } catch (error) {
    select.value = previous;
    showMessage(error.message, true);
  } finally {
    select.disabled = false;
  }
});
byId("ai-advisor-enabled").addEventListener("change", async (event) => {
  const checkbox = event.currentTarget;
  checkbox.disabled = true;
  try {
    const result = await request("/api/ai-advisor", { enabled: checkbox.checked });
    if (result.state) render(result.state);
    showMessage(checkbox.checked
      ? "LiteLLM AI task advisor enabled. Model calls run asynchronously; the local scheduler remains the fallback."
      : "LiteLLM AI task advisor disabled. The deterministic queue scheduler remains active.");
  } catch (error) {
    checkbox.checked = !checkbox.checked;
    showMessage(error.message, true);
  } finally {
    checkbox.disabled = false;
  }
});
byId("playback-speed").addEventListener("input", (event) => {
  updatePlaybackReadout(Number(event.currentTarget.value));
});
updatePlaybackReadout(Number(byId("playback-speed").value));
byId("sample-cohort").addEventListener("click", () => action("/api/sample-cohort", {
  samples_ready: byId("samples-ready").checked,
}, "Added five synthetic APE walk-ins:", { buttonId: "sample-cohort", pendingLabel: "Adding 5 walk-ins…", walkInCount: 5 }));
byId("staff-move-list").addEventListener("click", async (event) => {
  const button = event.target.closest("button[data-move-id]");
  if (!button) return;
  button.disabled = true;
  try {
    const result = await request("/api/staff-moves", {
      recommendation_id: button.dataset.moveId,
      decision: button.dataset.moveDecision,
    });
    if (result.state) render(result.state);
    showMessage(result.status === "approved" ? "Staff move approved and applied." : "Staff move declined.");
  } catch (error) {
    button.disabled = false;
    showMessage(error.message, true);
  }
});
byId("reset").addEventListener("click", () => {
  stateGeneration += 1;
  setPlaying(false, false);
  action("/api/reset", {}, "Simulation reset.");
});
byId("window-form").addEventListener("submit", (event) => {
  event.preventDefault();
  const startAt = byId("start-at").value;
  const endDate = byId("end-date").value;
  const opensAt = byId("opens-at").value;
  const closesAt = byId("closes-at").value;
  if (endDate < startAt.slice(0, 10)) {
    showMessage("The end date must be on or after the simulation start date.", true);
    return;
  }
  if (closesAt <= opensAt) {
    showMessage("Closing time must be later than opening time.", true);
    return;
  }
  stateGeneration += 1;
  setPlaying(false, false);
  action("/api/reset", { start_at: startAt, end_date: endDate, opens_at: opensAt, closes_at: closesAt },
    "Simulation window applied and simulation reset.");
});

refresh();
window.setInterval(() => {
  // The light state endpoint is enough for paused UI updates. In particular,
  // avoid repeatedly recomputing the queue-finish forecast on older servers.
  if (!playing && !legacyClockOnlyApi) refresh(false);
}, 1500);

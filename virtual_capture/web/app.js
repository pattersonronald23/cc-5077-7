const $ = (id) => document.getElementById(id);

const els = {
  statePill: $('statePill'),
  deviceSelect: $('deviceSelect'),
  deviceDescription: $('deviceDescription'),
  rhythmSelect: $('rhythmSelect'),
  slowRender: $('slowRender'),
  slowValue: $('slowValue'),
  retentionSelect: $('retentionSelect'),
  weightSelect: $('weightSelect'),
  deviceSlots: $('deviceSlots'),
  releaseLag: $('releaseLag'),
  releaseLagValue: $('releaseLagValue'),
  captureWait: $('captureWait'),
  captureWaitValue: $('captureWaitValue'),
  stopAfterSelect: $('stopAfterSelect'),
  dropBudget: $('dropBudget'),
  startBtn: $('startBtn'),
  stopBtn: $('stopBtn'),
  controlMessage: $('controlMessage'),
  outputDir: $('outputDir'),
  verifyResult: $('verifyResult'),
  canvas: $('previewCanvas'),
  placeholder: $('previewPlaceholder'),
  frameBadge: $('frameBadge'),
  captureTime: $('captureTime'),
  arrivalTime: $('arrivalTime'),
  presentationTime: $('presentationTime'),
  leftBar: $('leftBar'),
  rightBar: $('rightBar'),
  leftLevel: $('leftLevel'),
  rightLevel: $('rightLevel'),
  statsGrid: $('statsGrid'),
  statState: $('statState'),
  statVideo: $('statVideo'),
  statAudio: $('statAudio'),
  statSeqError: $('statSeqError'),
  poolStats: $('poolStats'),
  queueStats: $('queueStats'),
  policyStats: $('policyStats'),
  callbackStatus: $('callbackStatus'),
  anomalyList: $('anomalyList'),
  eventLog: $('eventLog'),
  autoScroll: $('autoScroll'),
  clearLogBtn: $('clearLogBtn'),
};

const ctx = els.canvas.getContext('2d');
let devices = [];
let statusRefreshTimer = null;

function fmtNs(ns) {
  if (ns === null || ns === undefined) return '—';
  return `${(ns / 1_000_000_000).toFixed(6)} s`;
}

function setMessage(text, kind = '') {
  els.controlMessage.textContent = text;
  els.controlMessage.className = `control-message${kind ? ` ${kind}` : ''}`;
}

function addLog(type, message, level = '') {
  const line = document.createElement('div');
  line.className = `log-line ${level}`.trim();

  const time = document.createElement('span');
  time.className = 'log-time';
  const now = new Date();
  time.textContent = now.toLocaleTimeString('zh-CN', { hour12: false }) +
    '.' + String(now.getMilliseconds()).padStart(3, '0');

  const typeNode = document.createElement('span');
  typeNode.className = 'log-type';
  typeNode.textContent = type;

  const messageNode = document.createElement('span');
  messageNode.className = 'log-msg';
  messageNode.textContent = typeof message === 'string' ? message : JSON.stringify(message);

  line.append(time, typeNode, messageNode);
  els.eventLog.appendChild(line);
  while (els.eventLog.children.length > 260) {
    els.eventLog.removeChild(els.eventLog.firstChild);
  }
  if (els.autoScroll.checked) {
    els.eventLog.scrollTop = els.eventLog.scrollHeight;
  }
}

function renderCallbackStatus(status) {
  const dr = status.device_runtime || {};
  const counts = status.counts || {};
  const pools = status.pools || {};
  const videoPool = pools.video || {};
  const copy = pools.video_copy || {};
  const blocked = dr.head_blocked_total ?? 0;
  const tailP95 = dr.callback_tail_p95_ms ?? 0;
  const tailMax = dr.callback_tail_max_ms ?? 0;
  const live = status.state === 'running' || status.state === 'starting';
  els.callbackStatus.className = 'kv-block';
  const lines = [
    `callbacks: video=${counts.video_callbacks ?? 0} audio=${counts.audio_callbacks ?? 0}  order_violations=${dr.callback_order_violations ?? 0}`,
    `head_blocked: total=${blocked}  video=${dr.head_blocked?.video ?? 0} audio=${dr.head_blocked?.audio ?? 0}  max_wait=${(dr.head_wait_max_ms?.video ?? 0).toFixed(2)}ms`,
    `callback tail: p95=${tailP95}ms max=${tailMax}ms`,
    `device blocks: free=${videoPool.free_slots ?? '—'}/${videoPool.slot_count ?? '—'} retained=${videoPool.retained_slots ?? 0} leases=${videoPool.active_leases ?? 0} peak_resident=${videoPool.peak_resident_slots ?? 0}`,
    `lease violations: term=${videoPool.term_violations ?? 0} late_release=${videoPool.late_releases ?? 0}  ownership=${counts.ownership_violations ?? 0}`,
    `detached copy: peak_items=${copy.peak_items ?? 0} resident_items=${copy.resident_items ?? 0} refused=${copy.refused ?? 0}`,
    `skips: preview=${counts.preview_frames_skipped ?? 0}  archive_dropped=${counts.archive_frames_dropped ?? 0}`,
  ];
  const alerting =
    (counts.ownership_violations ?? 0) > 0 || (videoPool.term_violations ?? 0) > 0 ||
    (counts.archive_frames_dropped ?? 0) > 0;
  if (alerting) els.callbackStatus.classList.add('alert');
  els.callbackStatus.textContent = (live ? '' : '[已停止] ') + lines.join('\n');
}

function renderAnomalies(anomalies, status) {
  const items = anomalies.slice(-12);
  els.anomalyList.innerHTML = '';
  if (!items.length) {
    const empty = document.createElement('div');
    empty.className = 'anomaly-empty';
    empty.textContent = (status.state === 'running')
      ? '暂无回调异常：设备块未被占死，队列未丢归档帧。'
      : '等待采集回调状态…';
    els.anomalyList.appendChild(empty);
    return;
  }
  for (const anomaly of items) {
    const node = document.createElement('div');
    node.className = `anomaly-item${anomaly.severity === 'error' ? ' error' : ''}`;
    node.textContent = `[${anomaly.code}] ${anomaly.message}`;
    els.anomalyList.appendChild(node);
  }
}

function updateControls(state) {
  const active = state === 'running' || state === 'starting';
  const busy = active || state === 'stopping';
  els.startBtn.disabled = busy;
  els.stopBtn.disabled = state !== 'running';
  els.deviceSelect.disabled = busy;
  for (const input of document.querySelectorAll('.controls-card select, .controls-card input')) {
    if (input !== els.startBtn && input !== els.stopBtn) input.disabled = busy;
  }
}

function applyStateOnly(state) {
  els.statePill.textContent = String(state || 'idle').toUpperCase();
  els.statePill.className = `pill state-${state || 'idle'}`;
  updateControls(state || 'idle');
}

function applyStatus(status) {
  if (!status) return;
  applyStateOnly(status.state);
  els.statState.textContent = status.state;
  els.statVideo.textContent = status.counts?.video_callbacks ?? 0;
  els.statAudio.textContent = status.counts?.audio_callbacks ?? 0;
  els.statSeqError.textContent = status.counts?.sequence_errors ?? 0;
  els.outputDir.textContent = status.output_dir || '—';

  if (status.last_report) {
    const report = status.last_report;
    const passed = report.checks?.filter((c) => c.ok).length ?? 0;
    const total = report.checks?.length ?? 0;
    const exp = report.experiment || {};
    const anomalies = report.anomalies?.length ?? 0;
    els.verifyResult.textContent = report.ok
      ? `通过 ${passed}/${total}；视频 ${report.counts?.video_recorded ?? 0}，音频 ${report.counts?.audio_recorded ?? 0}；` +
        `头阻塞 ${exp.device?.head_blocked_total ?? 0}，租期越界 ${exp.device_video_pool?.term_violations ?? 0}，` +
        `异常 ${anomalies}（详见 verification.json）`
      : `失败 ${passed}/${total}${report.error ? `：${report.error}` : ''}`;
    els.verifyResult.style.color = report.ok ? 'var(--ok)' : 'var(--bad)';
  }

  if (status.fatal_error && (status.state === 'error' || status.state === 'stopped')) {
    els.controlMessage.textContent =
      `失败已反馈到回调面板：${status.fatal_error}；设备已停止，队列排空且缓冲审计见状态区与 verification.json。`;
    els.controlMessage.className = 'control-message error';
  }

  const videoPool = status.pools?.video;
  const audioPool = status.pools?.audio;
  if (videoPool && audioPool) {
    const openVideo = videoPool.open_leases?.length ?? 0;
    const openAudio = audioPool.open_leases?.length ?? 0;
    els.poolStats.textContent =
      `VIDEO  free ${videoPool.free_slots}/${videoPool.slot_count}  retained ${videoPool.retained_slots}  leases ${videoPool.active_leases} (open ${openVideo})\n` +
      `        checkouts ${videoPool.checkouts}  recycles ${videoPool.recycles}  acquired/released ${videoPool.leases_acquired}/${videoPool.leases_released}  exhausted ${videoPool.exhausted}\n` +
      `AUDIO  free ${audioPool.free_slots}/${audioPool.slot_count}  retained ${audioPool.retained_slots}  leases ${audioPool.active_leases} (open ${openAudio})\n` +
      `        checkouts ${audioPool.checkouts}  recycles ${audioPool.recycles}  acquired/released ${audioPool.leases_acquired}/${audioPool.leases_released}  exhausted ${audioPool.exhausted}`;
  }

  if (Array.isArray(status.queues)) {
    els.queueStats.textContent = status.queues
      .map((q) => `${q.name.padEnd(14, ' ')} depth ${String(q.depth).padStart(2)}/${q.maxsize}  accepted ${q.accepted}  dropOldest ${q.dropped_oldest}  rejected ${q.rejected_full}`)
      .join('\n');
  }

  if (status.policy && status.workers) {
    const budget = status.policy.preview_drop_budget || {};
    const workerLines = Object.entries(status.workers).map(([name, w]) =>
      `${name.padEnd(14, ' ')} alive=${w.alive} processed=${w.processed} errors=${w.errors}${w.last_error ? ` last=${w.last_error}` : ''}`
    );
    els.policyStats.textContent =
      `mode: weight=${status.config?.weight_mode ?? '—'} retention=${status.config?.retention_mode ?? '—'}\n` +
      `retention decisions: lease=${status.policy.lease_decisions} copy=${status.policy.copy_decisions} skip=${status.policy.skip_decisions ?? 0}\n` +
      `archive order protected: ${status.policy.archive_order_protected ?? 0}  preview skips: ${status.policy.preview_skips ?? 0}\n` +
      `preview budget: tokens=${budget.tokens} consumed=${budget.consumed} refused=${budget.refused}\n` +
      workerLines.join('\n');
  }

  renderCallbackStatus(status);
  renderAnomalies(status.anomalies || [], status);

  if (status.latest_preview) {
    const latest = status.latest_preview;
    els.frameBadge.textContent = `FRAME #${latest.seq} · ${latest.width}×${latest.height} · ${latest.retention.toUpperCase()}`;
    els.captureTime.textContent = fmtNs(latest.captured_ns);
    els.arrivalTime.textContent = fmtNs(latest.arrived_ns);
    els.presentationTime.textContent = fmtNs(latest.presentation_ns);
  }
}

async function refreshStatus() {
  try {
    const response = await fetch('/api/status', { cache: 'no-store' });
    applyStatus(await response.json());
  } catch (error) {
    addLog('panel', `status refresh failed: ${error.message}`, 'warn');
  }
}

async function loadDevices() {
  const response = await fetch('/api/devices', { cache: 'no-store' });
  const data = await response.json();
  devices = data.devices || [];
  els.deviceSelect.innerHTML = '';
  for (const device of devices) {
    const option = document.createElement('option');
    option.value = device.device_id;
    option.textContent = device.display_name;
    els.deviceSelect.appendChild(option);
  }
  const preferred = devices.find((d) => d.device_id === 'label-320') || devices[0];
  if (preferred) els.deviceSelect.value = preferred.device_id;
  updateDeviceDescription();
}

function updateDeviceDescription() {
  const device = devices.find((d) => d.device_id === els.deviceSelect.value);
  if (!device) return;
  els.deviceDescription.textContent =
    `${device.description}；${device.width}×${device.height} RGB24 @${device.video_fps}fps，` +
    `音频 ${device.audio_rate}Hz / ${device.audio_channels}ch / ${device.audio_block_ms}ms 块。`;
  if (els.canvas.width !== device.width || els.canvas.height !== device.height) {
    els.canvas.width = device.width;
    els.canvas.height = device.height;
    ctx.clearRect(0, 0, device.width, device.height);
  }
}

function drawFrame(frame) {
  if (els.canvas.width !== frame.width || els.canvas.height !== frame.height) {
    els.canvas.width = frame.width;
    els.canvas.height = frame.height;
  }
  const binary = atob(frame.pixels_b64);
  const rgba = new Uint8ClampedArray(frame.width * frame.height * 4);
  for (let i = 0, j = 0; i + 2 < binary.length; i += 3, j += 4) {
    rgba[j] = binary.charCodeAt(i);
    rgba[j + 1] = binary.charCodeAt(i + 1);
    rgba[j + 2] = binary.charCodeAt(i + 2);
    rgba[j + 3] = 255;
  }
  ctx.putImageData(new ImageData(rgba, frame.width, frame.height), 0, 0);
  els.placeholder.classList.add('hidden');
  els.frameBadge.textContent = `FRAME #${frame.seq} · ${frame.width}×${frame.height} · ${frame.retention.toUpperCase()}`;
  els.captureTime.textContent = fmtNs(frame.captured_ns);
  els.arrivalTime.textContent = fmtNs(frame.arrived_ns);
  els.presentationTime.textContent = fmtNs(frame.presentation_ns);
}

function updateAudioMeter(payload) {
  const analysis = payload.analysis || {};
  const left = Number(analysis.channel_0_rms || 0);
  const right = Number(analysis.channel_1_rms || 0);
  els.leftBar.style.width = `${Math.min(100, left / 60)}%`;
  els.rightBar.style.width = `${Math.min(100, right / 60)}%`;
  els.leftLevel.textContent = `RMS ${Math.round(left)} · L440 ${Math.round(analysis.left_440_power || 0)}`;
  els.rightLevel.textContent = `RMS ${Math.round(right)} · R880 ${Math.round(analysis.right_880_power || 0)}`;
}

function renderCallbackLog(record) {
  const decisions = (record.decisions || [])
    .map((d) => `${d.consumer}:${d.action}/${d.retention}${d.dropped_seq ? `->drop#${d.dropped_seq}` : ''}`)
    .join(' | ');
  const message =
    `#${String(record.seq).padStart(6, '0')} buf=${record.buffer_id} gen=${record.generation} ` +
    `${record.size}B crc=${Number(record.checksum).toString(16).padStart(8, '0')} ` +
    `cap=${record.captured_ns} arr=${record.arrived_ns} :: ${decisions}`;
  const level = record.sequence_ok === false ? 'error' : (decisions.includes('dropped') ? 'warn' : '');
  addLog('callback:' + record.stream, message, level);
}

function connectEvents() {
  const source = new EventSource('/api/events');
  source.addEventListener('state', (event) => {
    const envelope = JSON.parse(event.data);
    const payload = envelope.payload || {};
    applyStateOnly(payload.state);
    addLog('state', `${payload.state}${payload.error ? ` · ${payload.error}` : ''}`,
      payload.state === 'error' ? 'error' : payload.state === 'running' ? 'ok' : '');
    refreshStatus();
  });
  source.addEventListener('callback', (event) => {
    const envelope = JSON.parse(event.data);
    renderCallbackLog(envelope.payload || {});
  });
  source.addEventListener('preview_frame', (event) => {
    const envelope = JSON.parse(event.data);
    drawFrame(envelope.payload || {});
  });
  source.addEventListener('audio_level', (event) => {
    const envelope = JSON.parse(event.data);
    updateAudioMeter(envelope.payload || {});
  });
  source.addEventListener('stats', (event) => {
    try {
      const envelope = JSON.parse(event.data);
      applyStatus(envelope.payload || {});
    } catch (_) { /* ignore transient partial */ }
  });
  source.addEventListener('anomaly', (event) => {
    const envelope = JSON.parse(event.data);
    const payload = envelope.payload || {};
    const level = payload.severity === 'error' ? 'error' : 'warn';
    addLog('anomaly', `[${payload.code}] ${payload.message}`, level);
    refreshStatus();
  });
  source.addEventListener('sequence_gap', (event) => {
    const envelope = JSON.parse(event.data);
    addLog('sequence_gap', JSON.stringify(envelope.payload || {}), 'warn');
  });
  for (const type of ['capture_failed', 'worker_failed', 'sequence_error', 'control_failed', 'stop_failed']) {
    source.addEventListener(type, (event) => {
      const envelope = JSON.parse(event.data);
      const payload = envelope.payload || {};
      addLog(type, JSON.stringify(payload), 'error');
      if (['capture_failed', 'worker_failed', 'control_failed', 'stop_failed'].includes(type)) {
        setMessage(`回调内核失败反馈：${payload.error || JSON.stringify(payload)}`, 'error');
      }
      refreshStatus();
    });
  }
  source.onerror = () => {
    els.statePill.textContent = 'SSE RETRY';
    els.statePill.className = 'pill state-starting';
  };
}

els.slowRender.addEventListener('input', () => {
  els.slowValue.textContent = `${els.slowRender.value} ms`;
});
els.releaseLag.addEventListener('input', () => {
  els.releaseLagValue.textContent = `${els.releaseLag.value} ms`;
});
els.captureWait.addEventListener('input', () => {
  els.captureWaitValue.textContent = `${els.captureWait.value} ms`;
});
els.deviceSelect.addEventListener('change', updateDeviceDescription);
els.clearLogBtn.addEventListener('click', () => { els.eventLog.innerHTML = ''; });

els.startBtn.addEventListener('click', async () => {
  const payload = {
    device_id: els.deviceSelect.value,
    rhythm: els.rhythmSelect.value,
    slow_render_ms: Number(els.slowRender.value),
    weight_mode: els.weightSelect.value,
    retention_mode: els.retentionSelect.value,
    consumer_release_lag_ms: Number(els.releaseLag.value),
    capture_wait_ms: Number(els.captureWait.value),
    stop_after_video: Number(els.stopAfterSelect.value),
    drop_budget_per_second: Number(els.dropBudget.value),
  };
  const slots = Number(els.deviceSlots.value);
  if (slots > 0) payload.device_slots = slots;
  setMessage('正在启动内核：创建输出文件、工作队列、设备回调线程和广播总线…');
  els.startBtn.disabled = true;
  els.stopBtn.disabled = true;
  els.verifyResult.textContent = '尚未停止核验';
  els.verifyResult.style.color = '';
  try {
    const response = await fetch('/api/start', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    const data = await response.json();
    if (!response.ok || !data.ok) throw new Error(data.error || `HTTP ${response.status}`);
    setMessage(`采集回调已启动：真实帧正通过 SSE 进入预览，同时写入 ${data.status.output_dir}`, 'ok');
    addLog('control', `start ${payload.device_id} / ${payload.rhythm} / weight=${payload.weight_mode} / slow=${payload.slow_render_ms}ms / slots=${payload.device_slots ?? 'default'}`, 'ok');
    applyStatus(data.status);
  } catch (error) {
    setMessage(`启动失败，失败已反馈到回调信号面板：${error.message}`, 'error');
    addLog('control_failed', error.message, 'error');
    refreshStatus();
  }
});

els.stopBtn.addEventListener('click', async () => {
  setMessage('正在停止设备线程，排空预览/录制队列并释放 BufferLease…');
  els.stopBtn.disabled = true;
  try {
    const response = await fetch('/api/stop', { method: 'POST' });
    const data = await response.json();
    if (!response.ok || !data.ok) throw new Error(data.error || `HTTP ${response.status}`);
    const report = data.report;
    if (report && report.ok) {
      setMessage(
        `停止并核验通过：视频回调 ${report.counts.video_callbacks}、录制 ${report.counts.video_recorded}；` +
        `音频 ${report.counts.audio_callbacks}/${report.counts.audio_recorded}；停止后开放租约 ${report.audit?.no_open_leases ? 0 : '?'}。`,
        'ok'
      );
      addLog('control', `stop verified ok=${report.ok} output=${report.output_dir}`, 'ok');
    } else {
      setMessage(`停止完成但核验未通过：${report?.error || '见 verification.json'}`, 'error');
      addLog('control_failed', `stop verification failed: ${JSON.stringify(report?.checks || report)}`, 'error');
    }
    applyStatus(data.status);
  } catch (error) {
    setMessage(`停止失败：${error.message}`, 'error');
    addLog('stop_failed', error.message, 'error');
    refreshStatus();
  }
});

loadDevices()
  .then(refreshStatus)
  .then(connectEvents)
  .catch((error) => addLog('panel', `initialization failed: ${error.message}`, 'error'));
statusRefreshTimer = setInterval(refreshStatus, 1000);

(() => {
  const MAX_ROWS = 200;
  const CHART_WINDOW = 30;

  const state = {
    abortController: null,
    simTimer: null,
    simulating: false,
    streamId: null,
    sseState: 'IDLE',
    execMode: 'sync',
    deliveryMode: 'buffered',
    events: [],
    logs: [],
    filter: 'all',
    query: '',
    heartbeats: 0,
    startedAt: null,
    elapsedTimer: null,
    bucketCounts: new Array(CHART_WINDOW).fill(0),
    currentSecondEvents: 0,
    rateTimer: null,
    peakRate: 0
  };

  const el = (id) => document.getElementById(id);

  // Theme initialization
  const applyTheme = (dark) => {
    document.documentElement.classList.toggle('dark', dark);
    el('icon-moon').classList.toggle('hidden', dark);
    el('icon-sun').classList.toggle('hidden', !dark);
    localStorage.setItem('sse-theme', dark ? 'dark' : 'light');
  };
  const savedTheme = localStorage.getItem('sse-theme');
  applyTheme(savedTheme ? savedTheme === 'dark' : window.matchMedia('(prefers-color-scheme: dark)').matches);
  el('theme-toggle').addEventListener('click', () => applyTheme(!document.documentElement.classList.contains('dark')));

  // Sidebar collapse & mobile drawer
  const sidebar = el('sidebar');
  const mobileBackdrop = el('mobile-backdrop');
  el('sidebar-toggle').addEventListener('click', () => {
    if (window.innerWidth > 768) sidebar.classList.toggle('collapsed');
  });
  el('mobile-menu-btn').addEventListener('click', () => {
    sidebar.classList.add('mobile-open');
    mobileBackdrop.classList.remove('hidden');
  });
  mobileBackdrop.addEventListener('click', () => {
    sidebar.classList.remove('mobile-open');
    mobileBackdrop.classList.add('hidden');
  });

  // Tabs
  document.querySelectorAll('.nav-item').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.nav-item').forEach((n) => n.classList.remove('active'));
      document.querySelectorAll('.tab-panel').forEach((p) => p.classList.add('hidden'));
      btn.classList.add('active');
      el(`tab-${btn.dataset.tab}`).classList.remove('hidden');
      if (btn.dataset.tab === 'config') loadConfig();
      sidebar.classList.remove('mobile-open');
      mobileBackdrop.classList.add('hidden');
    });
  });

  // Filter tabs & search
  document.querySelectorAll('.filter-tab').forEach((tab) => {
    tab.addEventListener('click', () => {
      document.querySelectorAll('.filter-tab').forEach((t) => t.classList.remove('active'));
      tab.classList.add('active');
      state.filter = tab.dataset.filter;
      renderTable();
    });
  });
  el('search-input').addEventListener('input', (e) => {
    state.query = e.target.value.toLowerCase();
    renderTable();
  });

  // Controls
  el('btn-connect').addEventListener('click', connectLive);
  el('btn-start').addEventListener('click', () => sendControl('start'));
  el('btn-pause').addEventListener('click', () => sendControl('pause'));
  el('btn-resume').addEventListener('click', () => sendControl('resume'));
  el('btn-end').addEventListener('click', endStream);
  el('btn-clear').addEventListener('click', clearFeed);
  el('btn-clear-logs').addEventListener('click', () => { state.logs = []; renderLogs(); });
  el('btn-refresh-config').addEventListener('click', loadConfig);
  el('simulate-btn').addEventListener('click', toggleSimulation);

  // Modal
  el('modal-close').addEventListener('click', closeModal);
  el('detail-modal').addEventListener('click', (e) => {
    if (e.target === el('detail-modal')) closeModal();
  });
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') closeModal(); });

  function showAlert(msg, kind = 'success') {
    const banner = el('alert-banner');
    banner.textContent = msg;
    banner.className = `alert ${kind}`;
    banner.classList.remove('hidden');
  }
  function hideAlert() { el('alert-banner').classList.add('hidden'); }

  function addLog(stage, message) {
    state.logs.unshift({ time: new Date().toLocaleTimeString(), stage, message });
    if (state.logs.length > 250) state.logs.pop();
    renderLogs();
  }

  function renderLogs() {
    el('log-count-badge').textContent = state.logs.length;
    const container = el('log-list');
    if (state.logs.length === 0) {
      container.innerHTML = '<div class="empty-cell">No lifecycle events recorded yet.</div>';
      return;
    }
    container.innerHTML = state.logs.map((entry) => {
      const badgeCls = entry.stage === 'ERROR' ? 'badge-danger'
        : entry.stage === 'PAUSED' ? 'badge-warning'
        : entry.stage === 'OPENED' || entry.stage === 'RESUMED' ? 'badge-success'
        : 'badge-secondary';
      return `<div class="log-row"><span class="mono" style="color:var(--muted-foreground)">${entry.time}</span><span class="badge ${badgeCls} micro">${escapeHtml(entry.stage)}</span><span>${escapeHtml(entry.message)}</span></div>`;
    }).join('');
  }

  function updateStatusUI() {
    const s = state.sseState;
    el('kpi-state').textContent = s;
    el('top-state-pill').textContent = s;
    el('top-state-pill').className = 'badge ' + (
      s === 'RUNNING' ? 'badge-success'
      : s === 'PAUSED' ? 'badge-warning'
      : s === 'FAILED' ? 'badge-danger'
      : 'badge-secondary'
    );
    el('status-dot').className = 'status-dot ' + (
      s === 'RUNNING' ? 'running' : s === 'PAUSED' ? 'paused' : s === 'FAILED' ? 'error' : 'idle'
    );
    el('sidebar-stream-id').textContent = state.streamId ? state.streamId.slice(0, 12) + '…' : 'no active stream';
    el('kpi-stream-id').textContent = `streamId: ${state.streamId || '—'}`;
    el('kpi-mode').textContent = state.execMode.toUpperCase();
    el('kpi-delivery-badge').textContent = state.deliveryMode.toUpperCase();
    el('kpi-queue').textContent = `queueCapacity: ${state.deliveryMode === 'strict' ? 1 : 256}`;

    const active = s === 'READY' || s === 'RUNNING' || s === 'PAUSED';
    el('btn-connect').disabled = active;
    el('btn-start').disabled = s !== 'READY';
    el('btn-pause').disabled = s !== 'RUNNING';
    el('btn-resume').disabled = s !== 'PAUSED';
    el('btn-end').disabled = !active;
    el('kpi-active-badge').textContent = `${active ? 1 : 0} active`;
  }

  function startTimers() {
    stopTimers();
    state.startedAt = Date.now();
    state.elapsedTimer = setInterval(() => {
      const secs = Math.floor((Date.now() - state.startedAt) / 1000);
      const mm = String(Math.floor(secs / 60)).padStart(2, '0');
      const ss = String(secs % 60).padStart(2, '0');
      el('kpi-elapsed').textContent = `${mm}:${ss}`;
    }, 1000);
    state.rateTimer = setInterval(() => {
      state.bucketCounts.shift();
      state.bucketCounts.push(state.currentSecondEvents);
      el('kpi-rate-badge').textContent = `${state.currentSecondEvents}/s`;
      if (state.currentSecondEvents > state.peakRate) state.peakRate = state.currentSecondEvents;
      el('chart-peak').textContent = `peak ${state.peakRate}/s`;
      state.currentSecondEvents = 0;
      renderChart();
    }, 1000);
  }

  function stopTimers() {
    if (state.elapsedTimer) clearInterval(state.elapsedTimer);
    if (state.rateTimer) clearInterval(state.rateTimer);
    state.elapsedTimer = null;
    state.rateTimer = null;
  }

  function renderChart() {
    const max = Math.max(4, ...state.bucketCounts);
    const step = 600 / (CHART_WINDOW - 1);
    const pts = state.bucketCounts.map((v, i) => {
      const x = (i * step).toFixed(1);
      const y = (96 - (v / max) * 86).toFixed(1);
      return `${x},${y}`;
    });
    el('chart-line').setAttribute('d', `M${pts.join(' L')}`);
    el('chart-area').setAttribute('d', `M0,100 L${pts.join(' L')} L600,100 Z`);
  }

  async function connectLive() {
    stopSimulation();
    hideAlert();
    const wiki = el('wiki-select').value;
    state.execMode = el('exec-mode').value;
    state.deliveryMode = el('delivery-mode').value;
    const autoStart = el('auto-start-toggle').checked;
    const url = state.execMode === 'async'
      ? `/api/streams/wikipedia/async?wiki=${encodeURIComponent(wiki)}&mode=${state.deliveryMode}&autoStart=${autoStart}`
      : `/api/streams/wikipedia/sync?wiki=${encodeURIComponent(wiki)}&mode=${state.deliveryMode}`;

    state.abortController = new AbortController();
    addLog('CONNECT', `Opening ${state.execMode.toUpperCase()} stream (${state.deliveryMode.toUpperCase()}) for ${wiki}`);

    try {
      const response = await fetch(url, { signal: state.abortController.signal, headers: { Accept: 'text/event-stream' } });
      if (!response.ok) {
        throw new Error(`HTTP ${response.status} ${response.statusText}`);
      }
      state.streamId = response.headers.get('X-Stream-Id');
      state.sseState = (state.execMode === 'async' && !autoStart) ? 'READY' : 'RUNNING';
      updateStatusUI();
      startTimers();
      addLog('OPENED', `Connected streamId=${state.streamId} mode=${response.headers.get('X-Sse-Mode')} queue=${response.headers.get('X-Sse-Queue-Capacity')}`);
      showAlert(`Connected to ${wiki} (${state.execMode.toUpperCase()} / ${state.deliveryMode.toUpperCase()})`, 'success');
      await readSseStream(response.body);
    } catch (err) {
      if (err.name !== 'AbortError') {
        state.sseState = 'FAILED';
        updateStatusUI();
        stopTimers();
        addLog('ERROR', err.message || 'Stream connection failed');
        showAlert(`Connection failed: ${err.message}. You can click "Simulate Feed" to preview the UI offline.`, 'error');
      }
    }
  }

  async function readSseStream(body) {
    if (!body) return;
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const frames = buffer.split('\n\n');
      buffer = frames.pop() || '';
      for (const frame of frames) {
        handleFrame(frame);
      }
    }
    if (state.sseState === 'RUNNING' || state.sseState === 'PAUSED') {
      state.sseState = 'CLOSED';
      updateStatusUI();
      stopTimers();
      addLog('CLOSED', 'Upstream stream closed');
    }
  }

  function handleFrame(frame) {
    const lines = frame.split('\n');
    let eventName = 'message';
    const dataLines = [];
    for (const line of lines) {
      if (line.startsWith(':')) {
        state.heartbeats += 1;
        el('kpi-hb-badge').textContent = `${state.heartbeats} hb`;
        addLog('HEARTBEAT', `Keep-alive comment (${line.slice(1).trim() || 'hb'})`);
        return;
      }
      if (line.startsWith('event:')) eventName = line.slice(6).trim();
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
    }
    const payload = dataLines.join('\n');
    if (eventName === 'done') {
      state.sseState = 'CLOSED';
      updateStatusUI();
      stopTimers();
      addLog('CLOSED', 'Received terminal done event');
    } else if (eventName === 'stream-error') {
      state.sseState = 'FAILED';
      updateStatusUI();
      stopTimers();
      addLog('ERROR', payload || 'Stream failed');
      showAlert(`Stream error: ${payload || 'stream failed'}`, 'error');
    } else if (eventName === 'edit' && payload) {
      try {
        pushEvent(JSON.parse(payload));
      } catch (_) {
        addLog('ERROR', 'Malformed JSON event payload');
      }
    }
  }

  async function sendControl(action) {
    if (state.simulating) {
      if (action === 'pause') { state.sseState = 'PAUSED'; addLog('PAUSED', 'Simulated stream paused'); }
      if (action === 'resume' || action === 'start') { state.sseState = 'RUNNING'; addLog('RESUMED', 'Simulated stream resumed'); }
      updateStatusUI();
      return;
    }
    if (!state.streamId) return;
    try {
      const res = await fetch(`/api/streams/${encodeURIComponent(state.streamId)}/${action}`, { method: 'POST' });
      const data = await res.json();
      if (data.state) state.sseState = data.state;
      updateStatusUI();
      addLog(action.toUpperCase(), `success=${data.success} state=${data.state ?? 'CLOSED'} active=${data.activeStreams}`);
    } catch (err) {
      showAlert(`Failed to ${action}: ${err.message}`, 'error');
    }
  }

  async function endStream() {
    if (state.simulating) {
      stopSimulation();
      state.sseState = 'CLOSED';
      updateStatusUI();
      addLog('CLOSED', 'Simulated stream ended');
      return;
    }
    await sendControl('end');
    if (state.abortController) {
      state.abortController.abort();
      state.abortController = null;
    }
    state.sseState = 'CLOSED';
    updateStatusUI();
    stopTimers();
  }

  function pushEvent(evt) {
    state.events.unshift(evt);
    if (state.events.length > MAX_ROWS) state.events.pop();
    state.currentSecondEvents += 1;
    updateKpis();
    renderTable();
  }

  function updateKpis() {
    const total = state.events.length;
    const edits = state.events.filter((e) => e.type === 'edit').length;
    const news = state.events.filter((e) => e.type === 'new').length;
    const bots = state.events.filter((e) => e.bot).length;
    el('kpi-count').textContent = total;
    el('kpi-breakdown').textContent = `${edits} edits · ${news} new · ${bots} bots`;
  }

  function filteredEvents() {
    return state.events.filter((e) => {
      if (state.filter === 'edit' && e.type !== 'edit') return false;
      if (state.filter === 'new' && e.type !== 'new') return false;
      if (state.filter === 'bot' && !e.bot) return false;
      if (state.filter === 'human' && e.bot) return false;
      if (state.query) {
        const hay = `${e.title} ${e.user} ${e.comment}`.toLowerCase();
        if (!hay.includes(state.query)) return false;
      }
      return true;
    });
  }

  function renderTable() {
    const rows = filteredEvents();
    const tbody = el('events-tbody');
    el('table-summary').textContent = `Showing ${rows.length} of ${state.events.length} events`;
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="7" class="empty-cell">No matching events.</td></tr>';
      return;
    }
    tbody.innerHTML = rows.map((e, idx) => {
      const delta = (e.newLength ?? 0) - (e.oldLength ?? 0);
      const deltaStr = delta >= 0 ? `+${delta}` : `${delta}`;
      const deltaCls = delta >= 0 ? 'delta-pos' : 'delta-neg';
      const typeCls = e.type === 'new' ? 'badge-info' : 'badge-success';
      const time = e.timestamp ? new Date(e.timestamp).toLocaleTimeString() : '—';
      return `<tr data-idx="${idx}">
        <td><span class="badge ${typeCls} micro">${escapeHtml(e.type)}</span>${e.bot ? ' <span class="badge badge-warning micro">bot</span>' : ''}</td>
        <td class="title-cell">${escapeHtml(e.title)}</td>
        <td class="mono">${escapeHtml(e.wiki)}</td>
        <td>${escapeHtml(e.user)}</td>
        <td class="mono ${deltaCls}">${deltaStr}</td>
        <td class="comment-cell">${escapeHtml(e.comment || '—')}</td>
        <td class="mono" style="color:var(--muted-foreground)">${time}</td>
      </tr>`;
    }).join('');
    tbody.querySelectorAll('tr[data-idx]').forEach((tr) => {
      tr.addEventListener('click', () => openModal(rows[Number(tr.dataset.idx)]));
    });
  }

  function openModal(evt) {
    el('modal-title').textContent = evt.title || 'Event Details';
    el('modal-sub').textContent = `id=${evt.id} · ${evt.wiki} · ${evt.type}`;
    el('modal-body').innerHTML = [
      ['User', evt.user],
      ['Bot Account', String(evt.bot)],
      ['Minor Edit', String(evt.minor)],
      ['Bytes', `${evt.oldLength} → ${evt.newLength} (${evt.newLength - evt.oldLength >= 0 ? '+' : ''}${evt.newLength - evt.oldLength})`],
      ['Timestamp', evt.timestamp],
      ['Comment', evt.comment || '—'],
      ['URL', evt.titleUrl || '—']
    ].map(([k, v]) => `<div class="kv-row"><span class="kv-key">${escapeHtml(k)}</span><span class="kv-val">${escapeHtml(String(v))}</span></div>`).join('');
    el('detail-modal').classList.remove('hidden');
  }
  function closeModal() { el('detail-modal').classList.add('hidden'); }

  function clearFeed() {
    state.events = [];
    state.heartbeats = 0;
    state.peakRate = 0;
    state.bucketCounts = new Array(CHART_WINDOW).fill(0);
    el('kpi-hb-badge').textContent = '0 hb';
    el('chart-peak').textContent = 'peak 0/s';
    updateKpis();
    renderTable();
    renderChart();
  }

  async function loadConfig() {
    try {
      const res = await fetch('/api/streams/active');
      const data = await res.json();
      el('config-kv-list').innerHTML = Object.entries(data)
        .map(([k, v]) => `<div class="kv-row"><span class="kv-key">${escapeHtml(k)}</span><span class="kv-val">${escapeHtml(String(v))}</span></div>`)
        .join('');
    } catch (_) {
      el('config-kv-list').innerHTML = '<div class="empty-cell">Start the Spring Boot example server to load live SDK configuration.</div>';
    }
  }

  // Offline UI preview simulator
  const sampleTitles = ['Java (programming language)', 'Virtual thread', 'Server-sent events', 'Spring Framework', 'Reactive Streams', 'Wikipedia:Sandbox'];
  const sampleUsers = ['WikiBot', 'AliceDev', 'BobEditor', 'CommonsHelper', 'ClueBot NG'];
  function toggleSimulation() {
    if (state.simulating) {
      stopSimulation();
      state.sseState = 'CLOSED';
      updateStatusUI();
      addLog('CLOSED', 'Stopped local simulation');
      return;
    }
    state.simulating = true;
    state.streamId = 'sim-' + Math.random().toString(36).slice(2, 10);
    state.execMode = el('exec-mode').value;
    state.deliveryMode = el('delivery-mode').value;
    state.sseState = 'RUNNING';
    el('simulate-btn').textContent = 'Stop Simulation';
    updateStatusUI();
    startTimers();
    showAlert('Running local simulation feed to preview all UI features.', 'warning');
    addLog('OPENED', `Started simulated ${state.execMode.toUpperCase()} stream`);
    state.simTimer = setInterval(() => {
      if (state.sseState !== 'RUNNING') return;
      const oldLen = 1000 + Math.floor(Math.random() * 5000);
      const delta = Math.floor(Math.random() * 600) - 200;
      const user = sampleUsers[Math.floor(Math.random() * sampleUsers.length)];
      pushEvent({
        id: String(Date.now()),
        wiki: el('wiki-select').value,
        type: Math.random() > 0.25 ? 'edit' : 'new',
        title: sampleTitles[Math.floor(Math.random() * sampleTitles.length)],
        user,
        bot: user.toLowerCase().includes('bot') || user.toLowerCase().includes('helper'),
        minor: Math.random() > 0.6,
        comment: 'Updated section references and formatting',
        oldLength: oldLen,
        newLength: Math.max(0, oldLen + delta),
        titleUrl: 'https://en.wikipedia.org/wiki/Server-sent_events',
        timestamp: new Date().toISOString()
      });
    }, 650);
  }
  function stopSimulation() {
    state.simulating = false;
    el('simulate-btn').textContent = 'Simulate Feed';
    if (state.simTimer) clearInterval(state.simTimer);
    state.simTimer = null;
    stopTimers();
  }

  function escapeHtml(str) {
    return String(str).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  }

  updateStatusUI();
  renderChart();
})();

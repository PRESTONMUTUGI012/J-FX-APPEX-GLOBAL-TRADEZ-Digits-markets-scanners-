const WS_BASE = 'wss://ws.derivws.com/websockets/v3?app_id=';
const PRIORITY_SYMBOLS = ['R_75', 'R_100', '1HZ100V', '1HZ75V', 'R_50', 'JD50'];
const FALLBACK_SYMBOLS = [
    { symbol: 'R_75',     display_name: 'Volatility 75 Index',       pip: 4 },
    { symbol: 'R_100',    display_name: 'Volatility 100 Index',      pip: 2 },
    { symbol: '1HZ100V',  display_name: 'Volatility 100 (1s) Index', pip: 2 },
    { symbol: '1HZ75V',   display_name: 'Volatility 75 (1s) Index',  pip: 2 },
    { symbol: 'R_50',     display_name: 'Volatility 50 Index',       pip: 4 },
    { symbol: 'JD50',     display_name: 'Jump 50 Index',             pip: 2 },
    { symbol: '1HZ10V',   display_name: 'Volatility 10 (1s) Index',  pip: 2 },
    { symbol: '1HZ25V',   display_name: 'Volatility 25 (1s) Index',  pip: 2 },
    { symbol: '1HZ50V',   display_name: 'Volatility 50 (1s) Index',  pip: 2 },
    { symbol: '1HZ150V',  display_name: 'Volatility 150 (1s) Index', pip: 2 },
    { symbol: '1HZ250V',  display_name: 'Volatility 250 (1s) Index', pip: 2 },
    { symbol: 'R_10',     display_name: 'Volatility 10 Index',       pip: 3 },
    { symbol: 'R_25',     display_name: 'Volatility 25 Index',       pip: 3 },
    { symbol: 'JD10',     display_name: 'Jump 10 Index',             pip: 2 },
    { symbol: 'JD25',     display_name: 'Jump 25 Index',             pip: 2 },
    { symbol: 'JD75',     display_name: 'Jump 75 Index',             pip: 2 },
    { symbol: 'JD100',    display_name: 'Jump 100 Index',            pip: 2 }
];
const TARGET_SET = new Set(FALLBACK_SYMBOLS.map(x => x.symbol));

const state = {
    ws: null,
    wsSessionId: 0,
    manualClose: false,
    reconnectAttempt: 0,
    reconnectTimer: null,
    pingTimer: null,
    queueTimer: null,
    subQueue: [],
    activeSymbol: 'R_75',
    markets: new Map(),
    voiceEnabled: true,
    cooldowns: new Map(),
    confirmStreak: new Map(),
    latestCommand: null,
    splashTimer: null,
    splashElapsed: 0
};

const watchdog = new WatchdogEngine((symbol, detail) => {
    const banner = document.getElementById('update-alert-banner');
    if (banner) {
        banner.style.display = 'block';
        banner.textContent = `DERIV UPDATE / SPEC ALERT on ${symbol}: ${detail}. Verify scanner thresholds & pip decimals.`;
    }
    pushLog(`WATCHDOG [${symbol}]: ${detail}`, 'watchdog');
    playChime(true);
});

function classifyGroup(symbol) {
    if (symbol.startsWith('1HZ')) return '1hz';
    if (symbol.startsWith('JD')) return 'jump';
    return 'std';
}

function extractDigit(quote, pipSize) {
    const n = Number(quote);
    if (!Number.isFinite(n)) return 0;
    const str = n.toFixed(Math.max(0, pipSize));
    const ch = str.slice(-1);
    return /\d/.test(ch) ? Number(ch) : 0;
}

function bodyToRange(candle) {
    if (!candle) return 0;
    const range = Number(candle.high) - Number(candle.low);
    if (!range || range <= 0) return 0;
    return Math.abs(Number(candle.close) - Number(candle.open)) / range;
}

function stopTimers() {
    if (state.reconnectTimer) { clearTimeout(state.reconnectTimer); state.reconnectTimer = null; }
    if (state.pingTimer) { clearInterval(state.pingTimer); state.pingTimer = null; }
    if (state.queueTimer) { clearTimeout(state.queueTimer); state.queueTimer = null; }
    state.subQueue = [];
}

function reconnectDeriv() {
    stopTimers();
    state.manualClose = true;
    if (state.ws) {
        try { state.ws.close(1000, 'Manual reconnect'); } catch (_) {}
        state.ws = null;
    }
    state.reconnectAttempt = 0;
    openSocket();
}

function scheduleReconnect() {
    if (state.manualClose) return;
    stopTimers();
    state.reconnectAttempt++;
    const delayMs = Math.min(30000, 2000 * Math.pow(2, Math.min(state.reconnectAttempt - 1, 4)));
    const statusEl = document.getElementById('ws-status');
    if (statusEl) {
        statusEl.textContent = `RETRY ${Math.round(delayMs / 1000)}s`;
        statusEl.className = 'pill-err';
    }
    pushLog(`Connection dropped. Backoff reconnect #${state.reconnectAttempt} in ${Math.round(delayMs / 1000)}s...`, 'watchdog');
    state.reconnectTimer = setTimeout(openSocket, delayMs);
}

function openSocket() {
    const appId = (document.getElementById('app-id-input')?.value || '1089').trim();
    const sessionId = ++state.wsSessionId;
    state.manualClose = false;

    const statusEl = document.getElementById('ws-status');
    if (statusEl) {
        statusEl.textContent = 'CONNECTING';
        statusEl.className = 'pill-warn';
    }

    let ws;
    try {
        ws = new WebSocket(`${WS_BASE}${encodeURIComponent(appId)}`);
    } catch (err) {
        pushLog(`WebSocket init error: ${err.message}`, 'watchdog');
        scheduleReconnect();
        return;
    }
    state.ws = ws;

    ws.onopen = () => {
        if (sessionId !== state.wsSessionId) return;
        state.reconnectAttempt = 0;
        if (statusEl) {
            statusEl.textContent = 'LIVE v3';
            statusEl.className = 'pill-ok';
        }
        pushLog(`Connected to Deriv WS v3 (app_id=${appId}). Keepalive & queued sync active.`);

        state.pingTimer = setInterval(() => {
            if (ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify({ ping: 1 }));
            }
        }, 25000);

        ws.send(JSON.stringify({ active_symbols: 'brief', product_type: 'basic' }));
    };

    ws.onmessage = (evt) => {
        if (sessionId !== state.wsSessionId) return;
        let msg;
        try { msg = JSON.parse(evt.data); } catch (_) { return; }

        if (msg.msg_type === 'ping' || msg.pong) return;
        if (msg.error) {
            pushLog(`Deriv API Error (${msg.error.code || 'ERR'}): ${msg.error.message}`, 'watchdog');
            if (msg.error.code === 'InvalidAppId') {
                state.manualClose = true;
                stopTimers();
                if (statusEl) { statusEl.textContent = 'BAD APP ID'; statusEl.className = 'pill-err'; }
            }
            return;
        }
        if (msg.msg_type === 'active_symbols') {
            handleActiveSymbols(msg.active_symbols || []);
        } else if (msg.msg_type === 'history') {
            handleTickHistory(msg);
        } else if (msg.msg_type === 'tick') {
            handleLiveTick(msg.tick);
        } else if (msg.msg_type === 'candles' || msg.msg_type === 'ohlc') {
            handleCandles(msg);
        }
    };

    ws.onclose = () => {
        if (sessionId !== state.wsSessionId) return;
        if (state.pingTimer) { clearInterval(state.pingTimer); state.pingTimer = null; }
        if (state.manualClose) {
            if (statusEl) { statusEl.textContent = 'DISCONNECTED'; statusEl.className = 'pill-err'; }
            return;
        }
        scheduleReconnect();
    };

    ws.onerror = () => {
        if (sessionId !== state.wsSessionId) return;
        pushLog('WebSocket transport error detected.', 'watchdog');
    };
}

function handleActiveSymbols(symbols) {
    const matched = symbols.filter(s => s.market === 'synthetic_index' && TARGET_SET.has(s.symbol));
    const list = (matched.length ? matched : FALLBACK_SYMBOLS).sort((a, b) => {
        const pa = PRIORITY_SYMBOLS.indexOf(a.symbol);
        const pb = PRIORITY_SYMBOLS.indexOf(b.symbol);
        return (pa === -1 ? 99 : pa) - (pb === -1 ? 99 : pb);
    });

    state.subQueue = [];
    list.forEach((s) => {
        const pipSize = Number(s.pip ?? 2);
        watchdog.registerSymbol(s.symbol, { pipSize, symbolType: s.symbol_type, market: 'synthetic_index' });
        if (!state.markets.has(s.symbol)) {
            state.markets.set(s.symbol, {
                symbol: s.symbol,
                display_name: s.display_name || s.symbol,
                group: classifyGroup(s.symbol),
                pipSize,
                ticks: [],
                candlesM1: [],
                candlesM5: [],
                lastEval: null
            });
        }
        state.subQueue.push({ ticks_history: s.symbol, style: 'ticks', end: 'latest', count: 500, subscribe: 1 });
        state.subQueue.push({ ticks_history: s.symbol, style: 'candles', granularity: 60, end: 'latest', count: 25, subscribe: 1 });
        state.subQueue.push({ ticks_history: s.symbol, style: 'candles', granularity: 300, end: 'latest', count: 25, subscribe: 1 });
    });

    const badge = document.getElementById('market-count-badge');
    if (badge) badge.textContent = String(state.markets.size);
    renderAssetList();
    drainSubscriptionQueue();
}

function drainSubscriptionQueue() {
    if (state.queueTimer) { clearTimeout(state.queueTimer); state.queueTimer = null; }
    const ws = state.ws;
    if (!ws || ws.readyState !== WebSocket.OPEN || !state.subQueue.length) return;

    const payload = state.subQueue.shift();
    try { ws.send(JSON.stringify(payload)); } catch (_) {}

    if (state.subQueue.length) {
        state.queueTimer = setTimeout(drainSubscriptionQueue, 320);
    }
}

function handleTickHistory(msg) {
    const symbol = msg.echo_req?.ticks_history;
    const market = state.markets.get(symbol);
    if (!market || !msg.history) return;
    const pipSize = Number(msg.pip_size ?? market.pipSize);
    market.pipSize = pipSize;
    watchdog.registerSymbol(symbol, { pipSize });

    const prices = msg.history.prices || [];
    const times = msg.history.times || [];
    market.ticks = prices.map((q, i) => ({
        quote: Number(q),
        epoch: Number(times[i] || 0),
        digit: extractDigit(q, pipSize)
    })).slice(-500);

    market.lastEval = evaluateAPlus(market);
    if (symbol === state.activeSymbol) renderDetail();
    renderAssetList();
}

function handleLiveTick(tick) {
    const symbol = tick.symbol;
    const market = state.markets.get(symbol);
    if (!market) return;

    watchdog.inspectTick(symbol, tick);
    const pipSize = Number(tick.pip_size ?? market.pipSize);
    market.pipSize = pipSize;

    market.ticks.push({
        quote: Number(tick.quote),
        epoch: Number(tick.epoch),
        digit: extractDigit(tick.quote, pipSize)
    });
    if (market.ticks.length > 500) market.ticks.shift();

    const evalRes = evaluateAPlus(market);
    market.lastEval = evalRes;

    const isReady =
        market.ticks.length >= 500 &&
        market.candlesM1.length >= 5 &&
        market.candlesM5.length >= 5 &&
        watchdog.isVerified(symbol);

    if (isReady) {
        maybeEmitAPlus(symbol, market, evalRes);
    }

    if (symbol === state.activeSymbol) renderDetail();
    renderAssetList();
}

function handleCandles(msg) {
    const gran = Number(msg.echo_req?.granularity ?? msg.ohlc?.granularity ?? 0);
    const symbol = msg.echo_req?.ticks_history ?? msg.ohlc?.symbol;
    const market = state.markets.get(symbol);
    if (!market) return;

    const key = gran === 300 ? 'candlesM5' : 'candlesM1';
    const targetArr = market[key];
    if (Array.isArray(msg.candles)) {
        market[key] = msg.candles.slice(-30);
    } else if (msg.ohlc) {
        const c = { open: msg.ohlc.open, high: msg.ohlc.high, low: msg.ohlc.low, close: msg.ohlc.close, epoch: msg.ohlc.open_time };
        const last = targetArr[targetArr.length - 1];
        if (last && last.epoch === c.epoch) targetArr[targetArr.length - 1] = c;
        else { targetArr.push(c); if (targetArr.length > 30) targetArr.shift(); }
    }
}

function evaluateAPlus(market) {
    const ticks = market.ticks;
    if (ticks.length < 100) return null;

    const last500 = ticks.slice(-500);
    const last100 = ticks.slice(-100);
    const last50  = ticks.slice(-50);
    const last20  = ticks.slice(-20);

    const counts500 = Array(10).fill(0);
    last500.forEach(t => counts500[t.digit]++);
    const pct500 = counts500.map(c => (c / last500.length) * 100);

    const counts20 = Array(10).fill(0);
    last20.forEach(t => counts20[t.digit]++);
    const pct20 = counts20.map(c => (c / last20.length) * 100);

    let hotDigit = 0, coldDigit = 0;
    for (let d = 1; d < 10; d++) {
        if (pct500[d] > pct500[hotDigit]) hotDigit = d;
        if (pct500[d] < pct500[coldDigit]) coldDigit = d;
    }

    const evenPct = (last100.filter(t => t.digit % 2 === 0).length / last100.length) * 100;
    const oddPct  = 100 - evenPct;

    const overBarriers = [2, 3, 4, 5, 6].map(b => ({
        b,
        pct100: (last100.filter(t => t.digit > b).length / last100.length) * 100,
        pct20:  (last20.filter(t => t.digit > b).length / last20.length) * 100
    }));
    const underBarriers = [7, 6, 5, 4, 3].map(b => ({
        b,
        pct100: (last100.filter(t => t.digit < b).length / last100.length) * 100,
        pct50:  (last50.filter(t => t.digit < b).length / last50.length) * 100
    }));

    let oddStreak = 0;
    for (let i = ticks.length - 1; i >= 0 && ticks[i].digit % 2 === 1; i--) oddStreak++;
    let evenStreak = 0;
    for (let i = ticks.length - 1; i >= 0 && ticks[i].digit % 2 === 0; i--) evenStreak++;

    const m1Ratio = bodyToRange(market.candlesM1[market.candlesM1.length - 1]);
    const m5Ratio = bodyToRange(market.candlesM5[market.candlesM5.length - 1]);
    const candleAligned = m1Ratio >= 0.45 && m5Ratio >= 0.35;

    const latestDigit = ticks[ticks.length - 1].digit;
    const overThresh  = { 2: 78, 3: 70, 4: 62, 5: 53, 6: 43 };
    const underThresh = { 7: 78, 6: 70, 5: 62, 4: 53, 3: 43 };

    let setup = null;
    let score = 0;

    if (pct500[coldDigit] <= 5.0 && latestDigit !== coldDigit && candleAligned) {
        score = Math.min(99, Math.round(75 + (5.0 - pct500[coldDigit]) * 6 + m1Ratio * 15));
        setup = { contract: `DIGITDIFF (${coldDigit})`, duration: 1, runs: 7, entryDigit: coldDigit, score, reason: `Cold ${coldDigit} @ ${pct500[coldDigit].toFixed(1)}% + M1/M5` };
    } else if (pct500[hotDigit] >= 15.5 && pct20[hotDigit] >= 25.0 && candleAligned) {
        score = Math.min(99, Math.round(72 + (pct500[hotDigit] - 15) * 4 + m1Ratio * 15));
        setup = { contract: `DIGITMATCH (${hotDigit})`, duration: 1, runs: 7, entryDigit: hotDigit, score, reason: `Surge ${hotDigit} (${pct500[hotDigit].toFixed(1)}% / 20T ${pct20[hotDigit].toFixed(0)}%)` };
    } else if (evenPct >= 60 && oddStreak >= 4 && candleAligned) {
        score = Math.min(98, Math.round(70 + (evenPct - 58) * 3 + oddStreak * 3));
        setup = { contract: 'DIGITEVEN', duration: 1, runs: 7, entryDigit: latestDigit, score, reason: `Even ${evenPct.toFixed(1)}% + ${oddStreak} odd streak` };
    } else if (oddPct >= 60 && evenStreak >= 4 && candleAligned) {
        score = Math.min(98, Math.round(70 + (oddPct - 58) * 3 + evenStreak * 3));
        setup = { contract: 'DIGITODD', duration: 1, runs: 7, entryDigit: latestDigit, score, reason: `Odd ${oddPct.toFixed(1)}% + ${evenStreak} even streak` };
    } else {
        const hitOver = overBarriers.find(x => x.pct100 >= overThresh[x.b] && x.pct20 >= overThresh[x.b]);
        const hitUnder = underBarriers.find(x => x.pct100 >= underThresh[x.b] && x.pct50 >= underThresh[x.b]);
        if (hitOver && candleAligned) {
            score = Math.min(97, Math.round(72 + (hitOver.pct100 - overThresh[hitOver.b]) * 1.5));
            setup = { contract: `DIGITOVER (${hitOver.b})`, duration: 3, runs: 7, entryDigit: hitOver.b, score, reason: `Over ${hitOver.b}: 100T ${hitOver.pct100.toFixed(1)}% / 20T ${hitOver.pct20.toFixed(0)}%` };
        } else if (hitUnder && candleAligned) {
            score = Math.min(97, Math.round(72 + (hitUnder.pct100 - underThresh[hitUnder.b]) * 1.5));
            setup = { contract: `DIGITUNDER (${hitUnder.b})`, duration: 3, runs: 7, entryDigit: hitUnder.b, score, reason: `Under ${hitUnder.b}: 100T ${hitUnder.pct100.toFixed(1)}% / 50T ${hitUnder.pct50.toFixed(0)}%` };
        }
    }

    return {
        pct500, hotDigit, coldDigit, evenPct, oddPct,
        overBarriers, underBarriers, overThresh, underThresh,
        oddStreak, evenStreak, m1Ratio, m5Ratio, setup
    };
}

function maybeEmitAPlus(symbol, market, evalRes) {
    if (!evalRes?.setup || evalRes.setup.score < 82) return;
    const { contract, duration, runs, entryDigit, score, reason } = evalRes.setup;
    const key = `${symbol}:${contract}`;
    const now = Date.now();

    const streak = (state.confirmStreak.get(key) || 0) + 1;
    state.confirmStreak.set(key, streak);
    if (streak < 2) return;

    if (now - (state.cooldowns.get(key) || 0) < 20000) return;

    state.cooldowns.set(key, now);
    state.confirmStreak.set(key, 0);
    state.latestCommand = { symbol, contract, duration, runs, entryDigit, score, tf: 'M1 / M5', reason };
    renderExecutionBox();
    pushLog(`A+ [${score}/100] ${symbol} -> ${contract} (${duration}t, ${runs}-run target) | ${reason}`, 'aplus');
    playChime(false);
    speakAlert(`A plus ${score} score on ${market.display_name}, ${contract}`);
}

function playChime(isAlert) {
    try {
        const AudioCtx = window.AudioContext || window.webkitAudioContext;
        const ctx = new AudioCtx();
        const osc = ctx.createOscillator();
        const gain = ctx.createGain();
        osc.type = 'sine';
        osc.frequency.value = isAlert ? 440 : 880;
        gain.gain.setValueAtTime(0.08, ctx.currentTime);
        gain.gain.exponentialRampToValueAtTime(0.0001, ctx.currentTime + 0.35);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start();
        osc.stop(ctx.currentTime + 0.36);
    } catch (_) {}
}

function speakAlert(text) {
    if (!state.voiceEnabled || !('speechSynthesis' in window)) return;
    const u = new SpeechSynthesisUtterance(text);
    u.rate = 1.05;
    window.speechSynthesis.speak(u);
}

function renderAssetList() {
    const filter = document.getElementById('group-filter')?.value || 'all';
    const container = document.getElementById('asset-list');
    if (!container) return;
    const items = [...state.markets.values()].filter(m => filter === 'all' || m.group === filter);

    container.innerHTML = items.map(m => {
        const active = m.symbol === state.activeSymbol ? 'active' : '';
        const hasAPlus = Boolean(m.lastEval?.setup);
        const wd = watchdog.getStatus(m.symbol);
        const badge = hasAPlus
            ? `<span class="badge badge-aplus">A+</span>`
            : `<span class="badge ${wd.cls}">${wd.label.split(' ')[0]}</span>`;
        const lastQuote = m.ticks.length ? m.ticks[m.ticks.length - 1].quote.toFixed(m.pipSize) : '--';
        return `<div class="asset-row ${active}" onclick="selectSymbol('${m.symbol}')">
            <div><div style="font-weight:700;font-size:12px;">${m.symbol}</div><div style="font-size:10px;color:var(--muted);">${m.display_name}</div></div>
            <div style="text-align:right;"><div style="font-size:11px;">${lastQuote}</div>${badge}</div>
        </div>`;
    }).join('');
}

function selectSymbol(symbol) {
    state.activeSymbol = symbol;
    renderAssetList();
    renderDetail();
}

function renderDetail() {
    const m = state.markets.get(state.activeSymbol);
    if (!m) return;
    document.getElementById('detail-title').textContent = `${m.display_name} (${m.symbol})`;
    const wd = watchdog.getStatus(m.symbol);
    const pill = document.getElementById('watchdog-pill');
    pill.textContent = `WATCHDOG: ${wd.label}`;
    pill.className = `badge ${wd.cls}`;

    const last = m.ticks[m.ticks.length - 1];
    document.getElementById('m-spot').textContent = last ? `${last.quote.toFixed(m.pipSize)} (pip ${m.pipSize})` : '--';

    const ev = m.lastEval;
    if (!ev) {
        document.getElementById('m-extra').textContent = `Buffer: ${m.ticks.length}/500 (need 100+ for display, 500 + M1/M5 for A+)`;
        return;
    }
    document.getElementById('m-eo').textContent = `${ev.evenPct.toFixed(1)}% / ${ev.oddPct.toFixed(1)}%`;
    document.getElementById('m-dm').textContent = `D:${ev.coldDigit} (${ev.pct500[ev.coldDigit].toFixed(1)}%) | M:${ev.hotDigit} (${ev.pct500[ev.hotDigit].toFixed(1)}%)`;
    document.getElementById('m-candle').textContent = `${(ev.m1Ratio * 100).toFixed(0)}% / ${(ev.m5Ratio * 100).toFixed(0)}%`;
    document.getElementById('m-extra').textContent =
        `Buffer: ${m.ticks.length}/500 | Streaks: E${ev.evenStreak} / O${ev.oddStreak} | Hot: ${ev.hotDigit} | Cold: ${ev.coldDigit}`;

    document.getElementById('over-zones-grid').innerHTML = ev.overBarriers.map(x => {
        const hit = x.pct100 >= ev.overThresh[x.b] && x.pct20 >= ev.overThresh[x.b] ? 'over-hit' : '';
        return `<div class="zone-cell ${hit}"><strong>OVER ${x.b}</strong><br>100T: ${x.pct100.toFixed(1)}%<br>20T: ${x.pct20.toFixed(0)}%</div>`;
    }).join('');

    document.getElementById('under-zones-grid').innerHTML = ev.underBarriers.map(x => {
        const hit = x.pct100 >= ev.underThresh[x.b] && x.pct50 >= ev.underThresh[x.b] ? 'under-hit' : '';
        return `<div class="zone-cell ${hit}"><strong>UNDER ${x.b}</strong><br>100T: ${x.pct100.toFixed(1)}%<br>50T: ${x.pct50.toFixed(0)}%</div>`;
    }).join('');

    document.getElementById('digit-matrix').innerHTML = ev.pct500.map((p, d) => {
        const cls = p >= 13 ? 'hot' : p <= 7 ? 'cold' : '';
        return `<div class="digit-cell ${cls}"><strong>${d}</strong><br>${p.toFixed(1)}%</div>`;
    }).join('');
}

function renderExecutionBox() {
    const cmd = state.latestCommand;
    const box = document.getElementById('exec-box');
    if (!cmd || !box) return;
    box.classList.add('aplus-glow');
    document.getElementById('exec-headline').textContent = `${cmd.symbol} — ${cmd.contract} (${cmd.score}/100)`;
    document.getElementById('cmd-symbol').textContent = cmd.symbol;
    document.getElementById('cmd-contract').textContent = cmd.contract;
    document.getElementById('cmd-duration').textContent = `${cmd.duration}t / ${cmd.runs} Runs`;
    document.getElementById('cmd-digit-tf').textContent = `Digit ${cmd.entryDigit} • ${cmd.tf}`;
}

function copyBotCommand() {
    if (!state.latestCommand) return;
    const c = state.latestCommand;
    navigator.clipboard?.writeText(`${c.symbol} | ${c.contract} | ${c.duration}t | ${c.runs} runs | digit=${c.entryDigit} | ${c.tf}`);
    pushLog(`Copied command: ${c.symbol} ${c.contract} ${c.duration}t (${c.runs} runs).`);
}

function toggleVoiceAlerts() {
    state.voiceEnabled = !state.voiceEnabled;
    document.getElementById('voice-btn').textContent = `Voice: ${state.voiceEnabled ? 'ON' : 'OFF'}`;
}

function pushLog(text, cls = '') {
    const box = document.getElementById('log-box');
    if (!box) return;
    const div = document.createElement('div');
    div.className = `log-item ${cls}`;
    div.textContent = `[${new Date().toLocaleTimeString()}] ${text}`;
    box.prepend(div);
}

function clearLogs() {
    const box = document.getElementById('log-box');
    if (box) box.innerHTML = '';
}

function runSplash35s() {
    state.splashElapsed = 0;
    const gate = document.getElementById('splash-gate');
    if (gate) gate.style.display = 'flex';
    if (state.splashTimer) clearInterval(state.splashTimer);
    state.splashTimer = setInterval(() => {
        state.splashElapsed++;
        const rem = Math.max(0, 35 - state.splashElapsed);
        const pct = Math.min(100, Math.round((state.splashElapsed / 35) * 100));
        document.getElementById('splash-countdown').textContent = `00:${String(rem).padStart(2, '0')} / 35s`;
        document.getElementById('splash-bar').style.width = `${pct}%`;
        document.getElementById('splash-pct').textContent = `${pct}%`;
        if (state.splashElapsed >= 35) dismissSplash();
    }, 1000);
}

function dismissSplash() {
    if (state.splashTimer) { clearInterval(state.splashTimer); state.splashTimer = null; }
    const gate = document.getElementById('splash-gate');
    if (gate) gate.style.display = 'none';
}

setInterval(() => {
    const stale = watchdog.checkHeartbeats(20000);
    if (stale.length) {
        pushLog(`Heartbeat check: stale feed on ${stale.slice(0, 4).join(', ')}`, 'watchdog');
    }
    if (state.latestCommand) {
        const elapsed = Math.floor((Date.now() - (state.cooldowns.get(`${state.latestCommand.symbol}:${state.latestCommand.contract}`) || 0)) / 1000);
        const rem = Math.max(0, 20 - elapsed);
        const cdEl = document.getElementById('exec-cooldown');
        if (cdEl) cdEl.textContent = rem ? `Cooldown: ${rem}s` : 'Cooldown: Ready';
    }
    renderAssetList();
}, 2500);

window.addEventListener('DOMContentLoaded', () => {
    runSplash35s();
    openSocket();
});

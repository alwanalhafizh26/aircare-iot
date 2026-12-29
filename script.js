/* ============================================
   AirCare IoT — Dashboard JavaScript
   Real-time langsung via MQTT WSS (HiveMQ)
   ============================================ */

// =============================================
//  CONFIG
// =============================================
const MQTT_BROKER_WSS      = 'wss://broker.hivemq.com:8884/mqtt';
const TOPIC_SENSORS        = 'aircare/sensors';
const TOPIC_CONTROL_PREFIX = 'aircare/control/';
const HISTORY_STORAGE_KEY  = 'aircare_iot_history_v1';
const MAX_RAW_HISTORY      = 500;
const AUTH_VERIFY_HASH     = '8605833504a6ae60b391ea7b4b88b3677650dea259e74eec0bd6a189979e5ecc';
const AUTH_STORAGE_KEY     = 'aircare_control_key_v1';

// =============================================
//  STATE & CONFIG
// =============================================
const STATE = {
  autoMode   : true,
  fan        : { on: true,  speed: 2 },
  servo      : { on: true,  angle: 90 },
  buzzer     : { on: false },
  sensors    : { mq135: 425, temperature: 28, humidity: 65, light: 320 },
  history    : { mq135: [], temperature: [], humidity: [], light: [], labels: [] },
  rawHistory : [],
  alerts     : [],
  alertCount : 0,
  mqttConnected : false,
  realMode   : false,   // true = pakai data ESP32, false = demo/simulasi
  lastRealData: null,
  lastModeChangeTs : 0,
  lastManualCmdTs  : 0,
  isAuthenticated  : false,
  controlKey       : '',
  pendingMode      : null
};

const THRESHOLDS = {
  mq135       : { good: 350, warning: 500, danger: 700 },
  temperature : { low: 18, optLow: 20, optHigh: 26, high: 30, danger: 35 },
  humidity    : { low: 30, optLow: 40, optHigh: 60, high: 75, danger: 85 },
  light       : { dark: 10, dim: 50, normal: 300, bright: 600 }
};

const MAX_HISTORY = 30;

// =============================================
//  CLOCK
// =============================================
function updateClock() {
  const now = new Date();
  const pad = n => String(n).padStart(2, '0');
  const days   = ['Minggu','Senin','Selasa','Rabu','Kamis','Jumat','Sabtu'];
  const months = ['Jan','Feb','Mar','Apr','Mei','Jun','Jul','Agu','Sep','Okt','Nov','Des'];

  document.getElementById('clockTime').textContent =
    `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
  document.getElementById('clockDate').textContent =
    `${days[now.getDay()]}, ${now.getDate()} ${months[now.getMonth()]} ${now.getFullYear()}`;
}
setInterval(updateClock, 1000);
updateClock();

// =============================================
//  MQTT WSS CONNECTION (real-time langsung dari HiveMQ)
// =============================================
let mqttClient = null;

function formatTimeLabel(dateObj) {
  const d = dateObj instanceof Date ? dateObj : new Date(dateObj);
  return `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}:${String(d.getSeconds()).padStart(2,'0')}`;
}

function connectMQTT() {
  if (typeof mqtt === 'undefined') {
    STATE.mqttConnected = false;
    updateConnectionStatus(false, 'MQTT library gagal dimuat');
    console.error('❌ mqtt.js tidak ditemukan. Pastikan CDN termuat.');
    return;
  }

  const clientId = 'aircare_web_' + Math.random().toString(16).slice(2, 10);
  updateConnectionStatus(false, 'Menghubungkan MQTT...');

  mqttClient = mqtt.connect(MQTT_BROKER_WSS, {
    clientId,
    clean           : true,
    connectTimeout  : 10000,
    reconnectPeriod : 3000
  });

  mqttClient.on('connect', () => {
    STATE.mqttConnected = true;
    updateConnectionStatus(true);
    mqttClient.subscribe(TOPIC_SENSORS, (err) => {
      if (err) console.error('❌ Gagal subscribe:', err.message);
      else console.log(`%c✅ MQTT WSS terhubung & subscribe ${TOPIC_SENSORS}`, 'color: #10b981; font-weight: bold');
    });
  });

  mqttClient.on('message', (topic, message) => {
    if (topic !== TOPIC_SENSORS) return;
    try {
      const data = JSON.parse(message.toString());
      handleSensorData(data);
    } catch (err) {
      console.error('❌ Payload MQTT tidak valid:', err.message);
    }
  });

  mqttClient.on('reconnect', () => {
    STATE.mqttConnected = false;
    updateConnectionStatus(false, 'Menghubungkan ulang...');
    console.log('🔄 MQTT reconnecting...');
  });

  mqttClient.on('offline', () => {
    STATE.mqttConnected = false;
    updateConnectionStatus(false, 'Menghubungkan ulang...');
  });

  mqttClient.on('close', () => {
    STATE.mqttConnected = false;
    updateConnectionStatus(false, 'Menghubungkan ulang...');
  });

  mqttClient.on('error', (err) => {
    STATE.mqttConnected = false;
    updateConnectionStatus(false, 'Menghubungkan ulang...');
    console.error('❌ MQTT Error:', err.message);
  });
}

// =============================================
//  TERIMA DATA SENSOR DARI MQTT
// =============================================
function handleSensorData(data) {
  const mq135 = data.mq135;
  const temp  = data.temp !== undefined ? data.temp : data.temperature;
  const humid = data.humid !== undefined ? data.humid : data.humidity;
  const light = data.light !== undefined ? data.light : 0;

  if (mq135 === undefined || temp === undefined || humid === undefined) return;

  // Transisi pertama kali dari demo ke data real ESP32
  if (!STATE.realMode) {
    STATE.history = { mq135: [], temperature: [], humidity: [], light: [], labels: [] };
    STATE.realMode = true;
    updateConnectionStatus(true);
  }

  // Update STATE dari data real ESP32
  STATE.sensors.mq135       = parseFloat(mq135);
  STATE.sensors.temperature = parseFloat(temp);
  STATE.sensors.humidity    = parseFloat(humid);
  STATE.sensors.light       = parseFloat(light);
  STATE.lastRealData        = new Date();

  // Sinkronisasi mode dari ESP32 jika tidak baru saja diubah dari web (grace 4 detik)
  if ((data.mode === 'auto' || data.mode === 'manual') && (Date.now() - STATE.lastModeChangeTs > 4000)) {
    const incomingAuto = (data.mode === 'auto');
    if (incomingAuto !== STATE.autoMode) {
      window.setControlMode(data.mode, false);
    }
  }

  // Sinkronisasi telemetri aktuator ESP32
  const hasTelemetry = data.fan !== undefined || data.servo !== undefined || data.buzzer !== undefined;
  const shouldSyncTelemetry = hasTelemetry && (STATE.autoMode || (Date.now() - STATE.lastManualCmdTs > 2500));
  if (shouldSyncTelemetry) {
    if (data.fan !== undefined) {
      const pwm = Number(data.fan);
      if (pwm <= 0) {
        STATE.fan.on = false;
      } else {
        STATE.fan.on = true;
        if (pwm <= 175)      STATE.fan.speed = 1;
        else if (pwm <= 225) STATE.fan.speed = 2;
        else                 STATE.fan.speed = 3;
      }
    }
    if (data.servo !== undefined) {
      const angle = Number(data.servo);
      STATE.servo.angle = angle;
      STATE.servo.on    = angle > 0;
    }
    if (data.buzzer !== undefined) {
      STATE.buzzer.on = Boolean(Number(data.buzzer));
    }
  } else if (!hasTelemetry && STATE.autoMode) {
    applyAutoMode();
  }

  // Simpan ke rawHistory + localStorage lalu filter sesuai rentang aktif
  const ts = Date.now();
  STATE.rawHistory.push({
    ts,
    label       : formatTimeLabel(ts),
    mq135       : +STATE.sensors.mq135.toFixed(1),
    temperature : +STATE.sensors.temperature.toFixed(1),
    humidity    : +STATE.sensors.humidity.toFixed(1),
    light       : +STATE.sensors.light.toFixed(1)
  });
  if (STATE.rawHistory.length > MAX_RAW_HISTORY) {
    STATE.rawHistory = STATE.rawHistory.slice(-MAX_RAW_HISTORY);
  }
  saveHistoryToStorage();
  applyHistoryRange(window._currentRange || '1h');

  const score  = getAirQualityScore(STATE.sensors.mq135, STATE.sensors.temperature, STATE.sensors.humidity);
  const alerts = checkAlerts();
  updateOverview(score, alerts);
  updateMQ135();
  updateDHT11();
  updateBH1750();
  updateControls();
  updateAlertsLog(alerts);
  updateCharts();

  console.log(`📊 Data real: MQ135=${mq135} | Temp=${temp}°C | Humid=${humid}% | Light=${light}lux`);
}

// =============================================
//  AUTENTIKASI KONTROL (SHA-256, TANPA PLAINTEXT)
// =============================================
function sha256(input) {
  function rightRotate(value, amount) {
    return (value >>> amount) | (value << (32 - amount));
  }
  const str = unescape(encodeURIComponent(input));
  const mathPow = Math.pow;
  const maxWord = mathPow(2, 32);
  let result = '';
  const words = [];
  const asciiBitLength = str.length * 8;

  const initHash = sha256.h = sha256.h || [];
  const k = sha256.k = sha256.k || [];
  let primeCounter = k.length;

  const isComposite = {};
  for (let candidate = 2; primeCounter < 64; candidate++) {
    if (!isComposite[candidate]) {
      for (let i = 0; i < 313; i += candidate) isComposite[i] = candidate;
      initHash[primeCounter] = (mathPow(candidate, 0.5) * maxWord) | 0;
      k[primeCounter++] = (mathPow(candidate, 1 / 3) * maxWord) | 0;
    }
  }

  let padded = str + '\x80';
  while ((padded.length % 64) - 56) padded += '\x00';
  for (let i = 0; i < padded.length; i++) {
    const j = padded.charCodeAt(i);
    if (j >> 8) return '';
    words[i >> 2] |= j << (((3 - i) % 4) * 8);
  }
  words[words.length] = (asciiBitLength / maxWord) | 0;
  words[words.length] = asciiBitLength;

  let hash = initHash.slice(0, 8);
  for (let j = 0; j < words.length;) {
    const w = words.slice(j, j += 16);
    const oldHash = hash.slice(0);
    for (let i = 0; i < 64; i++) {
      const w15 = w[i - 15], w2 = w[i - 2];
      const a = hash[0], e = hash[4];
      const temp1 = hash[7]
        + (rightRotate(e, 6) ^ rightRotate(e, 11) ^ rightRotate(e, 25))
        + ((e & hash[5]) ^ ((~e) & hash[6]))
        + k[i]
        + (w[i] = (i < 16) ? w[i] : (
          w[i - 16]
          + (rightRotate(w15, 7) ^ rightRotate(w15, 18) ^ (w15 >>> 3))
          + w[i - 7]
          + (rightRotate(w2, 17) ^ rightRotate(w2, 19) ^ (w2 >>> 10))
        ) | 0);
      const temp2 = (rightRotate(a, 2) ^ rightRotate(a, 13) ^ rightRotate(a, 22))
        + ((a & hash[1]) ^ (a & hash[2]) ^ (hash[1] & hash[2]));
      hash = [(temp1 + temp2) | 0].concat(hash);
      hash[4] = (hash[4] + temp1) | 0;
      hash.length = 8;
    }
    for (let i = 0; i < 8; i++) hash[i] = (hash[i] + oldHash[i]) | 0;
  }
  for (let i = 0; i < 8; i++) {
    for (let j = 3; j + 1; j--) {
      const b = (hash[i] >> (j * 8)) & 255;
      result += (b < 16 ? '0' : '') + b.toString(16);
    }
  }
  return result;
}

function restoreAuthSession() {
  try {
    const saved = sessionStorage.getItem(AUTH_STORAGE_KEY);
    if (saved && sha256(saved) === AUTH_VERIFY_HASH) {
      STATE.isAuthenticated = true;
      STATE.controlKey      = saved;
    } else if (saved) {
      sessionStorage.removeItem(AUTH_STORAGE_KEY);
    }
  } catch (err) {
    console.warn('⚠️ Gagal membaca sesi login:', err.message);
  }
}

function openAuthModal(pendingMode = null) {
  STATE.pendingMode = pendingMode;
  const modal = document.getElementById('authModal');
  const form  = document.getElementById('authForm');
  const errEl = document.getElementById('authError');
  const passInput = document.getElementById('authPassword');
  if (form) form.reset();
  if (passInput) passInput.type = 'password';
  if (errEl) { errEl.style.display = 'none'; errEl.textContent = ''; }
  if (modal) {
    modal.classList.add('open');
    modal.setAttribute('aria-hidden', 'false');
    setTimeout(() => document.getElementById('authUsername')?.focus(), 50);
  }
}

function closeAuthModal() {
  const modal = document.getElementById('authModal');
  const errEl = document.getElementById('authError');
  const passInput = document.getElementById('authPassword');
  if (modal) {
    modal.classList.remove('open');
    modal.setAttribute('aria-hidden', 'true');
  }
  if (passInput) { passInput.value = ''; passInput.type = 'password'; }
  if (errEl) { errEl.style.display = 'none'; errEl.textContent = ''; }
  STATE.pendingMode = null;
}

window.handleAuthButtonClick = function() {
  if (STATE.isAuthenticated) {
    STATE.isAuthenticated = false;
    STATE.controlKey      = '';
    try { sessionStorage.removeItem(AUTH_STORAGE_KEY); } catch (_) {}
    window.setControlMode(STATE.autoMode ? 'auto' : 'manual', false);
  } else {
    openAuthModal(null);
  }
};

// =============================================
//  KIRIM PERINTAH KE ESP32 VIA MQTT WSS
// =============================================
function publishControl(device, payload) {
  if (!STATE.isAuthenticated || !STATE.controlKey) {
    console.warn(`🔒 Akses ditolak, silakan login sebelum mengirim perintah ${device}.`);
    openAuthModal(null);
    return;
  }
  if (!mqttClient || !mqttClient.connected) {
    console.warn(`⚠️ MQTT belum terhubung, perintah ${device} tidak terkirim.`);
    return;
  }
  const topic   = `${TOPIC_CONTROL_PREFIX}${device}`;
  const safeLog = { ...payload, triggered_by: 'web' };
  const message = JSON.stringify({ ...payload, key: STATE.controlKey, triggered_by: 'web' });
  mqttClient.publish(topic, message, { qos: 1 }, (err) => {
    if (err) console.error(`❌ Gagal kirim kontrol ${device}:`, err.message);
    else console.log(`📤 Kontrol terkirim [${topic}]:`, safeLog);
  });
}

// =============================================
//  RIWAYAT LOKAL (localStorage) & FILTER WAKTU
// =============================================
function loadHistoryFromStorage() {
  try {
    const raw = localStorage.getItem(HISTORY_STORAGE_KEY);
    if (!raw) return false;
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed) || parsed.length === 0) return false;
    STATE.rawHistory = parsed.slice(-MAX_RAW_HISTORY);
    return true;
  } catch (err) {
    console.warn('⚠️ Gagal baca riwayat lokal:', err.message);
    return false;
  }
}

function saveHistoryToStorage() {
  try {
    localStorage.setItem(HISTORY_STORAGE_KEY, JSON.stringify(STATE.rawHistory.slice(-MAX_RAW_HISTORY)));
  } catch (err) {
    console.warn('⚠️ Gagal simpan riwayat lokal:', err.message);
  }
}

function applyHistoryRange(range = '1h') {
  if (STATE.rawHistory.length === 0) return;

  const now = Date.now();
  const windowMs = range === '1m' ? 60 * 1000
                 : range === '5m' ? 5 * 60 * 1000
                 : 60 * 60 * 1000;

  let filtered = STATE.rawHistory.filter(item => (now - item.ts) <= windowMs);
  if (filtered.length === 0) {
    filtered = STATE.rawHistory.slice(-MAX_HISTORY);
  }
  filtered = filtered.slice(-MAX_HISTORY);

  STATE.history = {
    labels      : filtered.map(item => item.label),
    mq135       : filtered.map(item => item.mq135),
    temperature : filtered.map(item => item.temperature),
    humidity    : filtered.map(item => item.humidity),
    light       : filtered.map(item => item.light)
  };
}

// =============================================
//  UPDATE CONNECTION STATUS UI
// =============================================
function updateConnectionStatus(connected, text) {
  const dot  = document.querySelector('#connectionStatus .conn-dot');
  const txt  = document.querySelector('#connectionStatus .conn-text');
  if (!dot || !txt) return;

  if (connected && STATE.realMode) {
    dot.style.background = '#10b981';
    dot.style.boxShadow  = '0 0 6px #10b981';
    txt.style.color      = '#059669';
    txt.textContent      = 'ESP32 Terhubung';
  } else if (connected && !STATE.realMode) {
    dot.style.background = '#f59e0b';
    dot.style.boxShadow  = '0 0 6px #f59e0b';
    txt.style.color      = '#d97706';
    txt.textContent      = 'MQTT Siap (Demo)';
  } else {
    dot.style.background = '#ef4444';
    dot.style.boxShadow  = '0 0 6px #ef4444';
    txt.style.color      = '#dc2626';
    txt.textContent      = text || 'Terputus';
  }
}

// =============================================
//  SIMULATE SENSOR DATA (Demo / Fallback)
// =============================================
function simulateSensors() {
  if (STATE.realMode) return; // skip jika sudah ada data real
  const { sensors } = STATE;
  const rand = (min, max, prev, maxDelta) => {
    const delta = (Math.random() - 0.5) * 2 * maxDelta;
    return Math.max(min, Math.min(max, prev + delta));
  };
  sensors.mq135       = rand(200, 900, sensors.mq135, 40);
  sensors.temperature = rand(18, 40,  sensors.temperature, 1.2);
  sensors.humidity    = rand(25, 95,  sensors.humidity, 3);
  sensors.light       = rand(0, 1000, sensors.light, 60);

  if (Math.random() < 0.03) sensors.mq135       = rand(600, 900, sensors.mq135, 100);
  if (Math.random() < 0.02) sensors.temperature = rand(31, 38,   sensors.temperature, 3);
}

function pushHistory() {
  const now = new Date();
  const label = `${String(now.getHours()).padStart(2,'0')}:${String(now.getMinutes()).padStart(2,'0')}:${String(now.getSeconds()).padStart(2,'0')}`;
  const { history, sensors } = STATE;

  history.labels.push(label);
  history.mq135.push(+sensors.mq135.toFixed(1));
  history.temperature.push(+sensors.temperature.toFixed(1));
  history.humidity.push(+sensors.humidity.toFixed(1));
  history.light.push(+sensors.light.toFixed(1));

  ['labels','mq135','temperature','humidity','light'].forEach(k => {
    if (history[k].length > MAX_HISTORY) history[k].shift();
  });
}

// =============================================
//  AUTO MODE LOGIC
// =============================================
function applyAutoMode() {
  if (!STATE.autoMode) return;
  const { sensors, fan, servo, buzzer } = STATE;
  const T = THRESHOLDS;

  if (sensors.mq135 > T.mq135.warning || sensors.temperature > T.temperature.high || sensors.humidity > T.humidity.high) {
    fan.on    = true;
    fan.speed = sensors.mq135 > T.mq135.danger ? 3 : 2;
  } else if (sensors.mq135 < T.mq135.good && sensors.temperature < T.temperature.optHigh) {
    fan.speed = 1;
  }

  if (sensors.temperature > T.temperature.high || sensors.mq135 > T.mq135.warning) {
    servo.angle = 180;
  } else if (sensors.temperature < T.temperature.optHigh && sensors.mq135 < T.mq135.good) {
    servo.angle = 45;
  } else {
    servo.angle = 90;
  }

  buzzer.on = sensors.mq135 > T.mq135.danger || sensors.temperature > T.temperature.danger || sensors.humidity > T.humidity.danger;
}

// =============================================
//  ALERT SYSTEM
// =============================================
function checkAlerts() {
  const { sensors } = STATE;
  const T = THRESHOLDS;
  const newAlerts = [];

  if (sensors.mq135 > T.mq135.danger) {
    newAlerts.push({ type: 'danger',  icon: '💨', title: 'Kualitas Udara SANGAT BURUK!', detail: `MQ-135: ${sensors.mq135.toFixed(0)} ppm — Melebihi batas bahaya (${T.mq135.danger} ppm)` });
  } else if (sensors.mq135 > T.mq135.warning) {
    newAlerts.push({ type: 'warning', icon: '⚠️', title: 'Kualitas Udara Buruk',         detail: `MQ-135: ${sensors.mq135.toFixed(0)} ppm — Di atas batas aman ISPA/Asma` });
  }

  if (sensors.temperature > T.temperature.danger) {
    newAlerts.push({ type: 'danger',  icon: '🌡️', title: 'Suhu Terlalu Tinggi!',   detail: `DHT11: ${sensors.temperature.toFixed(1)}°C — Berbahaya untuk pasien Asma` });
  } else if (sensors.temperature > T.temperature.high) {
    newAlerts.push({ type: 'warning', icon: '🌡️', title: 'Suhu di Atas Normal',    detail: `DHT11: ${sensors.temperature.toFixed(1)}°C — Di atas rentang nyaman (>30°C)` });
  }

  if (sensors.humidity > T.humidity.danger) {
    newAlerts.push({ type: 'danger',  icon: '💧', title: 'Kelembapan Sangat Tinggi!', detail: `DHT11: ${sensors.humidity.toFixed(0)}% — Dapat memperparah ISPA/Asma` });
  } else if (sensors.humidity > T.humidity.high) {
    newAlerts.push({ type: 'warning', icon: '💧', title: 'Kelembapan Terlalu Tinggi', detail: `DHT11: ${sensors.humidity.toFixed(0)}% — Rekomendasi: 40–60%` });
  }

  if (sensors.humidity < T.humidity.low) {
    newAlerts.push({ type: 'warning', icon: '🏜️', title: 'Kelembapan Terlalu Rendah', detail: `DHT11: ${sensors.humidity.toFixed(0)}% — Udara terlalu kering untuk ISPA` });
  }

  if (newAlerts.length !== STATE.alertCount) {
    newAlerts.forEach(a => STATE.alerts.unshift({ ...a, time: new Date() }));
    if (STATE.alerts.length > 20) STATE.alerts = STATE.alerts.slice(0, 20);
    STATE.alertCount = newAlerts.length;
  }

  return newAlerts;
}

// =============================================
//  UI UPDATES
// =============================================
function getAirQualityScore(mq, temp, humid) {
  let score = 100;
  const T = THRESHOLDS;
  if (mq > T.mq135.danger)        score -= 50;
  else if (mq > T.mq135.warning)  score -= 30;
  else if (mq > T.mq135.good)     score -= 10;
  if (temp > T.temperature.danger || temp < T.temperature.low)     score -= 25;
  else if (temp > T.temperature.high || temp < T.temperature.optLow) score -= 12;
  if (humid > T.humidity.danger || humid < T.humidity.low)           score -= 25;
  else if (humid > T.humidity.high || humid < T.humidity.optLow)     score -= 10;
  return Math.max(0, Math.min(100, score));
}

function updateOverview(score, alerts) {
  const badge    = document.getElementById('airQualityBadge');
  const aqVal    = document.getElementById('aqValue');
  const aqDesc   = document.getElementById('aqDesc');
  const aqIcon   = document.getElementById('aqIcon');
  const ring     = document.getElementById('ringProgress');
  const ringNum  = document.getElementById('ringNumber');

  let level, icon, desc, colorClass, ringColor;
  if (score >= 80)      { level = 'BAIK';   icon = '🌿'; desc = 'Udara aman untuk pasien ISPA/Asma';       colorClass = '';        ringColor = '#10b981'; }
  else if (score >= 60) { level = 'SEDANG'; icon = '😐'; desc = 'Perhatikan kondisi udara, pantau terus';  colorClass = '';        ringColor = '#06b6d4'; }
  else if (score >= 40) { level = 'BURUK';  icon = '⚠️'; desc = 'Kondisi tidak nyaman, aktifkan ventilasi';colorClass = 'warning'; ringColor = '#f59e0b'; }
  else                  { level = 'BAHAYA'; icon = '🚨'; desc = 'SEGERA evakuasi pasien ISPA/Asma!';       colorClass = 'danger';  ringColor = '#ef4444'; }

  aqVal.textContent   = level;
  aqVal.style.color   = ringColor;
  aqDesc.textContent  = desc;
  aqIcon.textContent  = icon;
  badge.className     = `air-quality-badge${colorClass ? ' ' + colorClass : ''}`;
  ring.style.cssText  = `--progress: ${score}; stroke: ${ringColor}`;
  ringNum.textContent = score;

  const banner = document.getElementById('alertBanner');
  if (alerts.length > 0 && score < 60) {
    document.getElementById('alertBannerText').textContent = alerts[0].title + ': ' + alerts[0].detail;
    banner.style.display = 'flex';
  } else {
    banner.style.display = 'none';
  }

  document.getElementById('qsTemp').textContent  = STATE.sensors.temperature.toFixed(1) + '°C';
  document.getElementById('qsHumid').textContent = STATE.sensors.humidity.toFixed(0) + '%';
  document.getElementById('qsAir').textContent   = STATE.sensors.mq135.toFixed(0) + ' ppm';
  document.getElementById('qsLight').textContent = STATE.sensors.light.toFixed(0) + ' lux';
}

function updateMQ135() {
  const val = STATE.sensors.mq135;
  const T   = THRESHOLDS;
  document.getElementById('mq135Value').textContent = val.toFixed(0);
  document.getElementById('mq135Gauge').style.width = Math.min(100, (val / 1000) * 100) + '%';
  let status, dotClass;
  if (val < T.mq135.good)         { status = '✅ Normal';    dotClass = ''; }
  else if (val < T.mq135.warning) { status = '⚠️ Waspada';  dotClass = 'warning'; }
  else if (val < T.mq135.danger)  { status = '❗ Berbahaya'; dotClass = 'warning'; }
  else                            { status = '🚨 Bahaya!';   dotClass = 'danger'; }
  document.getElementById('mq135Status').textContent           = status;
  document.getElementById('mq135StatusDot').className          = `card-status-dot ${dotClass}`;
}

function updateDHT11() {
  const temp  = STATE.sensors.temperature;
  const humid = STATE.sensors.humidity;
  const T     = THRESHOLDS;

  document.getElementById('dht11TempValue').textContent        = temp.toFixed(1);
  document.getElementById('dht11TempGauge').style.width        = Math.min(100, (temp / 50) * 100) + '%';

  let tempStatus, tDotClass;
  if (temp < T.temperature.optLow)        { tempStatus = '❄️ Terlalu Dingin'; tDotClass = 'warning'; }
  else if (temp <= T.temperature.optHigh) { tempStatus = '✅ Optimal';         tDotClass = ''; }
  else if (temp <= T.temperature.high)    { tempStatus = '🌤️ Hangat';          tDotClass = ''; }
  else if (temp <= T.temperature.danger)  { tempStatus = '🔥 Panas';           tDotClass = 'warning'; }
  else                                    { tempStatus = '🚨 Berbahaya!';      tDotClass = 'danger'; }
  document.getElementById('tempStatus').textContent            = tempStatus;
  document.getElementById('dht11TempStatusDot').className      = `card-status-dot ${tDotClass}`;

  const feelTemp = temp + (humid > 55 ? (humid - 55) * 0.1 : 0);
  document.getElementById('feelsLike').textContent             = feelTemp.toFixed(1) + '°C';

  document.getElementById('dht11HumidValue').textContent       = humid.toFixed(0);
  const humidDonut = document.getElementById('humidDonut');
  humidDonut.style.setProperty('--val', humid.toFixed(0));
  document.getElementById('humidDonutText').textContent        = humid.toFixed(0) + '%';

  let humidStatus, hDotClass;
  if (humid < T.humidity.low)          { humidStatus = '🏜️ Sangat Kering';  hDotClass = 'warning'; }
  else if (humid < T.humidity.optLow)  { humidStatus = '😐 Kering';          hDotClass = ''; }
  else if (humid <= T.humidity.optHigh){ humidStatus = '✅ Optimal';          hDotClass = ''; }
  else if (humid <= T.humidity.high)   { humidStatus = '⚠️ Lembap';          hDotClass = 'warning'; }
  else                                 { humidStatus = '🚨 Sangat Lembap!';  hDotClass = 'danger'; }
  document.getElementById('humidStatus').textContent           = humidStatus;
  document.getElementById('dht11HumidStatusDot').className     = `card-status-dot ${hDotClass}`;
}

function updateBH1750() {
  const val = STATE.sensors.light;
  document.getElementById('bh1750Value').textContent       = val.toFixed(0);
  document.getElementById('bh1750Gauge').style.width       = Math.min(100, (val / 1000) * 100) + '%';
  const ids = ['lc-gelap','lc-redup','lc-normal','lc-terang'];
  ids.forEach(id => document.getElementById(id).classList.remove('active-cond'));
  if (val < 10)       document.getElementById('lc-gelap').classList.add('active-cond');
  else if (val < 300) document.getElementById('lc-redup').classList.add('active-cond');
  else if (val < 600) document.getElementById('lc-normal').classList.add('active-cond');
  else                document.getElementById('lc-terang').classList.add('active-cond');

  const dotEl = document.getElementById('bh1750StatusDot');
  if (dotEl) dotEl.className = 'card-status-dot';
}

function updateControls() {
  const { fan, servo, buzzer } = STATE;
  const fanIcon = document.getElementById('fanIconSvg');
  if (fan.on) fanIcon.classList.add('active');
  else        fanIcon.classList.remove('active');
  document.getElementById('fanToggle').checked             = fan.on;
  document.getElementById('fanSpeedWrap').style.opacity    = fan.on ? '1' : '0.4';
  [1,2,3].forEach(s => document.getElementById(`fanSpeed${s}`).classList.toggle('active-speed', fan.speed === s));

  document.getElementById('servoToggle').checked           = servo.on;
  document.getElementById('servoAngleVal').textContent     = servo.angle + '°';
  document.getElementById('servoSlider').value             = servo.angle;
  document.getElementById('servoCloseBtn')?.classList.toggle('active-preset', servo.angle === 0);
  document.getElementById('servoOpenBtn')?.classList.toggle('active-preset', servo.angle === 90);

  const buzzerText = document.getElementById('buzzerStatusText');
  document.getElementById('buzzerToggle').checked          = buzzer.on;
  buzzerText.textContent  = buzzer.on ? '🔔 Aktif — Alarm Berbunyi!' : '🔕 Tidak Aktif';
  buzzerText.style.color  = buzzer.on ? 'var(--yellow)' : 'var(--text-muted)';

  const { sensors } = STATE;
  const T = THRESHOLDS;
  const ruleActive = [
    sensors.mq135 > T.mq135.good,
    sensors.temperature > T.temperature.high,
    sensors.mq135 > T.mq135.danger,
    sensors.humidity > T.humidity.high
  ];
  ruleActive.forEach((active, i) => {
    document.getElementById(`rule${i+1}`).classList.toggle('active-rule', active);
    document.getElementById(`rule${i+1}Status`).textContent = active ? '✓ Aktif' : '—';
  });
}

function updateAlertsLog() {
  const badge = document.getElementById('alertBadge');
  const count = STATE.alerts.length;
  badge.textContent     = count;
  badge.style.display   = count > 0 ? 'flex' : 'none';

  const list     = document.getElementById('alertsList');
  const noAlerts = document.getElementById('noAlerts');
  list.querySelectorAll('.alert-item').forEach(el => el.remove());

  if (STATE.alerts.length === 0) { noAlerts.style.display = 'flex'; return; }
  noAlerts.style.display = 'none';

  STATE.alerts.slice(0, 10).forEach(a => {
    const div     = document.createElement('div');
    div.className = `alert-item alert-${a.type}`;
    const t       = a.time ? new Date(a.time) : new Date();
    const timeStr = `${String(t.getHours()).padStart(2,'0')}:${String(t.getMinutes()).padStart(2,'0')}:${String(t.getSeconds()).padStart(2,'0')}`;
    div.innerHTML = `
      <span class="alert-icon">${a.icon}</span>
      <div class="alert-text">
        <strong>${a.title}</strong>
        <span>${a.detail}</span>
      </div>
      <span class="alert-time">${timeStr}</span>
    `;
    list.appendChild(div);
  });
}

// =============================================
//  CHARTS
// =============================================
let chartAir, chartTempHumid, chartLight;

function initCharts() {
  Chart.defaults.color       = '#3d5a80';
  Chart.defaults.borderColor = 'rgba(37,99,235,0.08)';
  Chart.defaults.font.family = "'Inter', sans-serif";

  const commonOpts = {
    responsive  : true,
    animation   : { duration: 400 },
    interaction : { mode: 'index', intersect: false },
    plugins: {
      legend : { labels: { boxWidth: 10, padding: 14, font: { size: 11 } } },
      tooltip: { backgroundColor: 'rgba(255,255,255,0.97)', borderColor: 'rgba(37,99,235,0.25)', borderWidth: 1, padding: 10, titleColor: '#0f2040', bodyColor: '#3d5a80', titleFont: { size: 11 }, bodyFont: { size: 11 } }
    },
    scales: {
      x: { grid: { color: 'rgba(255,255,255,0.04)' }, ticks: { maxRotation: 0, font: { size: 10 } } },
      y: { grid: { color: 'rgba(255,255,255,0.04)' }, ticks: { font: { size: 10 } } }
    }
  };

  chartAir = new Chart(document.getElementById('chartAir'), {
    type: 'line',
    data: { labels: [], datasets: [{ label: 'MQ-135 (ppm)', data: [], borderColor: '#8b5cf6', backgroundColor: 'rgba(139,92,246,0.1)', borderWidth: 2, pointRadius: 2, tension: 0.4, fill: true }] },
    options: { ...commonOpts, scales: { ...commonOpts.scales, y: { ...commonOpts.scales.y, min: 0, max: 1000 } } }
  });

  chartTempHumid = new Chart(document.getElementById('chartTempHumid'), {
    type: 'line',
    data: { labels: [], datasets: [
      { label: 'Suhu (°C)',       data: [], borderColor: '#f97316', backgroundColor: 'rgba(249,115,22,0.1)', borderWidth: 2, pointRadius: 2, tension: 0.4, fill: false, yAxisID: 'yTemp' },
      { label: 'Kelembapan (%)',  data: [], borderColor: '#3b82f6', backgroundColor: 'rgba(59,130,246,0.1)',  borderWidth: 2, pointRadius: 2, tension: 0.4, fill: false, yAxisID: 'yHumid' }
    ]},
    options: { ...commonOpts, scales: { x: commonOpts.scales.x,
      yTemp  : { type: 'linear', position: 'left',  grid: { color: 'rgba(255,255,255,0.04)' }, ticks: { color: '#f97316', font: { size: 10 } }, min: 15, max: 45 },
      yHumid : { type: 'linear', position: 'right', grid: { display: false },                  ticks: { color: '#3b82f6', font: { size: 10 } }, min: 0,  max: 100 }
    }}
  });

  chartLight = new Chart(document.getElementById('chartLight'), {
    type: 'bar',
    data: { labels: [], datasets: [{ label: 'Cahaya (lux)', data: [], backgroundColor: 'rgba(245,158,11,0.3)', borderColor: '#f59e0b', borderWidth: 1, borderRadius: 4 }] },
    options: { ...commonOpts, scales: { ...commonOpts.scales, y: { ...commonOpts.scales.y, min: 0, max: 1050 } } }
  });
}

function updateCharts() {
  const { history } = STATE;
  chartAir.data.labels = [...history.labels];
  chartAir.data.datasets[0].data = [...history.mq135];
  chartAir.update('none');
  document.getElementById('chartAirVal').textContent = (history.mq135.at(-1) ?? '--') + ' ppm';

  chartTempHumid.data.labels = [...history.labels];
  chartTempHumid.data.datasets[0].data = [...history.temperature];
  chartTempHumid.data.datasets[1].data = [...history.humidity];
  chartTempHumid.update('none');
  document.getElementById('chartTempVal').textContent = (history.temperature.at(-1) ?? '--') + ' °C / ' + (history.humidity.at(-1) ?? '--') + '%';

  chartLight.data.labels = [...history.labels];
  chartLight.data.datasets[0].data = [...history.light];
  chartLight.update('none');
  document.getElementById('chartLightVal').textContent = (history.light.at(-1) ?? '--') + ' lux';
}

// =============================================
//  MAIN UPDATE LOOP (Demo Mode)
// =============================================
function updateDashboard() {
  if (!STATE.realMode) {
    simulateSensors();
    pushHistory();
  }
  if (STATE.autoMode && !STATE.realMode) {
    applyAutoMode();
  }
  const score  = getAirQualityScore(STATE.sensors.mq135, STATE.sensors.temperature, STATE.sensors.humidity);
  const alerts = checkAlerts();
  updateOverview(score, alerts);
  updateMQ135();
  updateDHT11();
  updateBH1750();
  updateControls();
  updateAlertsLog(alerts);
  updateCharts();
}

// =============================================
//  EVENT LISTENERS
// =============================================

// Sidebar
const sidebar  = document.getElementById('sidebar');
const overlay  = document.getElementById('sidebarOverlay');
const hamburger= document.getElementById('hamburgerBtn');
hamburger?.addEventListener('click', () => { sidebar.classList.toggle('open'); overlay.classList.toggle('open'); });
overlay?.addEventListener('click',   () => { sidebar.classList.remove('open'); overlay.classList.remove('open'); });

// Nav
document.querySelectorAll('.nav-item').forEach(item => {
  item.addEventListener('click', e => {
    e.preventDefault();
    document.querySelectorAll('.nav-item').forEach(n => n.classList.remove('active'));
    item.classList.add('active');
    const el = document.querySelector(`.${item.id.replace('nav-', 'section-')}`);
    if (el) el.scrollIntoView({ behavior: 'smooth', block: 'start' });
    sidebar.classList.remove('open'); overlay.classList.remove('open');
  });
});

// Refresh
document.getElementById('refreshBtn')?.addEventListener('click', () => {
  applyHistoryRange(window._currentRange || '1h');
  updateDashboard();
});

// Alert banner close
document.getElementById('alertBannerClose')?.addEventListener('click', () => {
  document.getElementById('alertBanner').style.display = 'none';
});

// Clear alerts
document.getElementById('clearAlertsBtn')?.addEventListener('click', () => {
  STATE.alerts = []; STATE.alertCount = 0; updateAlertsLog([]);
});

// Mode kontrol: AUTO (Fuzzy 18 Rule) vs MANUAL (Web) — diproteksi login
window.setControlMode = function(mode, shouldPublish = true) {
  if (shouldPublish && !STATE.isAuthenticated) {
    openAuthModal(mode);
    return;
  }

  const isAuto = (mode === 'auto');
  STATE.autoMode = isAuto;

  const authBtn = document.getElementById('btnAuthToggle');
  if (authBtn) {
    authBtn.classList.toggle('unlocked', STATE.isAuthenticated);
    authBtn.textContent = STATE.isAuthenticated ? '🔓 Kunci Kontrol' : '🔒 Login Kontrol';
  }

  document.getElementById('btnModeAuto')?.classList.toggle('active', isAuto);
  document.getElementById('btnModeManual')?.classList.toggle('active', !isAuto);
  document.getElementById('btnModeManual')?.classList.toggle('active-manual', !isAuto);

  const banner = document.getElementById('modeStatusInfo');
  if (banner) {
    if (!STATE.isAuthenticated) {
      banner.className = 'mode-status-banner mode-locked';
      banner.innerHTML = `🔒 <strong>Kontrol Terkunci</strong> — Saat ini perangkat di mode <strong>${isAuto ? 'Auto (Fuzzy 18 Rule)' : 'Manual'}</strong>. Klik <strong>Login Kontrol</strong> atau tombol mode untuk masuk dengan username &amp; password.`;
    } else if (isAuto) {
      banner.className = 'mode-status-banner mode-auto';
      banner.innerHTML = '🤖 <strong>Mode Otomatis (Fuzzy 18 Rule)</strong> aktif — aktuator mengikuti hasil perhitungan sensor. Pilih <strong>Manual</strong> untuk mengendalikan kipas, servo, dan buzzer sendiri.';
    } else {
      banner.className = 'mode-status-banner mode-manual';
      banner.innerHTML = '🕹️ <strong>Mode Manual</strong> aktif — kamu bebas menyalakan/mematikan <strong>Kipas</strong>, <strong>Servo</strong>, dan <strong>Buzzer</strong> dari tombol di bawah. Sensor tetap dipantau.';
    }
  }

  // Kunci semua kontrol jika mode Auto ATAU belum login
  const controlsLocked = isAuto || !STATE.isAuthenticated;
  const controlIds = [
    'fanToggle', 'fanSpeed1', 'fanSpeed2', 'fanSpeed3',
    'servoToggle', 'servoCloseBtn', 'servoOpenBtn', 'servoSlider',
    'buzzerToggle'
  ];
  controlIds.forEach(id => {
    const el = document.getElementById(id);
    if (el) el.disabled = controlsLocked;
  });

  ['fanCard', 'servoCard', 'buzzerCard'].forEach(id => {
    document.getElementById(id)?.classList.toggle('control-locked', controlsLocked);
  });

  const autoCard = document.getElementById('autoStatusCard');
  if (autoCard) autoCard.style.opacity = isAuto ? '1' : '0.55';
  const autoDesc = document.getElementById('autoStatusDesc');
  if (autoDesc) autoDesc.textContent = isAuto ? 'Fuzzy Sugeno 18 Rule aktif' : 'Dijeda — kontrol manual aktif';

  if (shouldPublish) {
    STATE.lastModeChangeTs = Date.now();
    publishControl('mode', { mode });
  }
  updateControls();
};

// Event modal login
document.getElementById('authForm')?.addEventListener('submit', function (e) {
  e.preventDefault();
  const username = document.getElementById('authUsername').value.trim().toLowerCase();
  const password = document.getElementById('authPassword').value;
  const candidateKey = sha256(`${username}:${password}`).slice(0, 16);
  const verify = sha256(candidateKey);

  if (verify === AUTH_VERIFY_HASH) {
    STATE.isAuthenticated = true;
    STATE.controlKey      = candidateKey;
    try { sessionStorage.setItem(AUTH_STORAGE_KEY, candidateKey); } catch (_) {}
    const nextMode = STATE.pendingMode;
    closeAuthModal();
    if (nextMode) {
      window.setControlMode(nextMode, true);
    } else {
      window.setControlMode(STATE.autoMode ? 'auto' : 'manual', false);
    }
  } else {
    const errEl = document.getElementById('authError');
    if (errEl) {
      errEl.textContent = 'Username atau password salah!';
      errEl.style.display = 'block';
    }
    const passEl = document.getElementById('authPassword');
    if (passEl) {
      passEl.value = '';
      passEl.focus();
    }
  }
});

document.getElementById('authCancelBtn')?.addEventListener('click', closeAuthModal);
document.getElementById('authModal')?.addEventListener('click', function (e) {
  if (e.target === this) closeAuthModal();
});
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && document.getElementById('authModal')?.classList.contains('open')) {
    closeAuthModal();
  }
});
document.getElementById('togglePasswordBtn')?.addEventListener('click', () => {
  const passEl = document.getElementById('authPassword');
  if (!passEl) return;
  passEl.type = passEl.type === 'password' ? 'text' : 'password';
});

// Fan toggle
document.getElementById('fanToggle')?.addEventListener('change', function () {
  if (!STATE.autoMode && STATE.isAuthenticated) {
    STATE.fan.on = this.checked;
    STATE.lastManualCmdTs = Date.now();
    publishControl('fan', { status: this.checked ? 'on' : 'off', speed: STATE.fan.speed });
    updateControls();
  }
});

// Fan speed
window.setFanSpeed = function(speed) {
  if (!STATE.autoMode && STATE.isAuthenticated) {
    STATE.fan.speed = speed;
    STATE.fan.on = true;
    STATE.lastManualCmdTs = Date.now();
    publishControl('fan', { status: 'on', speed });
    updateControls();
  }
};

// Servo toggle
document.getElementById('servoToggle')?.addEventListener('change', function () {
  if (!STATE.autoMode && STATE.isAuthenticated) {
    STATE.servo.on = this.checked;
    STATE.servo.angle = this.checked ? (STATE.servo.angle > 0 ? STATE.servo.angle : 90) : 0;
    STATE.lastManualCmdTs = Date.now();
    publishControl('servo', { status: this.checked ? 'on' : 'off', angle: STATE.servo.angle });
    updateControls();
  }
});

// Servo preset (Tutup 0° / Buka 90°)
window.setServoPreset = function(angle) {
  if (!STATE.autoMode && STATE.isAuthenticated) {
    STATE.servo.angle = angle;
    STATE.servo.on = angle > 0;
    STATE.lastManualCmdTs = Date.now();
    publishControl('servo', { status: angle > 0 ? 'on' : 'off', angle });
    updateControls();
  }
};

// Servo slider: preview saat digeser, kirim MQTT saat dilepas
window.previewServoAngle = function(val) {
  if (!STATE.autoMode && STATE.isAuthenticated) {
    document.getElementById('servoAngleVal').textContent = val + '°';
  } else {
    document.getElementById('servoSlider').value = STATE.servo.angle;
  }
};

window.commitServoAngle = function(val) {
  if (!STATE.autoMode && STATE.isAuthenticated) {
    const angle = parseInt(val, 10);
    STATE.servo.angle = angle;
    STATE.servo.on = angle > 0;
    STATE.lastManualCmdTs = Date.now();
    publishControl('servo', { status: angle > 0 ? 'on' : 'off', angle });
    updateControls();
  }
};

// Buzzer toggle
document.getElementById('buzzerToggle')?.addEventListener('change', function () {
  if (!STATE.autoMode && STATE.isAuthenticated) {
    STATE.buzzer.on = this.checked;
    STATE.lastManualCmdTs = Date.now();
    publishControl('buzzer', { status: this.checked ? 'on' : 'off' });
    updateControls();
  }
});

// Time range filter — filter riwayat lokal
window._currentRange = '1h';
window.setTimeRange  = function(range) {
  window._currentRange = range;
  document.querySelectorAll('.time-btn').forEach(b => b.classList.remove('active-time'));
  document.getElementById(`time${range}`)?.classList.add('active-time');
  applyHistoryRange(range);
  updateCharts();
};

// =============================================
//  INIT
// =============================================
document.addEventListener('DOMContentLoaded', () => {
  initCharts();

  // Muat riwayat real sebelumnya dari localStorage jika ada
  const hasSavedHistory = loadHistoryFromStorage();
  if (hasSavedHistory) {
    const last = STATE.rawHistory[STATE.rawHistory.length - 1];
    STATE.sensors.mq135       = last.mq135;
    STATE.sensors.temperature = last.temperature;
    STATE.sensors.humidity    = last.humidity;
    STATE.sensors.light       = last.light;
    applyHistoryRange(window._currentRange || '1h');
  } else {
    // Pre-fill demo data sementara menunggu ESP32
    for (let i = 0; i < 10; i++) { simulateSensors(); pushHistory(); }
  }
  // Pulihkan sesi login jika ada, lalu set mode awal ke Auto (Fuzzy)
  restoreAuthSession();
  setControlMode('auto', false);
  updateDashboard();

  // Koneksi langsung ke HiveMQ via WebSocket Secure (WSS)
  connectMQTT();

  // Demo mode: update setiap 3 detik (berhenti otomatis saat data real ESP32 masuk)
  setInterval(() => {
    if (!STATE.realMode) updateDashboard();
  }, 3000);

  console.log('%c🌬️ AirCare IoT Dashboard Ready', 'color: #06b6d4; font-size: 14px; font-weight: bold;');
  console.log('%cMQTT WSS aktif → wss://broker.hivemq.com:8884/mqtt', 'color: #94a3b8; font-size: 12px;');
  console.log('%cDemo mode aktif — menunggu data dari ESP32...', 'color: #f59e0b; font-size: 12px;');
});

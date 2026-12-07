const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion,
  downloadMediaMessage
} = require('@whiskeysockets/baileys');
const pino = require('pino');
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { execFile } = require('child_process');
const { pipeline } = require('stream/promises');
const { Readable } = require('stream');

process.on('uncaughtException', (err) => console.error('[UNCAUGHT]', err.message));
process.on('unhandledRejection', (err) => console.error('[UNHANDLED]', err?.message || err));

// ============================================================
// 👑 قائمة الأرقام الإضافية (تندمج تلقائياً مع سيكرت ALLOWED_PHONES)
// ============================================================
const INITIAL_ALLOWED_NUMBERS = [];

const ADMIN_PHONE = (process.env.ADMIN_PHONE || '').replace(/\D/g, '');
const ENV_ALLOWED = (process.env.ALLOWED_PHONES || '')
  .split(/[,;\s]+/)
  .map((n) => n.replace(/\D/g, ''))
  .filter(Boolean);

const PORT = process.env.PORT || 7860;
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('WhatsApp Iraqi Media & AI Bot is Running 24/7!');
}).listen(PORT, () => console.log('Health server listening on port', PORT));

const DATA_DIR = path.join(__dirname, 'data');
const SESSION_DIR = path.join(DATA_DIR, 'wa_session');
const USERS_DIR = path.join(DATA_DIR, 'users');
const ALLOWED_FILE = path.join(DATA_DIR, 'allowed_users.json');

fs.mkdirSync(SESSION_DIR, { recursive: true });
fs.mkdirSync(USERS_DIR, { recursive: true });

function readJson(filePath, fallback) {
  try {
    if (fs.existsSync(filePath)) {
      return JSON.parse(fs.readFileSync(filePath, 'utf8'));
    }
  } catch (_) {}
  return fallback;
}

function writeJson(filePath, data) {
  try {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    fs.writeFileSync(filePath, JSON.stringify(data, null, 2));
  } catch (_) {}
}

let allowedUsers = Array.from(
  new Set([
    ...(ADMIN_PHONE ? [ADMIN_PHONE] : []),
    ...ENV_ALLOWED,
    ...INITIAL_ALLOWED_NUMBERS.map((n) => String(n).replace(/\D/g, '')).filter(Boolean),
    ...readJson(ALLOWED_FILE, [])
  ])
);
writeJson(ALLOWED_FILE, allowedUsers);

function normalizePhone(jidOrNumber) {
  return String(jidOrNumber || '').split('@')[0].split(':')[0].replace(/\D/g, '');
}

function isUserAllowed(phone) {
  if (allowedUsers.length === 0) return true;
  return allowedUsers.includes(phone);
}

function isAdminUser(phone) {
  if (ADMIN_PHONE) return phone === ADMIN_PHONE;
  return allowedUsers[0] === phone;
}

function getUserDir(phone) {
  const dir = path.join(USERS_DIR, phone);
  fs.mkdirSync(dir, { recursive: true });
  return dir;
}

function getUserYtCookiesPath(phone) {
  const p = path.join(getUserDir(phone), 'yt_cookies.txt');
  return fs.existsSync(p) ? p : null;
}

function getUserTtCookiesPath(phone) {
  const p = path.join(getUserDir(phone), 'tt_cookies.txt');
  return fs.existsSync(p) ? p : null;
}

function getUserState(phone) {
  return readJson(path.join(getUserDir(phone), 'state.json'), {
    chatMode: false,
    chatHistory: [],
    subscriptions: [],
    unsubscribedIds: [],
    interests: { channels: [], history: [] },
    seenReels: [],
    searchCache: { results: [], offset: 0, query: '', mode: 'search' },
    pendingMenu: null,
    reelsQueue: { yt: [], tt: [] }
  });
}

function saveUserState(phone, state) {
  writeJson(path.join(getUserDir(phone), 'state.json'), state);
}

function appendChatHistory(phone, role, content) {
  const st = getUserState(phone);
  if (!Array.isArray(st.chatHistory)) st.chatHistory = [];
  st.chatHistory.push({ role, text: String(content || '').slice(0, 600) });
  st.chatHistory = st.chatHistory.slice(-12);
  saveUserState(phone, st);
}

function recordUserInterest(phone, title, channel = '') {
  const st = getUserState(phone);
  if (!st.interests) st.interests = { channels: [], history: [] };
  if (title) {
    st.interests.history = [title, ...st.interests.history.filter((t) => t !== title)].slice(0, 25);
  }
  if (channel) {
    st.interests.channels = [channel, ...st.interests.channels.filter((c) => c !== channel)].slice(0, 20);
  }
  saveUserState(phone, st);
}

const CHROME_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

function parseNetscapeCookiesForBrowser(filePath) {
  if (!filePath || !fs.existsSync(filePath)) return [];
  const lines = fs.readFileSync(filePath, 'utf8').split('\n');
  const cookies = [];
  for (const line of lines) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#')) continue;
    const parts = trimmed.split('\t');
    if (parts.length < 7) continue;
    const domain = parts[0].trim();
    const cookiePath = parts[2].trim() || '/';
    const secure = parts[3].trim().toUpperCase() === 'TRUE';
    const expNum = Number(parts[4].trim());
    const name = parts[5].trim();
    const value = parts[6].trim();
    if (!domain || !name) continue;
    cookies.push({
      name,
      value,
      domain,
      path: cookiePath,
      secure,
      httpOnly: false,
      ...(expNum > 0 ? { expires: expNum } : {})
    });
  }
  return cookies;
}

function buildCookieHeader(filePath, domainFilter) {
  if (!filePath || !fs.existsSync(filePath)) return '';
  const lines = fs.readFileSync(filePath, 'utf8').split('\n');
  const pairs = [];
  for (const line of lines) {
    if (!line || line.startsWith('#')) continue;
    const parts = line.split('\t');
    if (parts.length >= 7 && parts[0].includes(domainFilter)) {
      pairs.push(`${parts[5].trim()}=${parts[6].trim()}`);
    }
  }
  return pairs.join('; ');
}

let sharedBrowser = null;
async function getPlaywrightBrowser() {
  if (sharedBrowser && sharedBrowser.isConnected()) return sharedBrowser;
  const { chromium } = require('playwright');
  sharedBrowser = await chromium.launch({
    headless: true,
    args: [
      '--no-sandbox',
      '--disable-setuid-sandbox',
      '--disable-dev-shm-usage',
      '--disable-blink-features=AutomationControlled'
    ]
  });
  return sharedBrowser;
}

const BASE_YTDLP_ARGS = [
  '--no-warnings',
  '--no-playlist',
  '--force-ipv4',
  '--socket-timeout', '15',
  '--retries', '3',
  '--fragment-retries', '3',
  '--concurrent-fragments', '4',
  '--js-runtimes', 'node'
];

function execCmd(bin, args, timeoutMs = 1000 * 60 * 12) {
  return new Promise((resolve, reject) => {
    execFile(bin, args, { maxBuffer: 1024 * 1024 * 35, timeout: timeoutMs }, (err, stdout, stderr) => {
      if (err) {
        const cleanErr = (stderr || err.message || '')
          .split('\n')
          .filter((l) => !l.startsWith('WARNING:'))
          .join('\n')
          .trim();
        return reject(new Error(cleanErr || err.message));
      }
      resolve(stdout);
    });
  });
}

function runYtDlp(args, { phone = '', cookieType = 'yt', extraArgs = [], timeoutMs = 1000 * 60 * 12 } = {}) {
  let cookieArgs = [];
  if (phone) {
    if (cookieType === 'yt') {
      const ytPath = getUserYtCookiesPath(phone);
      if (ytPath) cookieArgs = ['--cookies', ytPath];
    } else if (cookieType === 'tt') {
      const ttPath = getUserTtCookiesPath(phone);
      if (ttPath) cookieArgs = ['--cookies', ttPath];
    }
  }
  return execCmd('yt-dlp', [...BASE_YTDLP_ARGS, ...cookieArgs, ...extraArgs, ...args], timeoutMs);
}

async function askGemini(prompt, { model = 'gemini-2.5-flash', jsonMode = false, timeoutMs = 25000, inlineFile = null } = {}) {
  const apiKey = (process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey) return null;

  const parts = [];
  if (inlineFile && inlineFile.base64 && inlineFile.mimeType) {
    parts.push({
      inlineData: {
        mimeType: inlineFile.mimeType,
        data: inlineFile.base64
      }
    });
  }
  parts.push({ text: prompt });

  const callModel = async (targetModel) => {
    const url = `https://generativelanguage.googleapis.com/v1beta/models/${targetModel}:generateContent?key=${encodeURIComponent(apiKey)}`;
    const body = {
      contents: [{ parts }],
      generationConfig: {
        temperature: 0.25,
        ...(jsonMode ? { responseMimeType: 'application/json' } : {})
      }
    };

    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs)
    });

    if (!res.ok) return null;
    const data = await res.json();
    return (data?.candidates?.[0]?.content?.parts?.[0]?.text || '').trim() || null;
  };

  try {
    const primary = await callModel(model);
    if (primary) return primary;
    if (model !== 'gemini-2.5-flash') {
      return await callModel('gemini-2.5-flash');
    }
    return null;
  } catch (_) {
    return null;
  }
}

// =========================================================================
// 🧠 العقل المركزي (Gemini AI): البوابة الوحيدة لأي محادثة أو رابط أو طلب بحث
// =========================================================================
async function understandUserMessageWithGemini(rawText, { isAdmin = false, chatHistory = [] } = {}) {
  if (!process.env.GEMINI_API_KEY) return null;

  const historyText = chatHistory.length
    ? chatHistory.map((m) => `${m.role === 'user' ? 'المستخدم' : 'المساعد'}: ${m.text}`).join('\n')
    : 'لا يوجد سجل سابق';

  const systemPrompt =
    `أنت مساعد ذكي شخصي متطور جداً على واتساب، تتحدث بأسلوب بشري طبيعي، ودود، ومحترف باللهجة العراقية المهذبة (أو بالإنجليزية إذا كان السؤال دراسياً أو برمجياً). أنت تطوّر أسلوبك وتفهم سياق المستخدم من سجل المحادثة.\n\n` +
    `⚠️ قواعد صارمة جداً يجب الالتزام بها:\n` +
    `1. لا تقم بالبحث في يوتيوب أو تيك توك أبداً عند التحيات أو الأسئلة العامة أو الكلام الغامض (مثل: "هلو"، "شلونك"، "اريد اسألك"، "شنو رأيك"). في هذه الحالات أرجع action="chat_reply" ورد كإنسان طبيعي.\n` +
    `2. إذا طلب المستخدم البحث عن فيديو أو أغنية أو مقطع (مثل: "اريد فيديو فلان"، "دورلي اغنية كذا"):\n` +
    `   - إذا **لم يذكر المنصة صراحةً** (لم يقل يوتيوب أو تيك توك): أرجع action="ask_search_platform" وضع اسم البحث المنظف في target، واكتب في reply سؤالاً لطيفاً يطلب منه اختيار المنصة برقم (*1* يوتيوب أو *2* تيك توك).\n` +
    `   - إذا **ذكر يوتيوب صراحةً** (مثل: "ابحث بيوتيوب عن..."): أرجع action="search_youtube" وضع اسم البحث في target.\n` +
    `   - إذا **ذكر تيك توك صراحةً** (مثل: "ابحث بتيك توك عن..."): أرجع action="search_tiktok" وضع اسم البحث في target.\n` +
    `3. إذا كانت الرسالة غامضة أو غير مفهومة، أرجع action="chat_reply" واطلب منه التوضيح أو اختيار رقم من القائمة (اكتب *قائمه* لعرض الخيارات).\n\n` +
    `الأوامر (action) المتاحة فقط:\n` +
    `- "main_menu": طلب القائمة الرئيسية، المنيو، البداية، أو عرض الخدمات (مثل: قائمة، قائمه، القائمة، ابدأ، منيو، شنو خدماتك).\n` +
    `- "reels_menu": طلب ريلز، شورتس، أو مقاطع قصيرة (platform: "yt" أو "tt" أو "ask").\n` +
    `- "recommendations": طلب مقترحات يوتيوب على ذوقه.\n` +
    `- "subscriptions_list": طلب عرض القنوات المشترك بها أو إدارتها أو إلغاء الاشتراك من قناة.\n` +
    `- "subscriptions_check": طلب فحص القنوات لمعرفة الفيديوهات الجديدة.\n` +
    `- "subscribe_channel": طلب الاشتراك بقناة محددة (ضع اسم القناة في target).\n` +
    `- "unsubscribe_channel": طلب إلغاء الاشتراك من قناة محددة بالاسم أو الرقم (ضع الاسم أو الرقم في target).\n` +
    `- "pdf_help": الاستفسار عن ترجمة الملازم والصور إلى PDF.\n` +
    `- "cookies_help": الاستفسار عن طريقة رفع كوكيز يوتيوب أو تيك توك.\n` +
    `- "bot_status": الاستفسار عن حالة البوت وحسابه.\n` +
    `- "admin_add_phone": (للأدمن فقط) إضافة رقم جديد (الأرقام فقط في target).\n` +
    `- "admin_del_phone": (للأدمن فقط) حذف رقم (الأرقام فقط في target).\n` +
    `- "admin_list_phones": (للأدمن فقط) عرض الأرقام المسموح لها.\n` +
    `- "ask_search_platform": طلب بحث بدون تحديد المنصة (ضع اسم البحث في target، والسؤال المرقم في reply).\n` +
    `- "search_youtube": طلب بحث مؤكد في يوتيوب (ضع اسم البحث في target).\n` +
    `- "search_tiktok": طلب بحث مؤكد في تيك توك (ضع اسم البحث في target).\n` +
    `- "chat_reply": أي محادثة عادية، تحية، سؤال دراسي/برمجي/عام، أو استفسار غير واضح (اكتب الرد البشري الذكي في reply).\n\n` +
    `سجل المحادثة الأخيرة:\n${historyText}\n\n` +
    `معلومات: المستخدم أدمن=${isAdmin}\n` +
    `أرجع JSON فقط بهذا الشكل:\n` +
    `{"action":"...","target":"","platform":"ask","reply":""}\n\n` +
    `رسالة المستخدم الحالية: "${rawText}"`;

  const rawJson = await askGemini(systemPrompt, {
    model: 'gemini-2.5-pro',
    jsonMode: true,
    timeoutMs: 18000
  });

  if (!rawJson) return null;
  try {
    return JSON.parse(rawJson);
  } catch (_) {
    return null;
  }
}

async function analyzeLinkWithGemini(url, surroundingText = '') {
  if (!process.env.GEMINI_API_KEY) {
    return {
      linkType: 'unknown',
      summary: 'رابط خارجي',
      isAmbiguous: true
    };
  }

  const prompt =
    `حلل هذا الرابط والنص المرافق له وأرجع JSON فقط:\n` +
    `{"linkType":"youtube_video"|"youtube_short"|"tiktok"|"social_video"|"direct_file"|"unknown","summary":"وصف قصير بالعربي لنوع الرابط","isAmbiguous":true|false}\n` +
    `- اجعل isAmbiguous=true إذا كان الرابط غير واضح أو صفحة عامة أو شككت في نوعه.\n` +
    `الرابط: ${url}\nالنص المرافق: ${surroundingText}`;

  const raw = await askGemini(prompt, { model: 'gemini-2.5-flash', jsonMode: true, timeoutMs: 10000 });
  if (raw) {
    try {
      return JSON.parse(raw);
    } catch (_) {}
  }
  return { linkType: 'unknown', summary: 'رابط غير محدد النوع', isAmbiguous: true };
}

function cleanup(targets) {
  const list = Array.isArray(targets) ? targets : [targets];
  for (const f of list) {
    if (f && fs.existsSync(f)) {
      try { fs.unlinkSync(f); } catch (_) {}
    }
  }
}

function formatDuration(sec) {
  if (!sec || isNaN(sec)) return 'غير محدد';
  const total = Math.floor(sec);
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  if (h > 0) return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  return `${m}:${String(s).padStart(2, '0')}`;
}

function secToHms(totalSec) {
  const t = Math.max(0, Math.floor(totalSec));
  const h = Math.floor(t / 3600);
  const m = Math.floor((t % 3600) / 60);
  const s = t % 60;
  return `${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
}

function normalizeTimestamp(ts) {
  const parts = ts.trim().split(':').map((p) => p.padStart(2, '0'));
  if (parts.length === 2) return `00:${parts[0]}:${parts[1]}`;
  if (parts.length === 3) return `${parts[0]}:${parts[1]}:${parts[2]}`;
  return ts;
}

function formatViews(numOrText) {
  if (!numOrText) return 'غير متوفر';
  if (typeof numOrText === 'string' && isNaN(Number(numOrText))) {
    return numOrText.trim();
  }
  const n = Number(numOrText);
  if (isNaN(n) || n <= 0) return 'غير متوفر';
  if (n >= 1_000_000_000) return `${(n / 1_000_000_000).toFixed(1)}B مشاهدة`;
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M مشاهدة`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K مشاهدة`;
  return `${n} مشاهدة`;
}

// =========================================================================
// 🕒 تنسيق وقت نزول الفيديو الحقيقي مثل يوتيوب بالضبط (قبل ساعة، قبل أسبوع، منذ 1 شهر...)
// =========================================================================
function normalizeRelativeUploadText(rawStr) {
  if (!rawStr) return '';
  let s = String(rawStr).trim();
  // تحويل صيغ يوتيوب الإنجليزية أو المختصرة إلى صيغة عربية واضحة
  const enMatch = s.match(/(\d+)\s*(second|minute|hour|day|week|month|year)s?\s*ago/i);
  if (enMatch) {
    const val = parseInt(enMatch[1], 10);
    const unit = enMatch[2].toLowerCase();
    if (unit === 'second') return 'قبل لحظات';
    if (unit === 'minute') return val === 1 ? 'قبل دقيقة' : val === 2 ? 'قبل دقيقتين' : val <= 10 ? `قبل ${val} دقائق` : `قبل ${val} دقيقة`;
    if (unit === 'hour') return val === 1 ? 'قبل ساعة' : val === 2 ? 'قبل ساعتين' : val <= 10 ? `قبل ${val} ساعات` : `قبل ${val} ساعة`;
    if (unit === 'day') return val === 1 ? 'قبل يوم' : val === 2 ? 'قبل يومين' : `قبل ${val} أيام`;
    if (unit === 'week') return val === 1 ? 'قبل أسبوع' : val === 2 ? 'قبل أسبوعين' : `قبل ${val} أسابيع`;
    if (unit === 'month') return val === 1 ? 'منذ 1 شهر' : val === 2 ? 'منذ شهرين' : val <= 10 ? `منذ ${val} أشهر` : `منذ ${val} شهر`;
    if (unit === 'year') return val === 1 ? 'قبل سنة' : val === 2 ? 'قبل سنتين' : val <= 10 ? `قبل ${val} سنوات` : `قبل ${val} سنة`;
  }
  if (s === 'قبل شهر') return 'منذ 1 شهر';
  return s;
}

function formatUploadDateExact(v) {
  if (v.publishedText) {
    const cleanRel = normalizeRelativeUploadText(v.publishedText);
    if (cleanRel) return cleanRel;
  }

  let uploadMs = 0;
  if (v.timestamp && !isNaN(v.timestamp)) {
    uploadMs = Number(v.timestamp) * 1000;
  } else if (v.release_timestamp && !isNaN(v.release_timestamp)) {
    uploadMs = Number(v.release_timestamp) * 1000;
  } else if (v.upload_date && /^\d{8}$/.test(String(v.upload_date))) {
    const s = String(v.upload_date);
    uploadMs = Date.UTC(Number(s.slice(0, 4)), Number(s.slice(4, 6)) - 1, Number(s.slice(6, 8)));
  } else if (v.published) {
    const parsed = Date.parse(v.published);
    if (!isNaN(parsed)) uploadMs = parsed;
  }

  if (!uploadMs) {
    return v.is_live ? '🔴 بث مباشر الآن' : 'غير محدد';
  }

  const d = new Date(uploadMs);
  const monthsAr = ['يناير', 'فبراير', 'مارس', 'أبريل', 'مايو', 'يونيو', 'يوليو', 'أغسطس', 'سبتمبر', 'أكتوبر', 'نوفمبر', 'ديسمبر'];
  const exactStr = `${d.getUTCDate()} ${monthsAr[d.getUTCMonth()]} ${d.getUTCFullYear()}`;

  const diffSec = Math.max(0, Math.floor((Date.now() - uploadMs) / 1000));
  const mins = Math.floor(diffSec / 60);
  const hours = Math.floor(diffSec / 3600);
  const days = Math.floor(diffSec / 86400);
  const weeks = Math.floor(days / 7);
  const months = Math.floor(days / 30);
  const years = Math.floor(days / 365);

  let rel = '';
  if (diffSec < 60) rel = 'قبل لحظات';
  else if (mins < 60) rel = mins === 1 ? 'قبل دقيقة' : mins === 2 ? 'قبل دقيقتين' : mins <= 10 ? `قبل ${mins} دقائق` : `قبل ${mins} دقيقة`;
  else if (hours < 24) rel = hours === 1 ? 'قبل ساعة' : hours === 2 ? 'قبل ساعتين' : hours <= 10 ? `قبل ${hours} ساعات` : `قبل ${hours} ساعة`;
  else if (days < 7) rel = days === 1 ? 'قبل يوم' : days === 2 ? 'قبل يومين' : `قبل ${days} أيام`;
  else if (days < 30) rel = weeks === 1 ? 'قبل أسبوع' : weeks === 2 ? 'قبل أسبوعين' : `قبل ${weeks} أسابيع`;
  else if (months < 12) rel = months === 1 ? 'منذ 1 شهر' : months === 2 ? 'منذ شهرين' : months <= 10 ? `منذ ${months} أشهر` : `منذ ${months} شهر`;
  else rel = years === 1 ? 'قبل سنة' : years === 2 ? 'قبل سنتين' : years <= 10 ? `قبل ${years} سنوات` : `قبل ${years} سنة`;

  return `${rel} (${exactStr})`;
}

// =========================================================================
// 1. محلل وساحب أي رابط ملف بالعالم (لحد 2GB كامل بدون تقسيم في واتساب)
// =========================================================================
function extractFilenameFromHeaders(res, fallbackUrl) {
  const disp = res.headers.get('content-disposition') || '';
  let fileName = '';

  const utfMatch = disp.match(/filename\*=UTF-8''([^;]+)/i);
  if (utfMatch) {
    try { fileName = decodeURIComponent(utfMatch[1].trim()); } catch (_) {}
  }
  if (!fileName) {
    const stdMatch = disp.match(/filename="?([^";]+)"?/i);
    if (stdMatch) {
      try { fileName = decodeURIComponent(stdMatch[1].trim()); } catch (_) { fileName = stdMatch[1].trim(); }
    }
  }
  if (!fileName) {
    try {
      const parsedUrl = new URL(res.url || fallbackUrl);
      const base = decodeURIComponent(path.basename(parsedUrl.pathname) || '');
      if (base && base !== 'download' && base !== 'file') fileName = base;
    } catch (_) {}
  }

  fileName = (fileName || 'downloaded_file').replace(/[\\/:*?"<>|]/g, '_');

  const ct = (res.headers.get('content-type') || '').toLowerCase();
  if (!path.extname(fileName)) {
    if (ct.includes('android.package-archive') || ct.includes('vnd.android')) fileName += '.apk';
    else if (ct.includes('zip')) fileName += '.zip';
    else if (ct.includes('pdf')) fileName += '.pdf';
    else if (ct.includes('rar')) fileName += '.rar';
    else if (ct.includes('7z')) fileName += '.7z';
    else if (ct.includes('msword') || ct.includes('wordprocessingml')) fileName += '.docx';
    else if (ct.includes('presentationml')) fileName += '.pptx';
    else if (ct.includes('spreadsheetml')) fileName += '.xlsx';
    else if (ct.includes('octet-stream')) fileName += '.bin';
    else if (ct.includes('mp4')) fileName += '.mp4';
    else if (ct.includes('mpeg') || ct.includes('mp3')) fileName += '.mp3';
  }

  return fileName;
}

function getMimeByExtension(fileName) {
  const ext = path.extname(fileName).toLowerCase();
  const map = {
    '.apk': 'application/vnd.android.package-archive',
    '.pdf': 'application/pdf',
    '.zip': 'application/zip',
    '.rar': 'application/x-rar-compressed',
    '.7z': 'application/x-7z-compressed',
    '.docx': 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    '.pptx': 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
    '.xlsx': 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    '.mp4': 'video/mp4',
    '.mp3': 'audio/mpeg',
    '.exe': 'application/x-msdownload',
    '.ipa': 'application/octet-stream'
  };
  return map[ext] || 'application/octet-stream';
}

async function sendLocalFileToWhatsApp(sock, jid, tempFile, fileName) {
  const sizeMB = fs.statSync(tempFile).size / (1024 * 1024);
  if (sizeMB > 1950) {
    await sock.sendMessage(jid, {
      text: `⚠️ حجم الملف (${sizeMB.toFixed(1)} MB) يتجاوز حد واتساب الأقصى للمستندات (2 GB).`
    });
    return;
  }

  await sock.sendMessage(jid, {
    document: { url: tempFile },
    fileName,
    mimetype: getMimeByExtension(fileName),
    caption: `📦 *${fileName}*\n💾 الحجم: ${sizeMB.toFixed(2)} MB`
  });
}

async function tryAnalyzeAndDownloadAnyFile(sock, jid, rawUrl) {
  let targetUrl = rawUrl.trim();

  const pdUserMatch = targetUrl.match(/^https?:\/\/pixeldrain\.com\/u\/([a-zA-Z0-9_-]+)/i);
  if (pdUserMatch) {
    targetUrl = `https://pixeldrain.com/api/file/${pdUserMatch[1]}?download`;
  }

  const gdriveMatch = targetUrl.match(/drive\.google\.com\/file\/d\/([a-zA-Z0-9_-]+)/i);
  if (gdriveMatch) {
    targetUrl = `https://drive.usercontent.google.com/download?id=${gdriveMatch[1]}&export=download&confirm=t`;
  }

  try {
    const res = await fetch(targetUrl, {
      redirect: 'follow',
      headers: { 'User-Agent': CHROME_UA, 'Accept': '*/*' },
      signal: AbortSignal.timeout(30000)
    });

    if (res.ok && res.body) {
      const cType = (res.headers.get('content-type') || '').toLowerCase();
      const cDisp = (res.headers.get('content-disposition') || '').toLowerCase();
      const isHtmlPage = cType.includes('text/html') && !cDisp.includes('attachment') && !cDisp.includes('filename=');

      if (!isHtmlPage) {
        const fileName = extractFilenameFromHeaders(res, targetUrl);
        const tempFile = `/tmp/wa_dl_${Date.now()}_${fileName}`;
        await sock.sendMessage(jid, { text: `📥 جاي أحلّل وأسحب الملف الكامل:\n*${fileName}* ...` });

        try {
          await pipeline(Readable.fromWeb(res.body), fs.createWriteStream(tempFile));
          await sendLocalFileToWhatsApp(sock, jid, tempFile, fileName);
          cleanup(tempFile);
          return true;
        } catch (dlErr) {
          cleanup(tempFile);
          throw dlErr;
        }
      } else {
        const htmlText = await res.text().catch(() => '');
        const directLinkMatch =
          htmlText.match(/href="(https?:\/\/download\d*\.mediafire\.com\/[^"]+)"/i) ||
          htmlText.match(/href="(https?:\/\/[^"]+\.(?:apk|zip|rar|7z|pdf|ipa|exe|mp4|mp3)[^"]*)"/i);

        if (directLinkMatch && directLinkMatch[1]) {
          return tryAnalyzeAndDownloadAnyFile(sock, jid, directLinkMatch[1]);
        }
      }
    }
  } catch (err) {
    console.error('[WA_FETCH_FILE_ERR]', err.message);
  }

  let context = null;
  await sock.sendMessage(jid, { text: '🌐 جاي أفتح الرابط بالمتصفح لسحب الملف...' });
  try {
    const browser = await getPlaywrightBrowser();
    context = await browser.newContext({ userAgent: CHROME_UA, acceptDownloads: true });
    const page = await context.newPage();

    const downloadPromise = page.waitForEvent('download', { timeout: 25000 }).catch(() => null);
    await page.goto(targetUrl, { waitUntil: 'domcontentloaded', timeout: 25000 }).catch(() => {});

    let download = await downloadPromise;
    if (!download) {
      const btn = page.locator('a[download], a[href*="download"], button:has-text("Download"), a:has-text("Download")').first();
      if (await btn.count().catch(() => 0)) {
        const dl2 = page.waitForEvent('download', { timeout: 20000 }).catch(() => null);
        await btn.click().catch(() => {});
        download = await dl2;
      }
    }

    if (download) {
      const suggestedName = (download.suggestedFilename() || 'downloaded_file').replace(/[\\/:*?"<>|]/g, '_');
      const tempFile = `/tmp/wa_br_${Date.now()}_${suggestedName}`;
      await download.saveAs(tempFile);
      await sendLocalFileToWhatsApp(sock, jid, tempFile, suggestedName);
      cleanup(tempFile);
      return true;
    }
  } catch (brErr) {
    console.error('[WA_BROWSER_FILE_ERR]', brErr.message);
  } finally {
    if (context) await context.close().catch(() => {});
  }

  return false;
}

// =========================================================================
// 2. نظام ترجمة الملازم والصور الذكي (مباشر + مختلط + ملخص) وإخراج PDF
// =========================================================================
function escapeHtml(str) {
  return String(str || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function detectIsArabic(text) {
  const arChars = (text.match(/[\u0600-\u06FF]/g) || []).length;
  const enChars = (text.match(/[a-zA-Z]/g) || []).length;
  return arChars >= enChars;
}

async function generateFormattedPdfFromSections(sections, { mode, targetLang, docTitle, outPdfPath }) {
  const blocksHtml = sections.map((sec) => {
    const heading = sec.heading ? `<div class="sec-title">${escapeHtml(sec.heading)}</div>` : '';
    const origDir = detectIsArabic(sec.original) ? 'rtl' : 'ltr';
    const transDir = detectIsArabic(sec.translated) ? 'rtl' : 'ltr';

    if (mode === 'bilingual') {
      return `
        <div class="card">
          ${heading}
          <div class="orig-box" dir="${origDir}">${escapeHtml(sec.original).replace(/\n/g, '<br>')}</div>
          <div class="trans-box" dir="${transDir}">${escapeHtml(sec.translated).replace(/\n/g, '<br>')}</div>
        </div>
      `;
    }

    return `
      <div class="card">
        ${heading}
        <div class="single-box" dir="${transDir}">${escapeHtml(sec.translated).replace(/\n/g, '<br>')}</div>
      </div>
    `;
  }).join('\n');

  const subtitleLabel =
    mode === 'bilingual'
      ? 'الترجمة المختلطة (النص الأصلي مع الترجمة أسفله)'
      : mode === 'summary'
        ? `الملخص المترجم (${targetLang === 'ar' ? 'العربية' : 'English'})`
        : `الترجمة الكاملة (${targetLang === 'ar' ? 'العربية' : 'English'})`;

  const htmlContent = `<!DOCTYPE html>
<html lang="ar">
<head>
<meta charset="UTF-8">
<style>
  @import url('https://fonts.googleapis.com/css2?family=Tajawal:wght@400;500;700&display=swap');
  * { box-sizing: border-box; }
  body {
    font-family: 'Tajawal', 'DejaVu Sans', Arial, sans-serif;
    margin: 0;
    padding: 24px 28px;
    color: #111827;
    background: #ffffff;
    line-height: 1.75;
    font-size: 14.5px;
  }
  .header {
    border-bottom: 3px solid #065f46;
    padding-bottom: 12px;
    margin-bottom: 20px;
    text-align: center;
  }
  .header h1 {
    margin: 0 0 6px 0;
    font-size: 20px;
    color: #065f46;
  }
  .header p {
    margin: 0;
    font-size: 13px;
    color: #4b5563;
  }
  .card {
    margin-bottom: 16px;
    padding: 12px 14px;
    border: 1px solid #e5e7eb;
    border-radius: 8px;
    page-break-inside: avoid;
    background: #fafafa;
  }
  .sec-title {
    font-weight: 700;
    font-size: 15.5px;
    color: #0f172a;
    margin-bottom: 8px;
    border-bottom: 1px dashed #cbd5e1;
    padding-bottom: 4px;
  }
  .orig-box {
    color: #1f2937;
    font-weight: 500;
    padding-bottom: 8px;
    margin-bottom: 8px;
    border-bottom: 1px solid #d1fae5;
  }
  .trans-box {
    color: #065f46;
    background: #ecfdf5;
    padding: 8px 10px;
    border-radius: 6px;
    border-right: 3px solid #10b981;
  }
  .single-box {
    color: #111827;
  }
</style>
</head>
<body>
  <div class="header">
    <h1>${escapeHtml(docTitle)}</h1>
    <p>${escapeHtml(subtitleLabel)}</p>
  </div>
  ${blocksHtml}
</body>
</html>`;

  const browser = await getPlaywrightBrowser();
  const page = await browser.newPage();
  try {
    await page.setContent(htmlContent, { waitUntil: 'networkidle', timeout: 25000 }).catch(() => {});
    await page.pdf({
      path: outPdfPath,
      format: 'A4',
      printBackground: true,
      margin: { top: '16mm', bottom: '16mm', left: '14mm', right: '14mm' }
    });
  } finally {
    await page.close().catch(() => {});
  }
}

async function processDocumentTranslationJob(sock, jid, docJob, { mode, targetLang }) {
  await sock.sendMessage(jid, {
    text: '⏳ جاي أقرأ الملزمة وأترجمها بدقة عالية وأولّد ملف PDF منسق، انتظر لحظات...'
  });

  const outPdfPath = `/tmp/wa_translated_${Date.now()}.pdf`;
  try {
    const fileBuf = fs.readFileSync(docJob.localPath);
    const base64Data = fileBuf.toString('base64');

    const langInstruction =
      targetLang === 'en'
        ? 'Translate into clear, accurate academic English.'
        : 'ترجم إلى اللغة العربية الأكاديمية الفصيحة والواضحة مع الحفاظ على المصطلحات العلمية الدقيقة.';

    const modeInstruction =
      mode === 'summary'
        ? `لخّص أهم الأفكار والتعاريف والقوانين والنقاط الجوهرية في هذا المستند بشكل منظم ومرتب، ثم قدّم الترجمة (${langInstruction}).`
        : mode === 'bilingual'
          ? `قسّم محتوى المستند إلى فقرات أو مقاطع متسلسلة منطقياً. لكل مقطع ضع النص الأصلي باللغة الأم كما هو تماماً في حقل "original"، وضع ترجمته الدقيقة والمطابقة له في حقل "translated" (${langInstruction}). لا تحذف أي فقرة.`
          : `استخرج كل محتوى المستند بالكامل فقرة بفقرة وترجمه ترجمة دقيقة وشاملة (${langInstruction}).`;

    const prompt =
      `أنت مترجم أكاديمي محترف متخصص في ترجمة الملازم الجامعية والكتب العلمية.\n` +
      `${modeInstruction}\n\n` +
      `أرجع النتيجة بصيغة JSON فقط بهذا الهيكل الصارم بدون أي نص إضافي:\n` +
      `{"title":"عنوان مناسب للملف","sections":[{"heading":"عنوان فرعي إن وجد أو فارغ","original":"النص الأصلي باللغة الأم","translated":"النص المترجم"}]}`;

    const aiJsonRaw = await askGemini(prompt, {
      model: 'gemini-2.5-pro',
      jsonMode: true,
      timeoutMs: 90000,
      inlineFile: {
        base64: base64Data,
        mimeType: docJob.mimeType
      }
    });

    if (!aiJsonRaw) {
      throw new Error('لم يصل رد من نموذج الترجمة، تأكد أن حجم الملف أقل من 20MB.');
    }

    let parsed;
    try {
      parsed = JSON.parse(aiJsonRaw);
    } catch (_) {
      const cleaned = aiJsonRaw.replace(/^```json\s*/i, '').replace(/```$/i, '').trim();
      parsed = JSON.parse(cleaned);
    }

    const sections = Array.isArray(parsed?.sections) ? parsed.sections : [];
    if (!sections.length) {
      throw new Error('تعذر استخراج النصوص من هذه الملزمة.');
    }

    const docTitle = parsed.title || docJob.fileName || 'الملف المترجم';
    await generateFormattedPdfFromSections(sections, {
      mode,
      targetLang,
      docTitle,
      outPdfPath
    });

    const suffix =
      mode === 'bilingual'
        ? 'مختلط_اصلي_ومترجم'
        : mode === 'summary'
          ? `ملخص_${targetLang === 'ar' ? 'عربي' : 'انكليزي'}`
          : `مترجم_${targetLang === 'ar' ? 'عربي' : 'انكليزي'}`;

    const cleanBase = path.parse(docJob.fileName || 'document').name.replace(/[\\/:*?"<>|]/g, '_');
    const finalPdfName = `${cleanBase}_${suffix}.pdf`;

    await sock.sendMessage(jid, {
      document: { url: outPdfPath },
      fileName: finalPdfName,
      mimetype: 'application/pdf',
      caption:
        `✅ *تمت ترجمة الملزمة وتجهيز ملف PDF بنجاح!*\n` +
        `📄 الملف: *${finalPdfName}*\n` +
        `📑 عدد المقاطع: ${sections.length}`
    });
  } catch (err) {
    console.error('[WA_DOC_TRANS_ERR]', err.message);
    await sock.sendMessage(jid, {
      text: `❌ صار خلل أثناء ترجمة الملف:\n${err.message.slice(0, 220)}\n\n💡 تأكد أن الملف بصيغة PDF أو صورة واضحة وحجمه أقل من 20 ميجابايت.`
    });
  } finally {
    cleanup(outPdfPath);
  }
}

// =========================================================================
// 3. دوال اليوتيوب الغنية بالصور والمشاهدات والأوقات الدقيقة + الريلز + القنوات
// =========================================================================
async function getVideoDurationSec(filePath) {
  try {
    const out = await execCmd('ffprobe', [
      '-v', 'error',
      '-show_entries', 'format=duration',
      '-of', 'default=noprint_wrappers=1:nokey=1',
      filePath
    ], 15000);
    return parseFloat(out.trim()) || 0;
  } catch (_) {
    return 0;
  }
}

async function splitVideoFile(inputPath, segmentSec, idPrefix) {
  const pattern = `/tmp/wa_part_${idPrefix}_%03d.mp4`;
  await execCmd('ffmpeg', [
    '-y',
    '-i', inputPath,
    '-c', 'copy',
    '-map', '0',
    '-f', 'segment',
    '-segment_time', String(segmentSec),
    '-reset_timestamps', '1',
    '-movflags', '+faststart',
    pattern
  ], 1000 * 60 * 6);

  return fs.readdirSync('/tmp')
    .filter((f) => f.startsWith(`wa_part_${idPrefix}_`) && f.endsWith('.mp4'))
    .sort()
    .map((f) => `/tmp/${f}`);
}

function mapVideoItem(v) {
  const vidId = v.id;
  return {
    id: vidId,
    url: v.webpage_url || v.url || (vidId?.length === 11 ? `https://www.youtube.com/watch?v=${vidId}` : ''),
    title: v.title || 'بدون عنوان',
    duration: v.duration || 0,
    durationText: v.durationText || '',
    uploader: v.uploader || v.channel || v.creator || 'YouTube',
    channelId: v.channel_id || v.channelId || '',
    timestamp: v.timestamp || v.release_timestamp || 0,
    upload_date: v.upload_date || '',
    published: v.published || '',
    publishedText: v.publishedText || '',
    viewCount: v.view_count || v.viewCount || 0,
    viewCountText: v.viewCountText || '',
    thumbnail: v.thumbnail || (vidId?.length === 11 ? `https://i.ytimg.com/vi/${vidId}/hqdefault.jpg` : ''),
    is_live: Boolean(v.is_live)
  };
}

function extractBalancedJsonObject(str, startIdx) {
  let depth = 0;
  let inString = false;
  let escapeNext = false;
  for (let i = startIdx; i < str.length; i++) {
    const ch = str[i];
    if (escapeNext) {
      escapeNext = false;
      continue;
    }
    if (ch === '\\') {
      escapeNext = true;
      continue;
    }
    if (ch === '"') {
      inString = !inString;
      continue;
    }
    if (!inString) {
      if (ch === '{') depth++;
      else if (ch === '}') {
        depth--;
        if (depth === 0) return str.slice(startIdx, i + 1);
      }
    }
  }
  return null;
}

function collectVideoRenderers(obj, out = [], seen = new Set()) {
  if (!obj || typeof obj !== 'object') return out;
  if (Array.isArray(obj)) {
    for (const item of obj) collectVideoRenderers(item, out, seen);
    return out;
  }
  if (obj.videoRenderer && obj.videoRenderer.videoId) {
    const vr = obj.videoRenderer;
    const vid = vr.videoId;
    if (vid.length === 11 && !seen.has(vid)) {
      seen.add(vid);
      const title = (vr.title?.runs || []).map((r) => r.text).join('') || vr.title?.simpleText || 'بدون عنوان';
      const uploader = vr.ownerText?.runs?.[0]?.text || vr.longBylineText?.runs?.[0]?.text || 'YouTube';
      const channelId = vr.ownerText?.runs?.[0]?.navigationEndpoint?.browseEndpoint?.browseId || '';
      const publishedText = vr.publishedTimeText?.simpleText || '';
      const viewCountText = vr.viewCountText?.simpleText || vr.shortViewCountText?.simpleText || '';
      const durationText = vr.lengthText?.simpleText || '';
      out.push(mapVideoItem({
        id: vid,
        title,
        uploader,
        channelId,
        publishedText,
        viewCountText,
        durationText,
        thumbnail: `https://i.ytimg.com/vi/${vid}/hqdefault.jpg`,
        is_live: !durationText && !publishedText
      }));
    }
  }
  for (const val of Object.values(obj)) {
    collectVideoRenderers(val, out, seen);
  }
  return out;
}

async function fetchYouTubeEntries(ytTarget, limit = 10, phone = '', extraPlaylistArgs = []) {
  const parseLines = (raw) => {
    const seen = new Set();
    return raw
      .trim()
      .split('\n')
      .map((line) => { try { return JSON.parse(line); } catch (_) { return null; } })
      .filter((v) => {
        if (!v || !v.id || v.id.length !== 11 || !v.title) return false;
        if (seen.has(v.id)) return false;
        seen.add(v.id);
        return true;
      })
      .slice(0, limit)
      .map(mapVideoItem);
  };

  if (extraPlaylistArgs.length === 0) {
    try {
      const raw = await runYtDlp([
        ytTarget,
        '--dump-json',
        '--skip-download',
        '--ignore-errors'
      ], { phone, cookieType: 'yt', timeoutMs: 30000 });
      const items = parseLines(raw);
      if (items.length > 0) return items;
    } catch (_) {}
  }

  const rawFlat = await runYtDlp([
    ytTarget,
    '--dump-json',
    '--flat-playlist',
    '--ignore-errors',
    ...extraPlaylistArgs
  ], { phone, cookieType: 'yt', timeoutMs: 25000 });
  return parseLines(rawFlat);
}

// بحث يوتيوب غني يجلب الصورة المصغرة + المشاهدات + وقت النشر الدقيق (قبل ساعة، قبل أسبوع، منذ 1 شهر...)
async function searchYouTubeRich(query, limit = 8, phone = '') {
  try {
    const ytCookieFile = getUserYtCookiesPath(phone);
    const cookieHeader = ytCookieFile ? buildCookieHeader(ytCookieFile, 'youtube.com') : '';
    const url = `https://www.youtube.com/results?search_query=${encodeURIComponent(query)}&hl=ar&gl=IQ`;
    const res = await fetch(url, {
      headers: {
        'User-Agent': CHROME_UA,
        'Accept-Language': 'ar,en-US;q=0.9,en;q=0.8',
        ...(cookieHeader ? { 'Cookie': cookieHeader } : {})
      },
      signal: AbortSignal.timeout(15000)
    });

    if (res.ok) {
      const html = await res.text();
      const marker = 'var ytInitialData = ';
      const idx = html.indexOf(marker);
      if (idx !== -1) {
        const jsonStr = extractBalancedJsonObject(html, idx + marker.length);
        if (jsonStr) {
          const data = JSON.parse(jsonStr);
          const richItems = collectVideoRenderers(data);
          if (richItems.length > 0) {
            return richItems.slice(0, limit);
          }
        }
      }
    }
  } catch (err) {
    console.error('[YT_RICH_SEARCH_ERR]', err.message);
  }

  return fetchYouTubeEntries(`ytsearch${limit}:${query}`, limit, phone);
}

// إرسال كل فيديو كبطاقة مستقلة مع صورته الشخصية + العنوان + المشاهدات + وقت النشر الحقيقي
async function sendIndividualVideoCards(sock, jid, items, headerText = '', footerText = '') {
  if (headerText) {
    await sock.sendMessage(jid, { text: headerText });
  }

  for (let i = 0; i < items.length; i++) {
    const v = items[i];
    const num = i + 1;
    const durStr = v.durationText || formatDuration(v.duration);
    const viewsStr = v.viewCountText || formatViews(v.viewCount);
    const timeStr = formatUploadDateExact(v);
    const thumbUrl = v.thumbnail || (v.id?.length === 11 ? `https://i.ytimg.com/vi/${v.id}/hqdefault.jpg` : '');

    const caption =
      `*${num}. ${v.title}*\n` +
      `📺 القناة: ${v.uploader}\n` +
      `👁️ المشاهدات: ${viewsStr}\n` +
      `⏱️ المدة: ${durStr}\n` +
      `📅 النشر: ${timeStr}`;

    try {
      if (thumbUrl) {
        await sock.sendMessage(jid, {
          image: { url: thumbUrl },
          caption
        });
      } else {
        await sock.sendMessage(jid, { text: caption });
      }
    } catch (_) {
      await sock.sendMessage(jid, { text: caption }).catch(() => {});
    }
  }

  if (footerText) {
    await sock.sendMessage(jid, { text: footerText });
  }
}

// =========================================================================
// 🔔 إدارة القنوات المشترك بها (عرضها مرقمة + مزامنة + إلغاء اشتراك نهائي برقم)
// =========================================================================
async function syncYouTubeAccountSubscriptions(phone) {
  const st = getUserState(phone);
  const ytCookieFile = getUserYtCookiesPath(phone);
  if (!ytCookieFile) return st.subscriptions || [];

  const unsubSet = new Set(st.unsubscribedIds || []);
  const existingMap = new Map((st.subscriptions || []).map((s) => [s.channelId, s]));

  try {
    const cookieHeader = buildCookieHeader(ytCookieFile, 'youtube.com');
    const res = await fetch('https://www.youtube.com/feed/channels?hl=ar', {
      headers: {
        'User-Agent': CHROME_UA,
        'Cookie': cookieHeader,
        'Accept-Language': 'ar,en;q=0.9'
      },
      signal: AbortSignal.timeout(15000)
    });

    if (res.ok) {
      const html = await res.text();
      const marker = 'var ytInitialData = ';
      const idx = html.indexOf(marker);
      if (idx !== -1) {
        const jsonStr = extractBalancedJsonObject(html, idx + marker.length);
        if (jsonStr) {
          const data = JSON.parse(jsonStr);
          const scanChannels = (node) => {
            if (!node || typeof node !== 'object') return;
            if (Array.isArray(node)) {
              node.forEach(scanChannels);
              return;
            }
            if (node.channelRenderer && node.channelRenderer.channelId) {
              const chId = node.channelRenderer.channelId;
              const chName = node.channelRenderer.title?.simpleText || node.channelRenderer.title?.runs?.[0]?.text || 'قناة يوتيوب';
              if (!unsubSet.has(chId) && !existingMap.has(chId)) {
                existingMap.set(chId, {
                  channelId: chId,
                  channelName: chName,
                  lastVideoId: '',
                  addedAt: Date.now()
                });
              }
            }
            Object.values(node).forEach(scanChannels);
          };
          scanChannels(data);
        }
      }
    }
  } catch (_) {}

  const merged = Array.from(existingMap.values()).filter((s) => !unsubSet.has(s.channelId));
  st.subscriptions = merged;
  saveUserState(phone, st);
  return merged;
}

async function callYouTubeSubscriptionApi(phone, channelId, actionType = 'subscribe') {
  const ytCookieFile = getUserYtCookiesPath(phone);
  if (!ytCookieFile || !channelId) return false;
  try {
    const cookieLines = fs.readFileSync(ytCookieFile, 'utf8').split('\n');
    const cookiePairs = [];
    let sapisid = '';

    for (const line of cookieLines) {
      if (!line || line.startsWith('#')) continue;
      const parts = line.split('\t');
      if (parts.length >= 7 && parts[0].includes('youtube.com')) {
        const name = parts[5].trim();
        const val = parts[6].trim();
        cookiePairs.push(`${name}=${val}`);
        if (name === 'SAPISID' || name === '__Secure-3PAPISID') sapisid = val;
      }
    }

    if (!sapisid || cookiePairs.length === 0) return false;

    const ts = Math.floor(Date.now() / 1000);
    const origin = 'https://www.youtube.com';
    const hash = crypto.createHash('sha1').update(`${ts} ${sapisid} ${origin}`).digest('hex');

    const endpoint = actionType === 'unsubscribe' ? 'unsubscribe' : 'subscribe';
    const res = await fetch(`https://www.youtube.com/youtubei/v1/subscription/${endpoint}?prettyPrint=false`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Cookie': cookiePairs.join('; '),
        'Authorization': `SAPISIDHASH ${ts}_${hash}`,
        'Origin': origin,
        'X-Origin': origin,
        'User-Agent': CHROME_UA
      },
      body: JSON.stringify({
        context: { client: { clientName: 'WEB', clientVersion: '2.20261101.00.00' } },
        channelIds: [channelId]
      }),
      signal: AbortSignal.timeout(10000)
    });

    return res.ok;
  } catch (_) {
    return false;
  }
}

async function fetchChannelRssVideos(channelId) {
  try {
    const rssUrl = `https://www.youtube.com/feeds/videos.xml?channel_id=${encodeURIComponent(channelId)}`;
    const res = await fetch(rssUrl, { signal: AbortSignal.timeout(10000) });
    if (!res.ok) return [];
    const xml = await res.text();

    const entries = [];
    const entryMatches = xml.match(/<entry>[\s\S]*?<\/entry>/g) || [];
    for (const block of entryMatches) {
      const idMatch = block.match(/<yt:videoId>([^<]+)<\/yt:videoId>/);
      const titleMatch = block.match(/<title>([^<]+)<\/title>/);
      const pubMatch = block.match(/<published>([^<]+)<\/published>/);
      const authorMatch = block.match(/<name>([^<]+)<\/name>/);
      const viewsMatch = block.match(/views="(\d+)"/);
      if (idMatch) {
        const vid = idMatch[1].trim();
        entries.push({
          id: vid,
          title: (titleMatch?.[1] || 'فيديو جديد').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#39;/g, "'"),
          published: pubMatch?.[1] || '',
          uploader: authorMatch?.[1] || '',
          viewCount: viewsMatch ? Number(viewsMatch[1]) : 0,
          thumbnail: `https://i.ytimg.com/vi/${vid}/hqdefault.jpg`
        });
      }
    }
    return entries;
  } catch (_) {
    return [];
  }
}

async function buildYouTubeRecommendations(phone) {
  const st = getUserState(phone);
  const collected = [];
  const seen = new Set();

  const addUnique = (list) => {
    for (const item of list) {
      if (item?.id && !seen.has(item.id)) {
        seen.add(item.id);
        collected.push(item);
      }
    }
  };

  if (getUserYtCookiesPath(phone)) {
    try {
      const ytCookieFile = getUserYtCookiesPath(phone);
      const cookieHeader = buildCookieHeader(ytCookieFile, 'youtube.com');
      const res = await fetch('https://www.youtube.com/?hl=ar&gl=IQ', {
        headers: {
          'User-Agent': CHROME_UA,
          'Cookie': cookieHeader,
          'Accept-Language': 'ar,en-US;q=0.9,en;q=0.8'
        },
        signal: AbortSignal.timeout(15000)
      });
      if (res.ok) {
        const html = await res.text();
        const marker = 'var ytInitialData = ';
        const idx = html.indexOf(marker);
        if (idx !== -1) {
          const jsonStr = extractBalancedJsonObject(html, idx + marker.length);
          if (jsonStr) {
            const homeItems = collectVideoRenderers(JSON.parse(jsonStr));
            addUnique(homeItems.slice(0, 6));
          }
        }
      }
    } catch (_) {}
  }

  for (const sub of (st.subscriptions || []).slice(0, 3)) {
    const rssVids = await fetchChannelRssVideos(sub.channelId);
    addUnique(rssVids.slice(0, 2).map((v) => mapVideoItem({ ...v, uploader: sub.channelName, channel_id: sub.channelId })));
  }

  const seedTopics = [...(st.interests?.history || []).slice(0, 4), ...(st.interests?.channels || []).slice(0, 2)];
  if (seedTopics.length > 0 && collected.length < 5) {
    const aiQueriesRaw = await askGemini(
      `بناءً على اهتمامات المستخدم التالية في يوتيوب: ${seedTopics.join(' | ')}\n` +
      `اقترح عبارة بحث واحدة قصيرة لاكتشاف فيديوهات جديدة تناسب ذوقه. أرجع النص فقط بدون علامات.`,
      { timeoutMs: 8000 }
    );
    if (aiQueriesRaw) {
      const items = await searchYouTubeRich(aiQueriesRaw, 5, phone);
      addUnique(items);
    }
  }

  if (collected.length < 5) {
    const fallbackItems = await searchYouTubeRich('ترند يوتيوب العراق والعرب', 6, phone);
    addUnique(fallbackItems);
  }

  return collected.slice(0, 6);
}

async function fetchYouTubeRealShortsSequence(phone, seenSet) {
  const results = [];
  const added = new Set();
  const ytCookieFile = getUserYtCookiesPath(phone);

  const pushShort = (id, title = 'YouTube Short', uploader = 'YouTube Shorts', channelId = '') => {
    if (!id || id.length !== 11 || seenSet.has(id) || added.has(id)) return;
    added.add(id);
    results.push({ id, url: `https://www.youtube.com/shorts/${id}`, title, uploader, channelId, duration: 0 });
  };

  try {
    const cookieHeader = ytCookieFile ? buildCookieHeader(ytCookieFile, 'youtube.com') : '';
    const res = await fetch('https://www.youtube.com/shorts', {
      headers: {
        'User-Agent': CHROME_UA,
        'Referer': 'https://www.youtube.com/',
        'Accept-Language': 'ar,en-US;q=0.9,en;q=0.8',
        ...(cookieHeader ? { 'Cookie': cookieHeader } : {})
      },
      redirect: 'follow',
      signal: AbortSignal.timeout(15000)
    });

    const finalUrl = res.url || '';
    const firstMatch = finalUrl.match(/\/shorts\/([a-zA-Z0-9_-]{11})/);
    if (firstMatch) pushShort(firstMatch[1]);

    const html = await res.text();
    const apiKeyMatch = html.match(/"INNERTUBE_API_KEY":"([^"]+)"/);
    const seqMatches = [...html.matchAll(/"reelWatchEndpoint":\{"videoId":"([a-zA-Z0-9_-]{11})"[^}]*?"params":"([^"]+)"/g)];
    for (const m of seqMatches) pushShort(m[1]);

    const firstParams = seqMatches[0]?.[2];
    if (apiKeyMatch && firstParams) {
      const seqRes = await fetch(`https://www.youtube.com/youtubei/v1/reel/reel_watch_sequence?key=${apiKeyMatch[1]}&prettyPrint=false`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'User-Agent': CHROME_UA,
          'Referer': finalUrl || 'https://www.youtube.com/shorts',
          'Origin': 'https://www.youtube.com',
          ...(cookieHeader ? { 'Cookie': cookieHeader } : {})
        },
        body: JSON.stringify({
          context: { client: { clientName: 'WEB', clientVersion: '2.20261101.00.00', hl: 'ar', gl: 'IQ' } },
          sequenceParams: firstParams
        }),
        signal: AbortSignal.timeout(12000)
      });

      if (seqRes.ok) {
        const seqJson = await seqRes.json();
        for (const ent of seqJson?.entries || []) {
          const ep = ent?.command?.reelWatchEndpoint;
          if (ep?.videoId) {
            const titleText = ep?.overlay?.reelPlayerOverlayRenderer?.reelPlayerHeaderSupportedRenderers?.reelPlayerHeaderRenderer?.reelTitleText?.runs?.[0]?.text || 'YouTube Short';
            const channelText = ep?.overlay?.reelPlayerOverlayRenderer?.reelPlayerHeaderSupportedRenderers?.reelPlayerHeaderRenderer?.channelTitleText?.runs?.[0]?.text || 'YouTube Shorts';
            pushShort(ep.videoId, titleText, channelText);
          }
        }
      }
    }
  } catch (_) {}

  if (results.length < 4) {
    const st = getUserState(phone);
    for (const sub of (st.subscriptions || []).slice(0, 3)) {
      try {
        const chShorts = await fetchYouTubeEntries(`https://www.youtube.com/channel/${sub.channelId}/shorts`, 5, phone, ['--playlist-end', '5']);
        for (const s of chShorts) pushShort(s.id, s.title, sub.channelName, sub.channelId);
      } catch (_) {}
    }
  }

  return results;
}

async function fetchTikTokForYouFeed(phone, seenSet) {
  const results = [];
  const added = new Set();
  const ttCookieFile = getUserTtCookiesPath(phone);

  const pushTikTok = (id, author, desc, directVideoUrl = '') => {
    const cleanId = String(id || '').trim();
    if (!cleanId || seenSet.has(cleanId) || added.has(cleanId)) return;
    added.add(cleanId);
    const cleanAuthor = (author || 'tiktok').replace(/^@/, '');
    results.push({
      id: cleanId,
      url: `https://www.tiktok.com/@${cleanAuthor}/video/${cleanId}`,
      title: (desc || 'مقطع تيك توك').slice(0, 140),
      uploader: `@${cleanAuthor}`,
      directVideoUrl,
      duration: 0
    });
  };

  let context = null;
  try {
    const browser = await getPlaywrightBrowser();
    context = await browser.newContext({
      userAgent: CHROME_UA,
      viewport: { width: 1280, height: 800 },
      locale: 'ar-IQ',
      extraHTTPHeaders: { 'Referer': 'https://www.tiktok.com/', 'Accept-Language': 'ar,en-US;q=0.9,en;q=0.8' }
    });

    if (ttCookieFile) {
      const ttCookies = parseNetscapeCookiesForBrowser(ttCookieFile);
      if (ttCookies.length > 0) await context.addCookies(ttCookies);
    }

    const page = await context.newPage();
    page.on('response', async (response) => {
      try {
        const rUrl = response.url();
        if (rUrl.includes('/api/recommend/item_list') || rUrl.includes('/api/explore/item_list') || rUrl.includes('/api/post/item_list')) {
          const json = await response.json();
          for (const item of json?.itemList || []) {
            pushTikTok(item?.id, item?.author?.uniqueId || item?.author?.nickname, item?.desc, item?.video?.playAddr || item?.video?.downloadAddr || '');
          }
        }
      } catch (_) {}
    });

    const targetFeed = ttCookieFile ? 'https://www.tiktok.com/foryou' : 'https://www.tiktok.com/explore';
    await page.goto(targetFeed, { waitUntil: 'domcontentloaded', timeout: 30000 });
    await page.waitForTimeout(3500);

    for (let i = 0; i < 4; i++) {
      await page.mouse.wheel(0, 1400);
      await page.keyboard.press('ArrowDown').catch(() => {});
      await page.waitForTimeout(1800);

      const domLinks = await page.evaluate(() => {
        return Array.from(document.querySelectorAll('a[href*="/video/"]')).map((a) => ({
          href: a.href,
          text: (a.innerText || a.getAttribute('title') || '').trim()
        }));
      }).catch(() => []);

      for (const link of domLinks) {
        const m = link.href.match(/tiktok\.com\/@([^/]+)\/video\/(\d+)/);
        if (m) pushTikTok(m[2], m[1], link.text || 'مقطع تيك توك');
      }
      if (results.length >= 6) break;
    }
  } catch (err) {
    console.error('[WA_TT_ERR]', err.message);
  } finally {
    if (context) await context.close().catch(() => {});
  }

  return results;
}

async function searchTikTokVideos(query, phone) {
  const results = [];
  const added = new Set();
  const ttCookieFile = getUserTtCookiesPath(phone);
  let context = null;

  try {
    const browser = await getPlaywrightBrowser();
    context = await browser.newContext({
      userAgent: CHROME_UA,
      viewport: { width: 1280, height: 800 },
      locale: 'ar-IQ',
      extraHTTPHeaders: { 'Referer': 'https://www.tiktok.com/' }
    });
    if (ttCookieFile) {
      const cookies = parseNetscapeCookiesForBrowser(ttCookieFile);
      if (cookies.length) await context.addCookies(cookies);
    }
    const page = await context.newPage();
    page.on('response', async (resp) => {
      try {
        if (resp.url().includes('/api/search/general/full') || resp.url().includes('/api/search/item/full')) {
          const json = await resp.json();
          for (const entry of json?.data || []) {
            const item = entry?.item || entry;
            if (item?.id && !added.has(item.id)) {
              added.add(item.id);
              const author = item.author?.uniqueId || 'tiktok';
              results.push({
                id: item.id,
                url: `https://www.tiktok.com/@${author}/video/${item.id}`,
                title: (item.desc || query).slice(0, 140),
                uploader: `@${author}`,
                viewCount: item.stats?.playCount || 0,
                timestamp: item.createTime || 0,
                thumbnail: item.video?.cover || item.video?.originCover || '',
                duration: item.video?.duration || 0
              });
            }
          }
        }
      } catch (_) {}
    });

    await page.goto(`https://www.tiktok.com/search?q=${encodeURIComponent(query)}`, { waitUntil: 'domcontentloaded', timeout: 25000 });
    await page.waitForTimeout(4500);
  } catch (_) {
  } finally {
    if (context) await context.close().catch(() => {});
  }

  return results.slice(0, 5);
}

async function downloadTikTokReelFile(phone, item, outFile) {
  try {
    await runYtDlp([
      '-f', 'bv*[ext=mp4]+ba[ext=m4a]/b[ext=mp4]/b',
      '--merge-output-format', 'mp4',
      '--add-header', 'Referer:https://www.tiktok.com/',
      '--postprocessor-args', 'ffmpeg:-movflags +faststart',
      '-o', outFile,
      item.url
    ], { phone, cookieType: 'tt', extraArgs: ['--impersonate', 'chrome'], timeoutMs: 90000 });
    if (fs.existsSync(outFile) && fs.statSync(outFile).size > 15000) return true;
  } catch (_) {}

  let context = null;
  try {
    const browser = await getPlaywrightBrowser();
    context = await browser.newContext({ userAgent: CHROME_UA, extraHTTPHeaders: { 'Referer': 'https://www.tiktok.com/' } });
    const ttCookieFile = getUserTtCookiesPath(phone);
    if (ttCookieFile) {
      const ttCookies = parseNetscapeCookiesForBrowser(ttCookieFile);
      if (ttCookies.length) await context.addCookies(ttCookies);
    }

    if (item.directVideoUrl) {
      const apiRes = await context.request.get(item.directVideoUrl, { headers: { 'Referer': 'https://www.tiktok.com/' }, timeout: 45000 });
      if (apiRes.ok()) {
        const buf = await apiRes.body();
        if (buf.length > 15000) {
          fs.writeFileSync(outFile, buf);
          return true;
        }
      }
    }

    const page = await context.newPage();
    let capturedBuffer = null;
    page.on('response', async (resp) => {
      try {
        const ct = resp.headers()['content-type'] || '';
        if (!capturedBuffer && (ct.includes('video/mp4') || resp.url().includes('mime_type=video_mp4'))) {
          const b = await resp.body();
          if (b.length > 30000) capturedBuffer = b;
        }
      } catch (_) {}
    });

    await page.goto(item.url, { waitUntil: 'domcontentloaded', timeout: 25000 });
    await page.waitForTimeout(4000);
    if (capturedBuffer) {
      fs.writeFileSync(outFile, capturedBuffer);
      return true;
    }
  } catch (_) {
  } finally {
    if (context) await context.close().catch(() => {});
  }

  return false;
}

async function sendNextReelWhatsApp(sock, jid, phone, platform) {
  await sock.sendMessage(jid, { text: '⏳ ثواني، جاي أجهزلك المقطع...' });
  const st = getUserState(phone);
  if (!st.reelsQueue) st.reelsQueue = { yt: [], tt: [] };

  if (st.reelsQueue[platform].length === 0) {
    const seenSet = new Set(st.seenReels || []);
    const items = platform === 'yt'
      ? await fetchYouTubeRealShortsSequence(phone, seenSet)
      : await fetchTikTokForYouFeed(phone, seenSet);
    st.reelsQueue[platform].push(...items);
  }

  const item = st.reelsQueue[platform].shift();
  if (!item) {
    saveUserState(phone, st);
    return sock.sendMessage(jid, {
      text: platform === 'tt'
        ? '⚠️ تيك توك حظر جلب فيديوهات جديدة حالياً.\nارفع ملف *tt_cookies.txt* واكتب معاه *كوكيز تيك توك*، أو دز أي رابط تيك توك مباشرة.'
        : '❌ ما لكيت مقاطع Shorts جديدة حالياً، جرّب مرة ثانية.'
    });
  }

  st.seenReels = [item.id, ...(st.seenReels || [])].slice(0, 200);
  st.pendingMenu = {
    type: 'reel_nav',
    platform,
    item
  };
  saveUserState(phone, st);

  const outFile = `/tmp/wa_reel_${Date.now()}.mp4`;
  try {
    const targetUrl = item.url || `https://www.youtube.com/shorts/${item.id}`;
    if (platform === 'yt') {
      await runYtDlp([
        '-f', 'bv*[height<=1280][ext=mp4]+ba[ext=m4a]/b[height<=1280][ext=mp4]/b',
        '--merge-output-format', 'mp4',
        '--add-header', 'Referer:https://www.youtube.com/shorts',
        '--postprocessor-args', 'ffmpeg:-movflags +faststart',
        '-o', outFile,
        targetUrl
      ], { phone, cookieType: 'yt', timeoutMs: 120000 });
    } else {
      const ok = await downloadTikTokReelFile(phone, item, outFile);
      if (!ok) throw new Error('TikTok download failed');
    }

    await sock.sendMessage(jid, {
      video: { url: outFile },
      caption:
        `🎬 ${item.title}\n` +
        `📺 ${item.uploader}\n\n` +
        `👇 رد برقم الاختيار:\n` +
        `*1* ⬅️ المقطع التالي\n` +
        `*2* ⬅️ عجبني هذا المحتوى\n` +
        `*0* ⬅️ رجوع للقائمة الرئيسية`
    });
  } catch (_) {
    cleanup(outFile);
    if (st.reelsQueue[platform].length > 0) {
      return sendNextReelWhatsApp(sock, jid, phone, platform);
    }
    return sock.sendMessage(jid, { text: '⚠️ تعذر تحميل هذا المقطع، دز *1* للمقطع التالي.' });
  } finally {
    cleanup(outFile);
  }
}

async function processMediaDownloadWhatsApp(sock, jid, phone, { url, title = '', uploader = '', quality = '480', splitMode = 'auto', section = '', sectionLabel = '' }) {
  const id = Date.now();
  let outFile = '';
  let splitFiles = [];

  if (title) recordUserInterest(phone, title, uploader);

  const isYouTube = /(?:youtube\.com|youtu\.be)/i.test(url);
  const isKick = /kick\.com/i.test(url);
  const isTikTok = /tiktok\.com/i.test(url);

  const runSmartDownload = async (dlArgs) => {
    if (isKick || isTikTok) {
      try {
        return await runYtDlp(dlArgs, {
          phone,
          cookieType: isTikTok ? 'tt' : 'none',
          extraArgs: [
            '--impersonate', 'chrome',
            ...(isTikTok ? ['--add-header', 'Referer:https://www.tiktok.com/'] : [])
          ]
        });
      } catch (_) {}
    }

    try {
      return await runYtDlp(dlArgs, { phone, cookieType: isYouTube ? 'yt' : 'none' });
    } catch (firstErr) {
      try {
        return await runYtDlp(dlArgs, {
          phone: '',
          cookieType: 'none',
          extraArgs: ['--no-check-certificates', '--impersonate', 'chrome']
        });
      } catch (_) {
        throw firstErr;
      }
    }
  };

  try {
    const label = quality === 'audio' ? 'صوت MP3' : `دقة ${quality}p`;
    const rangeNote = sectionLabel ? ` | ⏱ ${sectionLabel}` : '';
    await sock.sendMessage(jid, { text: `⏳ جاي أحمّل (${label}${rangeNote})، انتظر شوية...` });

    const sectionArgs = section ? ['--download-sections', section] : [];

    if (quality === 'audio') {
      outFile = `/tmp/wa_audio_${id}.mp3`;
      await runSmartDownload([
        ...sectionArgs,
        '-f', 'ba[ext=m4a]/ba/b',
        '-x',
        '--audio-format', 'mp3',
        '--audio-quality', '128K',
        '-o', outFile,
        url
      ]);

      const sizeMB = fs.statSync(outFile).size / (1024 * 1024);
      const safeName = `${(title || 'audio').replace(/[\\/:*?"<>|]/g, '_')}.mp3`;
      await sock.sendMessage(jid, {
        audio: { url: outFile },
        mimetype: 'audio/mpeg',
        fileName: safeName
      });
      await sock.sendMessage(jid, { text: `🎵 ${title || 'تم تحميل الصوت'}${rangeNote} (${sizeMB.toFixed(1)} MB)` });
      return;
    }

    outFile = `/tmp/wa_video_${id}.mp4`;
    const maxH = quality;
    const formatSelector =
      `bv*[height<=${maxH}][vcodec^=avc1]+ba[acodec^=mp4a]/` +
      `bv*[height<=${maxH}][ext=mp4]+ba[ext=m4a]/` +
      `bv*[height<=${maxH}]+ba/` +
      `b[height<=${maxH}]/` +
      `bv*+ba/b`;

    await runSmartDownload([
      ...sectionArgs,
      '-f', formatSelector,
      '--merge-output-format', 'mp4',
      '--remux-video', 'mp4',
      '--postprocessor-args', 'ffmpeg:-movflags +faststart',
      '-o', outFile,
      url
    ]);

    const sizeMB = fs.statSync(outFile).size / (1024 * 1024);
    const durationSec = await getVideoDurationSec(outFile);
    const safeTitle = (title || 'video').replace(/[\\/:*?"<>|]/g, '_');

    if (splitMode === 'split' && durationSec > 1800) {
      splitFiles = await splitVideoFile(outFile, 1800, id);
      for (let i = 0; i < splitFiles.length; i++) {
        const partPath = splitFiles[i];
        const partMB = fs.statSync(partPath).size / (1024 * 1024);
        const payload = partMB <= 60
          ? { video: { url: partPath }, caption: `🎬 ${title || 'فيديو'} — الجزء ${i + 1} من ${splitFiles.length} [${maxH}p] (${partMB.toFixed(1)} MB)` }
          : { document: { url: partPath }, fileName: `${safeTitle}_part${i + 1}.mp4`, mimetype: 'video/mp4', caption: `🎬 ${title || 'فيديو'} — الجزء ${i + 1} من ${splitFiles.length} [${maxH}p] (${partMB.toFixed(1)} MB)` };
        await sock.sendMessage(jid, payload);
      }
      cleanup(splitFiles);
      return;
    }

    if (sizeMB <= 60) {
      await sock.sendMessage(jid, {
        video: { url: outFile },
        caption: `✅ ${title || 'تم التحميل'}${rangeNote} [${maxH}p] (${sizeMB.toFixed(1)} MB)`
      });
    } else {
      await sock.sendMessage(jid, {
        document: { url: outFile },
        fileName: `${safeTitle}.mp4`,
        mimetype: 'video/mp4',
        caption: `✅ ${title || 'تم التحميل كامل بدون تقسيم'}${rangeNote} [${maxH}p] (${sizeMB.toFixed(1)} MB)`
      });
    }
  } catch (err) {
    console.error('[WA_DL_ERR]', err.message);
    const aiExplain = await askGemini(
      `فشل تحميل هذا الرابط: ${url}\nالخطأ: ${err.message.slice(0, 350)}\n` +
      `اشرح للمستخدم باللهجة العراقية في سطرين فقط سبب الفشل واقترح حلاً بديلاً.`
    );
    const reasonText = aiExplain ? `\n\n🤖 السبب: ${aiExplain}` : '';
    await sock.sendMessage(jid, { text: `❌ ما كدرت أحمّل هذا الرابط:\n${err.message.slice(0, 200)}${reasonText}` });
  } finally {
    cleanup(outFile);
  }
}

async function checkAllUsersSubscriptions(sock, targetPhone = null) {
  const phonesToCheck = targetPhone ? [targetPhone] : allowedUsers;
  let totalNew = 0;

  for (const phone of phonesToCheck) {
    const st = getUserState(phone);
    const subs = st.subscriptions || [];
    if (!subs.length) continue;

    let userNew = 0;
    const jid = `${phone}@s.whatsapp.net`;

    for (const sub of subs) {
      const videos = await fetchChannelRssVideos(sub.channelId);
      if (!videos.length) continue;

      const latest = videos[0];
      if (!sub.lastVideoId) {
        sub.lastVideoId = latest.id;
        continue;
      }

      if (latest.id !== sub.lastVideoId) {
        sub.lastVideoId = latest.id;
        userNew++;
        totalNew++;

        const videoUrl = `https://www.youtube.com/watch?v=${latest.id}`;
        st.pendingMenu = {
          type: 'video_options',
          url: videoUrl,
          title: latest.title,
          uploader: sub.channelName || latest.uploader
        };

        const caption =
          `🔔 *إشعار من اشتراكاتك (فيديو جديد)*\n` +
          `📺 القناة: *${sub.channelName || latest.uploader}*\n` +
          `📌 العنوان: *${latest.title}*\n` +
          `👁️ المشاهدات: ${formatViews(latest.viewCount)}\n` +
          `📅 النشر: ${formatUploadDateExact(latest)}\n` +
          `🔗 الرابط: ${videoUrl}\n\n` +
          `👇 للتحميل الفوري رد برقم:\n` +
          `*1* ⬅️ تحميل 480p | *2* ⬅️ تحميل 720p HD | *3* ⬅️ صوت MP3`;

        try {
          await sock.sendMessage(jid, {
            image: { url: latest.thumbnail || `https://i.ytimg.com/vi/${latest.id}/hqdefault.jpg` },
            caption
          });
        } catch (_) {
          await sock.sendMessage(jid, { text: caption }).catch(() => {});
        }
      }
    }

    saveUserState(phone, st);
    if (targetPhone && userNew === 0) {
      await sock.sendMessage(jid, {
        text: `✅ فحصت كل قنواتك (${subs.length} قناة)، ماكو شي جديد نازل هسه.`
      }).catch(() => {});
    }
  }

  return totalNew;
}

function getMainMenuText(phone) {
  const hasYt = Boolean(getUserYtCookiesPath(phone));
  const hasTt = Boolean(getUserTtCookiesPath(phone));
  return (
    `🏠 *القائمة الرئيسية — بوت الواتساب الذكي*\n` +
    `🍪 كوكيزك: يوتيوب (${hasYt ? '✅' : '❌'}) | تيك توك (${hasTt ? '✅' : '❌'})\n\n` +
    `👇 اختار رقم أو سولف وياي بأي لهجة:\n` +
    `*1* ⬅️ 🎬 ريلز وشورتس (يوتيوب وتيك توك)\n` +
    `*2* ⬅️ 📺 مقترحات يوتيوب على ذوقك (بالصور)\n` +
    `*3* ⬅️ 🔔 القنوات المشترك بها وإدارتها\n` +
    `*4* ⬅️ 💬 دردشة ذكية مع جمناي\n` +
    `*5* ⬅️ 📄 شرح ترجمة الملازم والصور إلى PDF\n` +
    `*6* ⬅️ 🍪 طريقة رفع كوكيزك الخاص\n` +
    `*7* ⬅️ 🟢 فحص حالة البوت وحسابك\n\n` +
    `💡 *ملاحظة:* أي رسالة تكتبها يحللها جمناي أولاً، وأي بحث أو رابط يحتاج تأكيدك بالرقم قبل التنفيذ.`
  );
}

// =========================================================================
// 4. تشغيل اتصال WhatsApp Baileys مع بوابة Gemini AI الشاملة
// =========================================================================
let pairingCodeRequested = false;
const msgRetryCounterCache = new Map();
const sentMessagesStore = new Map();

async function startWhatsAppBot() {
  const { state, saveCreds } = await useMultiFileAuthState(SESSION_DIR);
  const { version } = await fetchLatestBaileysVersion();

  const sock = makeWASocket({
    version,
    logger: pino({ level: 'silent' }),
    printQRInTerminal: false,
    auth: state,
    browser: ['Ubuntu', 'Chrome', '131.0.0'],
    markOnlineOnConnect: true,
    syncFullHistory: false,
    msgRetryCounterCache,
    getMessage: async (key) => {
      const stored = sentMessagesStore.get(key.id);
      return stored || { conversation: '' };
    }
  });

  sock.ev.on('creds.update', saveCreds);

  if (!sock.authState.creds.registered && !pairingCodeRequested) {
    pairingCodeRequested = true;
    const targetLinkPhone = ADMIN_PHONE || allowedUsers[0] || '';
    if (targetLinkPhone) {
      setTimeout(async () => {
        try {
          const code = await sock.requestPairingCode(targetLinkPhone);
          const formattedCode = code?.match(/.{1,4}/g)?.join('-') || code;
          console.log('\n==================================================');
          console.log(`🔑 كود ربط الواتساب (Pairing Code) للرقم ${targetLinkPhone}:`);
          console.log(`👉  [ ${formattedCode} ]  👈`);
          console.log('==================================================\n');
        } catch (err) {
          console.error('[PAIRING_CODE_ERR]', err.message);
          pairingCodeRequested = false;
        }
      }, 4000);
    }
  }

  sock.ev.on('connection.update', (update) => {
    const { connection, lastDisconnect } = update;
    if (connection === 'close') {
      const code = lastDisconnect?.error?.output?.statusCode;
      console.log('[WA_CONN_CLOSED] Code:', code);
      if (code !== DisconnectReason.loggedOut) {
        setTimeout(startWhatsAppBot, 3000);
      }
    } else if (connection === 'open') {
      console.log('✅ WhatsApp Bot Connected Successfully 24/7! JID:', sock.user?.id);
      setTimeout(() => checkAllUsersSubscriptions(sock), 20000);
      setInterval(() => checkAllUsersSubscriptions(sock), 10 * 60 * 1000);
    }
  });

  const originalSendMessage = sock.sendMessage.bind(sock);
  sock.sendMessage = async (jid, content, options) => {
    const sent = await originalSendMessage(jid, content, options);
    if (sent?.key?.id && sent?.message) {
      sentMessagesStore.set(sent.key.id, sent.message);
      if (sentMessagesStore.size > 500) {
        const firstKey = sentMessagesStore.keys().next().value;
        sentMessagesStore.delete(firstKey);
      }
    }
    return sent;
  };

  sock.ev.on('messages.upsert', async ({ messages, type }) => {
    for (const msg of messages) {
      try {
        if (!msg.message) continue;
        if (msg.key.id && sentMessagesStore.has(msg.key.id)) continue;

        const jid = msg.key.remoteJid;
        if (!jid || jid.endsWith('@g.us') || jid === 'status@broadcast') continue;

        const botOwnPhone = normalizePhone(sock.user?.id || ADMIN_PHONE);
        const rawSender = msg.key.participant || msg.key.senderPn || jid;
        let phone = normalizePhone(rawSender);

        if (jid.endsWith('@lid') && msg.key.senderPn) {
          phone = normalizePhone(msg.key.senderPn);
        }

        const msgContent = msg.message.ephemeralMessage?.message || msg.message.viewOnceMessage?.message || msg.message;
        const text = (
          msgContent.conversation ||
          msgContent.extendedTextMessage?.text ||
          msgContent.imageMessage?.caption ||
          msgContent.documentMessage?.caption ||
          ''
        ).trim();

        if (msg.key.fromMe) {
          const isBotReply = /^(🏠|⏳|✅|❌|🔎|📄|🖼️|🎬|📺|🔔|💬|🍪|🟢|👥|📦|⚙️|👍|🗑️|⚠️|🌐|📥|🎵|🤖|💡|📭|\*\d+\.)/.test(text);
          if (isBotReply) continue;
          const targetChatPhone = normalizePhone(jid);
          if (botOwnPhone && targetChatPhone !== botOwnPhone && !jid.endsWith('@lid')) {
            continue;
          }
          if (botOwnPhone) phone = botOwnPhone;
        }

        const allowed = isUserAllowed(phone) || (jid.endsWith('@lid') && allowedUsers.length > 0) || (msg.key.fromMe && phone === botOwnPhone);
        if (!allowed) continue;

        const effectivePhone = isUserAllowed(phone) ? phone : (botOwnPhone || ADMIN_PHONE || allowedUsers[0]);
        const st = getUserState(effectivePhone);

        // أ. استقبال الملفات (كوكيز أو ملازم PDF/صور)
        const docMsg = msgContent.documentMessage;
        const imgMsg = msgContent.imageMessage;

        if (docMsg) {
          const docName = docMsg.fileName || 'document.pdf';
          const mimeType = docMsg.mimetype || 'application/pdf';
          const lowerName = docName.toLowerCase();
          const lowerCaption = text.toLowerCase();

          const isCookieUpload =
            lowerName.endsWith('.txt') &&
            (lowerCaption.includes('كوكيز') || lowerCaption.includes('cookie') || lowerName.includes('cookie'));

          if (isCookieUpload) {
            const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger: pino({ level: 'silent' }) });
            const isTikTokCookie = lowerCaption.includes('تيك') || lowerCaption.includes('tiktok') || lowerName.includes('tt') || lowerName.includes('tiktok');
            const targetCookieFile = path.join(getUserDir(effectivePhone), isTikTokCookie ? 'tt_cookies.txt' : 'yt_cookies.txt');
            fs.writeFileSync(targetCookieFile, buf);

            if (!isTikTokCookie) {
              await syncYouTubeAccountSubscriptions(effectivePhone);
            }

            await sock.sendMessage(jid, {
              text: `✅ *تم حفظ كوكيز ${isTikTokCookie ? 'تيك توك' : 'يوتيوب'} لحسابك الشخصي بنجاح!*\nصار البوت يشتغل بحسابك الشخصي بشكل معزول عن باقي المستخدمين.`
            });
            continue;
          }

          if (!process.env.GEMINI_API_KEY) {
            await sock.sendMessage(jid, { text: '⚠️ مفتاح الذكاء الاصطناعي (GEMINI_API_KEY) غير مضاف.' });
            continue;
          }

          await sock.sendMessage(jid, { text: `📥 استلمت الملف (*${docName}*)، جاي أجهز خيارات الترجمة...` });
          const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger: pino({ level: 'silent' }) });
          const localPath = `/tmp/wa_src_${Date.now()}_${docName.replace(/[\\/:*?"<>|]/g, '_')}`;
          fs.writeFileSync(localPath, buf);

          st.pendingMenu = { type: 'doc_translate', localPath, fileName: docName, mimeType };
          saveUserState(effectivePhone, st);

          await sock.sendMessage(jid, {
            text:
              `📄 *الملزمة جاهزة للترجمة إلى PDF:*\n` +
              `📌 الاسم: *${docName}*\n\n` +
              `👇 رد برقم نوع الترجمة المطلوبة:\n` +
              `*1* ⬅️ 🇮🇶 ترجمة مباشرة (عربي فقط)\n` +
              `*2* ⬅️ 🇬🇧 ترجمة مباشرة (إنكليزي فقط)\n` +
              `*3* ⬅️ 🔀 ترجمة مختلطة (النص الأصلي + ترجمته تحته)\n` +
              `*4* ⬅️ 📝 ملخص مترجم (عربي)\n` +
              `*5* ⬅️ 📝 ملخص (مختلط)`
          });
          continue;
        }

        if (imgMsg && !text.startsWith('http')) {
          if (!process.env.GEMINI_API_KEY) {
            await sock.sendMessage(jid, { text: '⚠️ مفتاح الذكاء الاصطناعي (GEMINI_API_KEY) غير مضاف.' });
            continue;
          }

          await sock.sendMessage(jid, { text: '📥 استلمت صورة الصفحة، جاي أجهز خيارات الترجمة إلى PDF...' });
          const buf = await downloadMediaMessage(msg, 'buffer', {}, { logger: pino({ level: 'silent' }) });
          const fileName = `lecture_page_${Date.now()}.jpg`;
          const localPath = `/tmp/wa_src_${fileName}`;
          fs.writeFileSync(localPath, buf);

          st.pendingMenu = { type: 'doc_translate', localPath, fileName, mimeType: imgMsg.mimetype || 'image/jpeg' };
          saveUserState(effectivePhone, st);

          await sock.sendMessage(jid, {
            text:
              `🖼️ *صورة المحاضرة جاهزة للترجمة إلى PDF:*\n\n` +
              `👇 رد برقم نوع الترجمة المطلوبة:\n` +
              `*1* ⬅️ 🇮🇶 ترجمة مباشرة (عربي فقط)\n` +
              `*2* ⬅️ 🇬🇧 ترجمة مباشرة (إنكليزي فقط)\n` +
              `*3* ⬅️ 🔀 ترجمة مختلطة (النص الأصلي + ترجمته تحته)\n` +
              `*4* ⬅️ 📝 ملخص مترجم (عربي)\n` +
              `*5* ⬅️ 📝 ملخص (مختلط)`
          });
          continue;
        }

        if (!text) continue;

        // ب. الرقم 0 للخروج الفوري للقائمة الرئيسية في أي وقت
        if (/^0$/.test(text)) {
          st.chatMode = false;
          st.pendingMenu = { type: 'main_menu' };
          saveUserState(effectivePhone, st);
          await sock.sendMessage(jid, { text: getMainMenuText(effectivePhone) });
          continue;
        }

        // ج. معالجة الاختيارات الرقمية للقوائم النشطة (1-15)
        if (/^\d{1,2}$/.test(text) && st.pendingMenu) {
          const choice = parseInt(text, 10);
          const menu = st.pendingMenu;

          // 1. القائمة الرئيسية
          if (menu.type === 'main_menu') {
            if (choice === 1) {
              st.pendingMenu = { type: 'reels_platform' };
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, {
                text: `🎬 *قسم الريلز والشورتس*\nاختار المنصة:\n*1* ⬅️ يوتيوب Shorts\n*2* ⬅️ تيك توك For You\n*0* ⬅️ رجوع`
              });
              continue;
            }
            if (choice === 2) {
              await sock.sendMessage(jid, { text: '📺 جاي أجهزلك مقترحات يوتيوب على ذوقك مع صورها...' });
              const feedItems = await buildYouTubeRecommendations(effectivePhone);
              st.searchCache = { results: feedItems, offset: 0, query: 'مقترحات', mode: 'feed' };
              st.pendingMenu = { type: 'search_results' };
              saveUserState(effectivePhone, st);

              await sendIndividualVideoCards(
                sock,
                jid,
                feedItems,
                `📺 *مقترحات يوتيوب لك (${feedItems.length} فيديوهات):*`,
                `👇 رد برقم الفيديو (1-${feedItems.length}) لاختيار الدقة أو الاشتراك، أو *0* للرئيسية:`
              );
              continue;
            }
            if (choice === 3) {
              await sock.sendMessage(jid, { text: '🔔 جاي أجيب قنواتك المشترك بيها...' });
              const subs = await syncYouTubeAccountSubscriptions(effectivePhone);
              if (!subs.length) {
                await sock.sendMessage(jid, {
                  text: '📭 ما عندك قنوات مضافة بعد.\nكولي مثلاً: *اشترك بقناة فلان* وراح أضيفها وأفعل إشعاراتها.'
                });
              } else {
                st.pendingMenu = { type: 'channels_list' };
                saveUserState(effectivePhone, st);
                const list = subs.map((s, i) => `*${i + 1}.* ${s.channelName}`).join('\n');
                await sock.sendMessage(jid, {
                  text:
                    `🔔 *قنواتك المشترك بيها (${subs.length}):*\n\n${list}\n\n` +
                    `👇 رد برقم القناة (1-${subs.length}) لإلغاء الاشتراك منها أو إدارتها، أو اكتب *فحص* لفحص الجديد، أو *0* للرئيسية:`
                });
              }
              continue;
            }
            if (choice === 4) {
              st.chatMode = true;
              st.pendingMenu = null;
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, {
                text: '💬 *أهلاً بيك!* سولف وياي بأي موضوع أو سؤال دراسي أو برمجي، وللرجوع للقائمة اكتب *قائمه* أو *0*.'
              });
              continue;
            }
            if (choice === 5) {
              await sock.sendMessage(jid, {
                text:
                  `📄 *ترجمة الملازم والصور إلى PDF:*\n` +
                  `ارفع أو حوّل أي ملزمة PDF أو صورة صفحة محاضرة هنا بالمحادثة، وراح تطلعلك خيارات:\n` +
                  `1️⃣ ترجمة مباشرة (عربي أو إنكليزي)\n` +
                  `2️⃣ ترجمة مختلطة (النص الأصلي وتحته ترجمته)\n` +
                  `3️⃣ ملخص مترجم بملف PDF مرتب.`
              });
              continue;
            }
            if (choice === 6) {
              await sock.sendMessage(jid, {
                text:
                  `🍪 *طريقة رفع كوكيزك الخاص:*\n\n` +
                  `1. استخرج ملف الكوكيز من متصفحك بصيغة *Netscape (cookies.txt)*.\n` +
                  `2. أرسل الملف كمستند هنا بالمحادثة واكتب معاه بالوصف:\n` +
                  `   • *كوكيز يوتيوب*\n` +
                  `   • *كوكيز تيك توك*`
              });
              continue;
            }
            if (choice === 7) {
              const hasYt = Boolean(getUserYtCookiesPath(effectivePhone));
              const hasTt = Boolean(getUserTtCookiesPath(effectivePhone));
              await sock.sendMessage(jid, {
                text:
                  `🟢 *حالة البوت وحسابك الشخصي:*\n` +
                  `📱 رقمك: \`${effectivePhone}\`\n` +
                  `📦 حد الملفات: 2000 MB (2 GB) كامل بدون تقسيم ✅\n` +
                  `🍪 كوكيز يوتيوب: ${hasYt ? 'مفعّل ✅' : 'غير مرفوع ❌'}\n` +
                  `🎵 كوكيز تيك توك: ${hasTt ? 'مفعّل ✅' : 'غير مرفوع ❌'}\n` +
                  `🔔 اشتراكاتك: ${(st.subscriptions || []).length} قناة\n` +
                  `🧠 ذكاء جمناي: مفعّل ✅`
              });
              continue;
            }
          }

          // 2. تأكيد منصة البحث قبل تنفيذ أي بحث
          if (menu.type === 'confirm_search_platform') {
            if (choice === 1) {
              st.pendingMenu = null;
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, { text: `🔍 جاي أدور بيوتيوب على: "${menu.query}"...` });
              const items = await searchYouTubeRich(menu.query, 5, effectivePhone);
              if (!items.length) {
                await sock.sendMessage(jid, { text: `❌ ما لكيت نتائج بيوتيوب لـ "${menu.query}".` });
                continue;
              }
              st.searchCache = { results: items, offset: 0, query: menu.query, mode: 'search' };
              st.pendingMenu = { type: 'search_results' };
              saveUserState(effectivePhone, st);
              await sendIndividualVideoCards(
                sock,
                jid,
                items,
                `🔎 *نتائج يوتيوب (${items.length}):*`,
                `👇 رد برقم الفيديو (1-${items.length}) لاختيار الدقة، أو *0* للرئيسية:`
              );
              continue;
            }
            if (choice === 2) {
              st.pendingMenu = null;
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, { text: `🎵 جاي أدور بتيك توك على: "${menu.query}"...` });
              const ttItems = await searchTikTokVideos(menu.query, effectivePhone);
              if (!ttItems.length) {
                await sock.sendMessage(jid, { text: `❌ ما لكيت نتائج بتيك توك لـ "${menu.query}" حالياً.` });
                continue;
              }
              st.searchCache = { results: ttItems, offset: 0, query: menu.query, mode: 'tiktok' };
              st.pendingMenu = { type: 'search_results' };
              saveUserState(effectivePhone, st);
              await sendIndividualVideoCards(
                sock,
                jid,
                ttItems,
                `🎵 *نتائج تيك توك (${ttItems.length}):*`,
                `👇 رد برقم المقطع (1-${ttItems.length}) للتحميل، أو *0* للرئيسية:`
              );
              continue;
            }
          }

          // 3. تأكيد نوع الرابط بعد تحليل جمناي
          if (menu.type === 'link_action_confirm') {
            st.pendingMenu = null;
            saveUserState(effectivePhone, st);

            if (choice === 1) {
              await processMediaDownloadWhatsApp(sock, jid, effectivePhone, { url: menu.url, quality: '480' });
              continue;
            }
            if (choice === 2) {
              await processMediaDownloadWhatsApp(sock, jid, effectivePhone, { url: menu.url, quality: '720' });
              continue;
            }
            if (choice === 3) {
              await processMediaDownloadWhatsApp(sock, jid, effectivePhone, { url: menu.url, quality: '1080' });
              continue;
            }
            if (choice === 4) {
              await processMediaDownloadWhatsApp(sock, jid, effectivePhone, { url: menu.url, quality: 'audio' });
              continue;
            }
            if (choice === 5) {
              const ok = await tryAnalyzeAndDownloadAnyFile(sock, jid, menu.url);
              if (!ok) {
                await sock.sendMessage(jid, { text: '❌ هذا الرابط مو ملف مباشر قابل للسحب، جرّب تختاره كفيديو (رقم 1 أو 2).' });
              }
              continue;
            }
          }

          // 4. إدارة قائمة القنوات المشترك بها (اختيار قناة برقمها لإلغاء الاشتراك)
          if (menu.type === 'channels_list') {
            const subs = st.subscriptions || [];
            const selectedSub = subs[choice - 1];
            if (selectedSub) {
              st.pendingMenu = {
                type: 'channel_manage',
                index: choice - 1,
                channel: selectedSub
              };
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, {
                text:
                  `📺 *إدارة القناة:* ${selectedSub.channelName}\n\n` +
                  `👇 اختار الإجراء المطلوب:\n` +
                  `*1* ⬅️ 🗑️ إلغاء الاشتراك وحذفها نهائياً (إيقاف الإشعارات)\n` +
                  `*2* ⬅️ 🔎 عرض أحدث فيديوهات هذه القناة\n` +
                  `*0* ⬅️ رجوع للقائمة الرئيسية`
              });
              continue;
            }
          }

          if (menu.type === 'channel_manage' && menu.channel) {
            const ch = menu.channel;
            if (choice === 1) {
              const realUnsub = await callYouTubeSubscriptionApi(effectivePhone, ch.channelId, 'unsubscribe');
              st.subscriptions = (st.subscriptions || []).filter((s) => s.channelId !== ch.channelId);
              if (!Array.isArray(st.unsubscribedIds)) st.unsubscribedIds = [];
              if (ch.channelId && !st.unsubscribedIds.includes(ch.channelId)) {
                st.unsubscribedIds.push(ch.channelId);
              }
              st.pendingMenu = null;
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, {
                text:
                  `✅ *تم إلغاء الاشتراك من قناة (${ch.channelName}) وحذفها من القائمة نهائياً!*\n` +
                  `${realUnsub ? '(تم إلغاء الاشتراك من حسابك الحقيقي + إيقاف إشعارات واتساب)' : '(تم إيقاف إشعارات واتساب نهائياً)'}`
              });
              continue;
            }
            if (choice === 2) {
              await sock.sendMessage(jid, { text: `🔎 جاي أجيب أحدث فيديوهات قناة *${ch.channelName}*...` });
              const vids = await fetchChannelRssVideos(ch.channelId);
              if (!vids.length) {
                await sock.sendMessage(jid, { text: '❌ ما لكيت فيديوهات متاحة حالياً لهذه القناة.' });
                continue;
              }
              const mapped = vids.slice(0, 5).map((v) => mapVideoItem({ ...v, uploader: ch.channelName, channel_id: ch.channelId }));
              st.searchCache = { results: mapped, offset: 0, query: ch.channelName, mode: 'channel' };
              st.pendingMenu = { type: 'search_results' };
              saveUserState(effectivePhone, st);
              await sendIndividualVideoCards(
                sock,
                jid,
                mapped,
                `📺 *أحدث فيديوهات ${ch.channelName}:*`,
                `👇 رد برقم الفيديو (1-${mapped.length}) للتحميل، أو *0* للرئيسية:`
              );
              continue;
            }
          }

          // 5. الريلز والشورتس
          if (menu.type === 'reels_platform') {
            if (choice === 1) return sendNextReelWhatsApp(sock, jid, effectivePhone, 'yt');
            if (choice === 2) return sendNextReelWhatsApp(sock, jid, effectivePhone, 'tt');
          }

          if (menu.type === 'reel_nav') {
            if (choice === 1) return sendNextReelWhatsApp(sock, jid, effectivePhone, menu.platform);
            if (choice === 2 && menu.item) {
              recordUserInterest(effectivePhone, menu.item.title, menu.item.uploader);
              await sock.sendMessage(jid, { text: '👍 تم حفظ إعجابك، دز *1* للمقطع التالي.' });
              continue;
            }
          }

          // 6. ترجمة الملازم PDF
          if (menu.type === 'doc_translate') {
            const modes = {
              1: { mode: 'direct', targetLang: 'ar' },
              2: { mode: 'direct', targetLang: 'en' },
              3: { mode: 'bilingual', targetLang: 'ar' },
              4: { mode: 'summary', targetLang: 'ar' },
              5: { mode: 'bilingual', targetLang: 'ar' }
            };
            if (modes[choice]) {
              st.pendingMenu = null;
              saveUserState(effectivePhone, st);
              await processDocumentTranslationJob(sock, jid, menu, modes[choice]);
              continue;
            }
          }

          // 7. اختيار فيديو من النتائج أو المقترحات
          if (menu.type === 'search_results') {
            const item = st.searchCache?.results?.[choice - 1];
            if (item) {
              st.pendingMenu = {
                type: 'video_options',
                url: item.url || `https://www.youtube.com/watch?v=${item.id}`,
                title: item.title,
                uploader: item.uploader,
                channelId: item.channelId,
                duration: item.duration
              };
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, {
                text:
                  `🎬 *${item.title}*\n` +
                  `📺 ${item.uploader} | 👁️ ${item.viewCountText || formatViews(item.viewCount)} | 📅 ${formatUploadDateExact(item)}\n\n` +
                  `👇 رد برقم الخيار المطلوب:\n` +
                  `*1* ⬅️ تحميل مباشر (480p)\n` +
                  `*2* ⬅️ جودة عالية (720p HD)\n` +
                  `*3* ⬅️ أعلى جودة (1080p Full HD)\n` +
                  `*4* ⬅️ صوت فقط (MP3)\n` +
                  `*5* ⬅️ تقسيم إلى أجزاء (كل جزء نص ساعة)\n` +
                  `${item.channelId ? '*6* ⬅️ 🔔 الاشتراك بهذه القناة\n' : ''}` +
                  `*0* ⬅️ رجوع`
              });
              continue;
            }
          }

          // 8. خيارات تحميل الفيديو المحدد
          if (menu.type === 'video_options') {
            if (choice === 6 && menu.channelId) {
              const subs = st.subscriptions || [];
              st.unsubscribedIds = (st.unsubscribedIds || []).filter((id) => id !== menu.channelId);
              if (!subs.some((s) => s.channelId === menu.channelId)) {
                const realOk = await callYouTubeSubscriptionApi(effectivePhone, menu.channelId, 'subscribe');
                const rssVids = await fetchChannelRssVideos(menu.channelId);
                subs.push({ channelId: menu.channelId, channelName: menu.uploader, lastVideoId: rssVids[0]?.id || '', addedAt: Date.now() });
                st.subscriptions = subs;
                saveUserState(effectivePhone, st);
                await sock.sendMessage(jid, {
                  text: `🔔 تم الاشتراك بقناة *${menu.uploader}*! ${realOk ? '(تم الاشتراك بحسابك الحقيقي + إشعارات واتساب)' : '(تم تفعيل إشعارات واتساب)'}`
                });
              } else {
                await sock.sendMessage(jid, { text: `✅ إنت مشترك أصلاً بقناة *${menu.uploader}*.` });
              }
              continue;
            }

            const qMap = {
              1: { quality: '480', splitMode: 'auto' },
              2: { quality: '720', splitMode: 'auto' },
              3: { quality: '1080', splitMode: 'auto' },
              4: { quality: 'audio', splitMode: 'auto' },
              5: { quality: '480', splitMode: 'split' }
            };
            if (qMap[choice]) {
              st.pendingMenu = null;
              saveUserState(effectivePhone, st);
              await processMediaDownloadWhatsApp(sock, jid, effectivePhone, {
                url: menu.url,
                title: menu.title,
                uploader: menu.uploader,
                ...qMap[choice]
              });
              continue;
            }
          }
        }

        // د. أي رابط يرسله المستخدم: يحلله جمناي أولاً ولا ينفذ شيئاً إلا بعد اختيار الرقم!
        const urlMatch = text.match(/(https?:\/\/[^\s]+)/i);
        if (urlMatch) {
          const cleanUrl = urlMatch[1].replace(/[)>\]"']+$/, '');
          const surroundingText = text.replace(urlMatch[1], ' ').trim();
          const linkInfo = await analyzeLinkWithGemini(cleanUrl, surroundingText);

          st.pendingMenu = {
            type: 'link_action_confirm',
            url: cleanUrl,
            linkType: linkInfo.linkType
          };
          saveUserState(effectivePhone, st);

          const noteHeader = linkInfo.isAmbiguous
            ? `🤔 *استلمت هذا الرابط (${linkInfo.summary})، بس حبيت أتأكد من النوع المناسب إلك قبل ما أسوي أي شي:*`
            : `🔗 *حللت الرابط:* ${linkInfo.summary}`;

          await sock.sendMessage(jid, {
            text:
              `${noteHeader}\n\n` +
              `👇 اختار الإجراء المطلوب بالرقم:\n` +
              `*1* ⬅️ تحميل كفيديو (480p)\n` +
              `*2* ⬅️ تحميل كفيديو جودة عالية (720p HD)\n` +
              `*3* ⬅️ تحميل كفيديو أعلى جودة (1080p Full HD)\n` +
              `*4* ⬅️ استخراج صوت فقط (MP3)\n` +
              `*5* ⬅️ سحب كملف/مستند مباشر (PDF / APK / ZIP)\n` +
              `*0* ⬅️ إلغاء ورجوع`
          });
          continue;
        }

        // =========================================================================
        // هـ. 🧠 كل رسالة نصية تمر عبر جمناي أولاً (بوابة المحادثة والقرارات)
        // =========================================================================
        appendChatHistory(effectivePhone, 'user', text);
        const adminFlag = isAdminUser(effectivePhone);
        const intentObj = await understandUserMessageWithGemini(text, {
          isAdmin: adminFlag,
          chatHistory: getUserState(effectivePhone).chatHistory || []
        });

        if (intentObj && intentObj.action) {
          const act = intentObj.action;
          const target = (intentObj.target || '').trim();

          if (act === 'main_menu') {
            st.chatMode = false;
            st.pendingMenu = { type: 'main_menu' };
            saveUserState(effectivePhone, st);
            const menuMsg = getMainMenuText(effectivePhone);
            appendChatHistory(effectivePhone, 'assistant', 'عرضت القائمة الرئيسية');
            await sock.sendMessage(jid, { text: menuMsg });
            continue;
          }

          if (act === 'ask_search_platform') {
            const q = target || text;
            st.pendingMenu = {
              type: 'confirm_search_platform',
              query: q
            };
            saveUserState(effectivePhone, st);
            const askText =
              (intentObj.reply ? `${intentObj.reply}\n\n` : `🔎 حددلي المنصة اللي تريد أبحث بيها عن *${q}*:\n\n`) +
              `*1* ⬅️ يوتيوب (YouTube)\n` +
              `*2* ⬅️ تيك توك (TikTok)\n` +
              `*0* ⬅️ إلغاء`;
            appendChatHistory(effectivePhone, 'assistant', askText);
            await sock.sendMessage(jid, { text: askText });
            continue;
          }

          if (act === 'search_youtube' && target) {
            await sock.sendMessage(jid, { text: `🔍 جاي أدور بيوتيوب على: "${target}"...` });
            const items = await searchYouTubeRich(target, 5, effectivePhone);
            if (!items.length) {
              await sock.sendMessage(jid, { text: `❌ ما لكيت نتائج بيوتيوب لـ "${target}".` });
              continue;
            }
            st.searchCache = { results: items, offset: 0, query: target, mode: 'search' };
            st.pendingMenu = { type: 'search_results' };
            saveUserState(effectivePhone, st);
            await sendIndividualVideoCards(
              sock,
              jid,
              items,
              `🔎 *نتائج يوتيوب (${items.length}):*`,
              `👇 رد برقم الفيديو (1-${items.length}) لاختيار الدقة أو الاشتراك، أو *0* للرئيسية:`
            );
            continue;
          }

          if (act === 'search_tiktok' && target) {
            await sock.sendMessage(jid, { text: `🎵 جاي أدور بتيك توك على: "${target}"...` });
            const ttItems = await searchTikTokVideos(target, effectivePhone);
            if (!ttItems.length) {
              await sock.sendMessage(jid, { text: `❌ ما لكيت نتائج بتيك توك لـ "${target}".` });
              continue;
            }
            st.searchCache = { results: ttItems, offset: 0, query: target, mode: 'tiktok' };
            st.pendingMenu = { type: 'search_results' };
            saveUserState(effectivePhone, st);
            await sendIndividualVideoCards(
              sock,
              jid,
              ttItems,
              `🎵 *نتائج تيك توك (${ttItems.length}):*`,
              `👇 رد برقم المقطع (1-${ttItems.length}) للتحميل، أو *0* للرئيسية:`
            );
            continue;
          }

          if (act === 'reels_menu') {
            if (intentObj.platform === 'yt') return sendNextReelWhatsApp(sock, jid, effectivePhone, 'yt');
            if (intentObj.platform === 'tt') return sendNextReelWhatsApp(sock, jid, effectivePhone, 'tt');
            st.pendingMenu = { type: 'reels_platform' };
            saveUserState(effectivePhone, st);
            await sock.sendMessage(jid, {
              text: `🎬 *قسم الريلز والشورتس*\nاختار المنصة:\n*1* ⬅️ يوتيوب Shorts\n*2* ⬅️ تيك توك For You\n*0* ⬅️ رجوع`
            });
            continue;
          }

          if (act === 'recommendations') {
            await sock.sendMessage(jid, { text: '📺 جاي أجهزلك مقترحات يوتيوب على ذوقك مع صورها...' });
            const feedItems = await buildYouTubeRecommendations(effectivePhone);
            st.searchCache = { results: feedItems, offset: 0, query: 'مقترحات', mode: 'feed' };
            st.pendingMenu = { type: 'search_results' };
            saveUserState(effectivePhone, st);
            await sendIndividualVideoCards(
              sock,
              jid,
              feedItems,
              `📺 *مقترحات يوتيوب لك (${feedItems.length}):*`,
              `👇 رد برقم الفيديو (1-${feedItems.length}) لاختيار الدقة، أو *0* للرئيسية:`
            );
            continue;
          }

          if (act === 'subscriptions_list') {
            await sock.sendMessage(jid, { text: '🔔 جاي أجيب قنواتك المشترك بيها...' });
            const subs = await syncYouTubeAccountSubscriptions(effectivePhone);
            if (!subs.length) {
              await sock.sendMessage(jid, {
                text: '📭 ما عندك قنوات مضافة بعد.\nكولي مثلاً: *اشترك بقناة فلان* وراح أضيفها وأفعل إشعاراتها.'
              });
            } else {
              st.pendingMenu = { type: 'channels_list' };
              saveUserState(effectivePhone, st);
              const list = subs.map((s, i) => `*${i + 1}.* ${s.channelName}`).join('\n');
              await sock.sendMessage(jid, {
                text:
                  `🔔 *قنواتك المشترك بيها (${subs.length}):*\n\n${list}\n\n` +
                  `👇 رد برقم القناة (1-${subs.length}) لإلغاء الاشتراك منها وحذفها نهائياً، أو *0* للرئيسية:`
              });
            }
            continue;
          }

          if (act === 'subscriptions_check') {
            await sock.sendMessage(jid, { text: '🔎 جاي أفحص قنواتك...' });
            await checkAllUsersSubscriptions(sock, effectivePhone);
            continue;
          }

          if (act === 'subscribe_channel' && target) {
            await sock.sendMessage(jid, { text: `⏳ جاي أدور على قناة "${target}" وأفعّل الاشتراك...` });
            const items = await searchYouTubeRich(target, 5, effectivePhone);
            const matched = items.find((it) => it.uploader.toLowerCase().includes(target.toLowerCase())) || items[0];
            if (!matched || !matched.channelId) {
              await sock.sendMessage(jid, { text: `❌ ما كدرت ألكه قناة بهذا الاسم ("${target}").` });
              continue;
            }
            const subs = st.subscriptions || [];
            st.unsubscribedIds = (st.unsubscribedIds || []).filter((id) => id !== matched.channelId);
            if (subs.some((s) => s.channelId === matched.channelId)) {
              await sock.sendMessage(jid, { text: `✅ إنت مشترك أصلاً بقناة *${matched.uploader}*.` });
              continue;
            }
            const realOk = await callYouTubeSubscriptionApi(effectivePhone, matched.channelId, 'subscribe');
            const rssVids = await fetchChannelRssVideos(matched.channelId);
            subs.push({ channelId: matched.channelId, channelName: matched.uploader, lastVideoId: rssVids[0]?.id || matched.id, addedAt: Date.now() });
            st.subscriptions = subs;
            saveUserState(effectivePhone, st);
            await sock.sendMessage(jid, {
              text: `🔔 *تم الاشتراك بنجاح!*\n📺 القناة: *${matched.uploader}*\n${realOk ? 'تم الاشتراك بحسابك الحقيقي + إشعارات واتساب.' : 'تم تفعيل إشعارات واتساب.'}`
            });
            continue;
          }

          if (act === 'unsubscribe_channel' && target) {
            const num = parseInt(target, 10);
            const subs = st.subscriptions || [];
            let removed = null;
            if (!isNaN(num) && subs[num - 1]) {
              removed = subs[num - 1];
            } else {
              removed = subs.find((s) => s.channelName.toLowerCase().includes(target.toLowerCase()));
            }
            if (!removed) {
              await sock.sendMessage(jid, { text: 'ما لكيت هاي القناة باشتراكاتك. دز *3* من القائمة لعرض قنواتك مرقمة.' });
            } else {
              await callYouTubeSubscriptionApi(effectivePhone, removed.channelId, 'unsubscribe');
              st.subscriptions = subs.filter((s) => s.channelId !== removed.channelId);
              if (!Array.isArray(st.unsubscribedIds)) st.unsubscribedIds = [];
              if (removed.channelId && !st.unsubscribedIds.includes(removed.channelId)) {
                st.unsubscribedIds.push(removed.channelId);
              }
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, { text: `🗑️ تم إلغاء الاشتراك من قناة *${removed.channelName}* وحذفها نهائياً.` });
            }
            continue;
          }

          if (act === 'pdf_help') {
            await sock.sendMessage(jid, {
              text:
                `📄 *ترجمة الملازم والصور إلى PDF:*\n` +
                `مجرد ارفع أو حوّل أي ملزمة PDF أو صورة صفحة محاضرة هنا بالمحادثة، وراح تطلعلك خيارات:\n` +
                `1️⃣ ترجمة مباشرة (عربي أو إنكليزي)\n` +
                `2️⃣ ترجمة مختلطة (النص الأصلي وتحته ترجمته)\n` +
                `3️⃣ ملخص مترجم بملف PDF مرتب.`
            });
            continue;
          }

          if (act === 'cookies_help') {
            await sock.sendMessage(jid, {
              text:
                `🍪 *طريقة رفع كوكيزك الخاص:*\n\n` +
                `1. استخرج ملف الكوكيز من متصفحك بصيغة *Netscape (cookies.txt)*.\n` +
                `2. أرسل الملف كمستند هنا بالمحادثة واكتب معاه بالوصف:\n` +
                `   • *كوكيز يوتيوب*\n` +
                `   • *كوكيز تيك توك*`
            });
            continue;
          }

          if (act === 'bot_status') {
            const hasYt = Boolean(getUserYtCookiesPath(effectivePhone));
            const hasTt = Boolean(getUserTtCookiesPath(effectivePhone));
            await sock.sendMessage(jid, {
              text:
                `🟢 *حالة البوت وحسابك الشخصي:*\n` +
                `📱 رقمك: \`${effectivePhone}\`\n` +
                `📦 حد الملفات: 2000 MB (2 GB) كامل بدون تقسيم ✅\n` +
                `🍪 كوكيز يوتيوب: ${hasYt ? 'مفعّل ✅' : 'غير مرفوع ❌'}\n` +
                `🎵 كوكيز تيك توك: ${hasTt ? 'مفعّل ✅' : 'غير مرفوع ❌'}\n` +
                `🔔 اشتراكاتك: ${(st.subscriptions || []).length} قناة\n` +
                `🧠 ذكاء جمناي: مفعّل ✅`
            });
            continue;
          }

          if (adminFlag && act === 'admin_add_phone' && target) {
            const newPhone = target.replace(/\D/g, '');
            if (newPhone.length >= 8) {
              if (!allowedUsers.includes(newPhone)) {
                allowedUsers.push(newPhone);
                writeJson(ALLOWED_FILE, allowedUsers);
              }
              await sock.sendMessage(jid, {
                text: `✅ *تم تفعيل البوت للرقم:* \`${newPhone}\`\nيكدر هسه يراسل البوت ويرفع كوكيزه الخاص ويستخدم كل الميزات.`
              });
            }
            continue;
          }

          if (adminFlag && act === 'admin_del_phone' && target) {
            const remPhone = target.replace(/\D/g, '');
            if (remPhone === ADMIN_PHONE || remPhone === botOwnPhone) {
              await sock.sendMessage(jid, { text: '⚠️ لا يمكن حذف رقم الأدمن الرئيسي.' });
              continue;
            }
            allowedUsers = allowedUsers.filter((p) => p !== remPhone);
            writeJson(ALLOWED_FILE, allowedUsers);
            await sock.sendMessage(jid, { text: `🗑️ تم إيقاف صلاحية الرقم: \`${remPhone}\`` });
            continue;
          }

          if (adminFlag && act === 'admin_list_phones') {
            const list = allowedUsers.map((p, i) => `${i + 1}. \`${p}\``).join('\n');
            await sock.sendMessage(jid, {
              text: `👥 *الأرقام المسموح لها (${allowedUsers.length}):*\n\n${list}`
            });
            continue;
          }

          // الرد البشري الذكي الافتراضي لأي رسالة (بدون بحث تلقائي أبداً)
          const replyText = intentObj.reply || 'هلا بيك! شلون أكدر أساعدك اليوم؟ (اكتب *قائمه* لعرض كل الخدمات)';
          appendChatHistory(effectivePhone, 'assistant', replyText);
          await sock.sendMessage(jid, { text: replyText });
          continue;
        }

        // خطة احتياطية في حال تعطل Gemini API مؤقتاً: لا تبحث تلقائياً أبداً
        if (/^(قائمة|قائمه|القائمة|القائمه|رجوع|خروج|ابدأ|ابدا|start|menu)$/i.test(text)) {
          st.chatMode = false;
          st.pendingMenu = { type: 'main_menu' };
          saveUserState(effectivePhone, st);
          await sock.sendMessage(jid, { text: getMainMenuText(effectivePhone) });
          continue;
        }

        await sock.sendMessage(jid, {
          text: 'هلا بيك! 👋 اكتب *قائمه* حتى أطلعلك الخيارات المرقمة، أو كولي شنو تحتاج بالضبط.'
        });
      } catch (msgErr) {
        console.error('[WA_MSG_ERR]', msgErr.message);
      }
    }
  });
}

startWhatsAppBot();

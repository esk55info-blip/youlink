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
    subscriptions: [],
    interests: { channels: [], history: [] },
    seenReels: [],
    searchCache: { results: [], page: 0, query: '', mode: 'search' },
    pendingMenu: null,
    reelsQueue: { yt: [], tt: [] }
  });
}

function saveUserState(phone, state) {
  writeJson(path.join(getUserDir(phone), 'state.json'), state);
}

function recordUserInterest(phone, title, channel = '') {
  const st = getUserState(phone);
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
        temperature: 0.2,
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
// 🧠 العقل المركزي (Gemini Intent Router): يفهم أي لهجة وأي خطأ إملائي قبل التنفيذ
// =========================================================================
async function understandUserMessageWithGemini(rawText, { isAdmin = false, hasPendingMenu = false, chatMode = false } = {}) {
  if (!process.env.GEMINI_API_KEY) return null;

  const systemPrompt =
    `أنت العقل المدبر لبوت واتساب عراقي ذكي شامل. مهمتك تحليل رسالة المستخدم مهما كانت لهجته (عراقية، فصحى، إنكليزية) أو أخطاؤه الإملائية (مثلاً: "قائمه"، "قائمة"، "افتحلي المنيو"، "اريد اشوف ريلز"، "شنو مقترحاتي"، "سولف وياي"، "دورلي اغنية..."، "حمل هذا الرابط..."، "اشترك بقناة..."، "اضف رقم...") وإرجاع JSON دقيق يحدد الأمر المطلوب تنفيذه.\n\n` +
    `الأوامر (action) المتاحة فقط:\n` +
    `1. "main_menu": إذا طلب القائمة الرئيسية، البداية، الأوامر، المنيو، أو الرجوع (مثل: قائمة، قائمه، القائمة، ابدأ، ابدا، منيو، رجوع، خروج، شنو تكدر تسوي).\n` +
    `2. "reels_menu": إذا طلب ريلز، شورتس، مقاطع قصيرة، كلبلي (إذا حدد يوتيوب ضع platform:"yt"، إذا حدد تيك توك ضع platform:"tt"، وإلا platform:"ask").\n` +
    `3. "recommendations": إذا طلب مقترحات يوتيوب، فيديوهات على ذوقه، شنو نازل على ذوقي.\n` +
    `4. "subscriptions_list": إذا طلب عرض قنواته المشترك بيها أو اشتراكاته.\n` +
    `5. "subscriptions_check": إذا طلب فحص القنوات أو تحديث الاشتراكات لمعرفة الفيديوهات الجديدة.\n` +
    `6. "subscribe_channel": إذا طلب الاشتراك بقناة معينة (ضع اسم القناة في target).\n` +
    `7. "unsubscribe_channel": إذا طلب إلغاء الاشتراك من قناة أو حذف قناة (ضع اسم القناة أو رقمها في target).\n` +
    `8. "chat_mode_on": إذا طلب تفعيل وضع الدردشة المستمرة أو السوالف مع جمناي (مثل: دردشة، سولف وياي، وضع الذكاء).\n` +
    `9. "pdf_help": إذا سأل عن طريقة ترجمة الملازم والصور إلى PDF.\n` +
    `10. "cookies_help": إذا سأل عن طريقة رفع الكوكيز (يوتيوب أو تيك توك).\n` +
    `11. "bot_status": إذا سأل عن حالة البوت، حالة حسابه، أو هل الكوكيز شغال.\n` +
    `12. "admin_add_phone": (للأدمن فقط) إذا طلب إضافة أو تفعيل رقم جديد (استخرج الأرقام فقط في target مثل "9647700000000").\n` +
    `13. "admin_del_phone": (للأدمن فقط) إذا طلب حذف أو إيقاف رقم (استخرج الأرقام فقط في target).\n` +
    `14. "admin_list_phones": (للأدمن فقط) إذا طلب عرض قائمة الأرقام أو المستخدمين المسموح لهم.\n` +
    `15. "search_youtube": إذا كان يبحث عن فيديو، أغنية، مسلسل، حلقة، تلاوة، أو مقطع يوتيوب (صحح الأخطاء الإملائية في اسم البحث وضعه في target).\n` +
    `16. "chat_reply": إذا كانت تحية (هلو، السلام عليكم، شلونك)، أو سؤال دراسي/برمجي/عام، أو استفسار عادي — اكتب الرد الذكي والمباشر باللهجة العراقية المهذبة في حقل reply.\n\n` +
    `سياق إضافي: المستخدم أدمن=${isAdmin} | في وضع الدردشة=${chatMode}.\n` +
    `أرجع JSON فقط بهذا الشكل:\n` +
    `{"action":"...","target":"","platform":"ask","reply":""}\n\n` +
    `رسالة المستخدم: "${rawText}"`;

  const rawJson = await askGemini(systemPrompt, {
    model: 'gemini-2.5-flash',
    jsonMode: true,
    timeoutMs: 12000
  });

  if (!rawJson) return null;
  try {
    return JSON.parse(rawJson);
  } catch (_) {
    return null;
  }
}

async function getYouTubeSuggestions(query) {
  try {
    const url = `https://suggestqueries.google.com/complete/search?client=firefox&ds=yt&q=${encodeURIComponent(query)}`;
    const res = await fetch(url, { signal: AbortSignal.timeout(5000) });
    if (!res.ok) return [];
    const data = await res.json();
    return Array.isArray(data?.[1]) ? data[1].filter((s) => typeof s === 'string' && s.trim()) : [];
  } catch (_) {
    return [];
  }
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

function formatUploadDateExact(v) {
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
    return v.is_live ? '🔴 بث مباشر الآن' : 'حديثاً';
  }

  const d = new Date(uploadMs);
  const monthsAr = ['يناير', 'فبراير', 'مارس', 'أبريل', 'مايو', 'يونيو', 'يوليو', 'أغسطس', 'سبتمبر', 'أكتوبر', 'نوفمبر', 'ديسمبر'];
  const exactStr = `${d.getUTCDate()} ${monthsAr[d.getUTCMonth()]} ${d.getUTCFullYear()}`;

  const diffSec = Math.max(0, Math.floor((Date.now() - uploadMs) / 1000));
  const mins = Math.floor(diffSec / 60);
  const hours = Math.floor(diffSec / 3600);
  const days = Math.floor(diffSec / 86400);
  const months = Math.floor(days / 30);
  const years = Math.floor(days / 365);

  let rel = '';
  if (mins < 60) rel = `قبل ${Math.max(1, mins)} دقيقة`;
  else if (hours < 24) rel = hours === 1 ? 'قبل ساعة' : hours === 2 ? 'قبل ساعتين' : `قبل ${hours} ساعات`;
  else if (days < 30) rel = days === 1 ? 'قبل يوم' : days === 2 ? 'قبل يومين' : `قبل ${days} أيام`;
  else if (months < 12) rel = months === 1 ? 'قبل شهر' : months === 2 ? 'قبل شهرين' : `قبل ${months} أشهر`;
  else rel = years === 1 ? 'قبل سنة' : years === 2 ? 'قبل سنتين' : `قبل ${years} سنوات`;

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

  const isKnownStreamingPlatform = /(?:youtube\.com|youtu\.be|kick\.com|tiktok\.com|instagram\.com|facebook\.com|fb\.watch|twitter\.com|x\.com|vimeo\.com|dailymotion\.com|twitch\.tv|soundcloud\.com)/i.test(targetUrl);
  const hasExplicitFileExt = /\.(zip|rar|7z|apk|xapk|ipa|pdf|doc|docx|ppt|pptx|xls|xlsx|txt|csv|json|exe|msi|dmg|iso|deb|rpm|tar|gz|bin|img|mp3|m4a|wav|aac|ogg|flac|mp4|mkv|avi|mov|webm|ts)(\?.*)?$/i.test(targetUrl);

  if (isKnownStreamingPlatform && !hasExplicitFileExt) return false;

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

  if (hasExplicitFileExt || /pixeldrain\.com|mediafire\.com|mega\.nz|dropbox\.com|sourceforge\.net|github\.com\/.*\/releases/i.test(targetUrl)) {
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
// 3. دوال اليوتيوب والريلز والقص الزمني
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

function parseModifiers(rawMod) {
  const text = (rawMod || '').trim();
  let quality = '480';
  let splitMode = 'auto';
  let section = '';
  let sectionLabel = '';
  let hasExplicitQuality = false;

  const explicitRange = text.match(/(\d{1,2}:\d{2}(?::\d{2})?)\s*[-–—]\s*(\d{1,2}:\d{2}(?::\d{2})?)/);
  if (explicitRange) {
    const start = normalizeTimestamp(explicitRange[1]);
    const end = normalizeTimestamp(explicitRange[2]);
    section = `*${start}-${end}`;
    sectionLabel = `من ${start} إلى ${end}`;
  }

  if (!section) {
    if (/(?:اول|أول)\s+(?:نص|نصف)\s+(?:ساعة|ساعه)/i.test(text)) {
      section = '*00:00:00-00:30:00';
      sectionLabel = 'أول 30 دقيقة';
    } else if (/(?:اول|أول)\s+(?:ساعتين)/i.test(text)) {
      section = '*00:00:00-02:00:00';
      sectionLabel = 'أول ساعتين';
    } else if (/(?:اول|أول)\s+(?:ساعة|ساعه)(?!\s*\d)/i.test(text)) {
      section = '*00:00:00-01:00:00';
      sectionLabel = 'أول ساعة';
    } else {
      const firstHours = text.match(/(?:اول|أول)\s+(\d+(?:\.\d+)?)\s*(?:ساعات|ساعه|ساعة|س)/i);
      if (firstHours) {
        const hrs = parseFloat(firstHours[1]);
        const end = secToHms(hrs * 3600);
        section = `*00:00:00-${end}`;
        sectionLabel = `أول ${hrs} ساعات`;
      }
    }
  }

  if (!section) {
    const firstMins = text.match(/(?:اول|أول)\s+(\d+)\s*(?:دقيقة|دقيقه|دقائق|دقايق|د)/i);
    if (firstMins) {
      const mins = parseInt(firstMins[1], 10);
      const end = secToHms(mins * 60);
      section = `*00:00:00-${end}`;
      sectionLabel = `أول ${mins} دقيقة`;
    }
  }

  if (!section) {
    const fromToHours = text.match(/من\s*(?:الساعة|الساعه|ساعة|ساعه)?\s*(\d+(?:\.\d+)?)\s*(?:الى|إلى|ل)\s*(?:الساعة|الساعه|ساعة|ساعه)?\s*(\d+(?:\.\d+)?)\s*(?:ساعات|ساعة|ساعه)?/i);
    if (fromToHours) {
      const h1 = parseFloat(fromToHours[1]);
      const h2 = parseFloat(fromToHours[2]);
      if (h2 > h1) {
        const start = secToHms(h1 * 3600);
        const end = secToHms(h2 * 3600);
        section = `*${start}-${end}`;
        sectionLabel = `من الساعة ${h1} إلى ${h2}`;
      }
    }
  }

  const tokens = text
    .toLowerCase()
    .replace(/([عفقصك])/g, ' $1 ')
    .trim()
    .split(/\s+/)
    .filter(Boolean);

  for (const t of tokens) {
    if (t === 'صوت' || t === 'mp3' || t === 'ص') { quality = 'audio'; hasExplicitQuality = true; }
    else if (t === '360' || t === 'ضعيف') { quality = '360'; hasExplicitQuality = true; }
    else if (t === '480') { quality = '480'; hasExplicitQuality = true; }
    else if (t === '720' || t === 'عالي' || t === 'عالية' || t === 'ع') { quality = '720'; hasExplicitQuality = true; }
    else if (t === '1080' || t === 'فول' || t === 'ف') { quality = '1080'; hasExplicitQuality = true; }
    else if (t === 'مقسم' || t === 'اجزاء' || t === 'أجزاء' || t === 'ق' || t === 'نص') splitMode = 'split';
    else if (t === 'كامل' || t === 'كلها' || t === 'ك') splitMode = 'full';
  }

  return { quality, splitMode, section, sectionLabel, hasExplicitQuality };
}

function mapVideoItem(v) {
  return {
    id: v.id,
    url: v.webpage_url || v.url || (v.id?.length === 11 ? `https://www.youtube.com/watch?v=${v.id}` : ''),
    title: v.title || 'بدون عنوان',
    duration: v.duration || 0,
    uploader: v.uploader || v.channel || v.creator || 'YouTube',
    channelId: v.channel_id || '',
    timestamp: v.timestamp || v.release_timestamp || 0,
    upload_date: v.upload_date || '',
    published: v.published || '',
    viewCount: v.view_count || 0,
    is_live: Boolean(v.is_live)
  };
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
        '--ignore-errors',
        '--extractor-args', 'youtube:player_skip=webpage,configs,js;skip=hls,dash'
      ], { phone, cookieType: 'yt', timeoutMs: 25000 });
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

async function smartYouTubeSearch(rawQuery, fetchCount = 10, phone = '') {
  let usedQuery = rawQuery.trim();
  let correctionNote = '';

  if (usedQuery.length <= 2) {
    const suggestions = await getYouTubeSuggestions(usedQuery);
    if (suggestions.length > 0) {
      usedQuery = suggestions[0];
      correctionNote = `💡 وسّعت البحث تلقائياً إلى: *${usedQuery}*`;
    }
  }

  try {
    const items = await fetchYouTubeEntries(`ytsearch${fetchCount}:${usedQuery}`, fetchCount, phone);
    if (items.length > 0) return { items, usedQuery, correctionNote };
  } catch (_) {}

  const suggestions = await getYouTubeSuggestions(rawQuery);
  for (const sug of suggestions.slice(0, 2)) {
    if (sug.toLowerCase() === usedQuery.toLowerCase()) continue;
    try {
      const items = await fetchYouTubeEntries(`ytsearch${fetchCount}:${sug}`, fetchCount, phone);
      if (items.length > 0) {
        return {
          items,
          usedQuery: sug,
          correctionNote: `💡 بحثت بأقرب اقتراح من يوتيوب: *${sug}*`
        };
      }
    } catch (_) {}
  }

  const fixedQuery = await askGemini(
    `المستخدم بحث في يوتيوب عن العبارة التالية ولم تظهر نتائج: "${rawQuery}".\n` +
    `اكتب فقط عبارة البحث الصحيحة والأكثر شهرة في يوتيوب بدون أي شرح أو علامات اقتباس.`
  );

  if (fixedQuery && fixedQuery.toLowerCase() !== usedQuery.toLowerCase()) {
    try {
      const items = await fetchYouTubeEntries(`ytsearch${fetchCount}:${fixedQuery}`, fetchCount, phone);
      if (items.length > 0) {
        return {
          items,
          usedQuery: fixedQuery,
          correctionNote: `🤖 صححت عبارة البحث تلقائياً إلى: *${fixedQuery}*`
        };
      }
    } catch (_) {}
  }

  return { items: [], usedQuery, correctionNote: '' };
}

async function subscribeRealYouTubeAccount(phone, channelId) {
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

    const res = await fetch('https://www.youtube.com/youtubei/v1/subscription/subscribe?prettyPrint=false', {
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
      if (idMatch) {
        entries.push({
          id: idMatch[1].trim(),
          title: (titleMatch?.[1] || 'فيديو جديد').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#39;/g, "'"),
          published: pubMatch?.[1] || '',
          uploader: authorMatch?.[1] || ''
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
      const homeItems = await fetchYouTubeEntries('https://www.youtube.com', 8, phone);
      addUnique(homeItems);
    } catch (_) {}
  }

  for (const sub of (st.subscriptions || []).slice(0, 3)) {
    const rssVids = await fetchChannelRssVideos(sub.channelId);
    addUnique(rssVids.slice(0, 2).map((v) => mapVideoItem({ ...v, uploader: sub.channelName, channel_id: sub.channelId })));
  }

  const seedTopics = [...(st.interests?.history || []).slice(0, 5), ...(st.interests?.channels || []).slice(0, 3)];
  if (seedTopics.length > 0) {
    const aiQueriesRaw = await askGemini(
      `بناءً على اهتمامات المستخدم التالية في يوتيوب: ${seedTopics.join(' | ')}\n` +
      `اقترح 2 عبارات بحث قصيرة لاكتشاف فيديوهات جديدة تناسب ذوقه.\n` +
      `أرجع JSON مصفوفة نصوص فقط مثل: ["عبارة 1", "عبارة 2"]`,
      { jsonMode: true, timeoutMs: 8000 }
    );
    if (aiQueriesRaw) {
      try {
        const queries = JSON.parse(aiQueriesRaw);
        for (const q of queries.slice(0, 2)) {
          const items = await fetchYouTubeEntries(`ytsearch5:${q}`, 5, phone);
          addUnique(items);
        }
      } catch (_) {}
    }
  }

  if (collected.length < 5) {
    const fallbackItems = await fetchYouTubeEntries('ytsearch10:أحدث فيديوهات يوتيوب العراق والعرب', 10, phone);
    addUnique(fallbackItems);
  }

  return collected.slice(0, 10);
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
          `📅 النشر: ${formatUploadDateExact(latest)}\n` +
          `🔗 الرابط: ${videoUrl}\n\n` +
          `👇 للتحميل الفوري رد برقم:\n` +
          `*1* ⬅️ تحميل 480p | *2* ⬅️ تحميل 720p HD | *3* ⬅️ صوت MP3`;

        try {
          await sock.sendMessage(jid, {
            image: { url: `https://i.ytimg.com/vi/${latest.id}/hqdefault.jpg` },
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
    `🏠 *القائمة الرئيسية — بوت الواتساب الشامل*\n` +
    `🍪 كوكيزك: يوتيوب (${hasYt ? '✅' : '❌'}) | تيك توك (${hasTt ? '✅' : '❌'})\n\n` +
    `👇 اختار رقم أو اكتب طلبك بأي لهجة:\n` +
    `*1* ⬅️ 🎬 ريلز وشورتس (يوتيوب وتيك توك)\n` +
    `*2* ⬅️ 📺 مقترحات يوتيوب على ذوقك\n` +
    `*3* ⬅️ 🔔 اشتراكاتي وإشعارات القنوات\n` +
    `*4* ⬅️ 💬 دردشة جمناي الذكية (Gemini Pro)\n` +
    `*5* ⬅️ 📄 شرح ترجمة الملازم والصور إلى PDF\n` +
    `*6* ⬅️ 🍪 طريقة رفع كوكيزك الخاص\n` +
    `*7* ⬅️ 🟢 فحص حالة البوت وحسابك\n\n` +
    `💡 *أو مباشرة:* اكتب اسم أي أغنية/فيديو للبحث، أو الصق أي رابط ملف/فيديو، أو ارفع ملزمة PDF/صورة لترجمتها!`
  );
}

// =========================================================================
// 4. تشغيل اتصال WhatsApp Baileys مع دعم مراسلة نفسك + كود الربط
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

  // حفظ رسائل البوت لمنع تكرارها أو فشل التشفير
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

        // إذا كانت الرسالة صادرة من البوت نفسه (مخزنة بـ sentMessagesStore) تجاهلها فوراً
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

        // السماح لصاحب حساب البوت نفسه بمراسلة نفسه (Message Yourself) وتجاهل ردود البوت فقط
        if (msg.key.fromMe) {
          const isBotReply = /^(🏠|⏳|✅|❌|🔎|📄|🖼️|🎬|📺|🔔|💬|🍪|🟢|👥|📦|⚙️|👍|🗑️|⚠️|🌐|📥|🎵|🤖|💡|📭)/.test(text);
          if (isBotReply) continue;
          // إذا كنت تراسل شخصاً آخر من نفس حساب البوت، لا يتدخل البوت في محادثاتك الخاصة مع الناس
          const targetChatPhone = normalizePhone(jid);
          if (botOwnPhone && targetChatPhone !== botOwnPhone && !jid.endsWith('@lid')) {
            continue;
          }
          if (botOwnPhone) phone = botOwnPhone;
        }

        console.log(`[INCOMING] type=${type} jid=${jid} phone=${phone} fromMe=${msg.key.fromMe} text="${text.slice(0, 40)}"`);

        const allowed = isUserAllowed(phone) || (jid.endsWith('@lid') && allowedUsers.length > 0) || (msg.key.fromMe && phone === botOwnPhone);
        if (!allowed) {
          console.log(`[IGNORED] الرقم ${phone} غير موجود في قائمة المسموح لهم.`);
          continue;
        }

        const effectivePhone = isUserAllowed(phone) ? phone : (botOwnPhone || ADMIN_PHONE || allowedUsers[0]);
        const st = getUserState(effectivePhone);

        // أ. استقبال الملفات (كوكيز المستخدم أو ملازم PDF للترجمة)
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

        // ج. معالجة الردود الرقمية التفاعلية للقوائم النشطة (1-9)
        if (/^\d{1,2}$/.test(text) && st.pendingMenu) {
          const choice = parseInt(text, 10);
          const menu = st.pendingMenu;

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
              await sock.sendMessage(jid, { text: '📺 جاي أجهزلك مقترحات يوتيوب على ذوقك...' });
              const feedItems = await buildYouTubeRecommendations(effectivePhone);
              st.searchCache = { results: feedItems, page: 0, query: 'مقترحات', mode: 'feed' };
              st.pendingMenu = { type: 'search_results' };
              saveUserState(effectivePhone, st);
              const listText = feedItems.map((v, i) => `*${i + 1}.* ${v.title}\n   📺 ${v.uploader} | ⏱ ${formatDuration(v.duration)}`).join('\n\n');
              await sock.sendMessage(jid, {
                text: `📺 *مقترحات يوتيوب لك:*\n\n${listText}\n\n👇 رد برقم الفيديو (1-${feedItems.length}) لاختيار الدقة، أو *0* للرئيسية:`
              });
              continue;
            }
            if (choice === 3) {
              const subs = st.subscriptions || [];
              if (!subs.length) {
                await sock.sendMessage(jid, {
                  text: '📭 ما عندك قنوات مضافة بعد.\nاكتب: *اشترك بقناة [اسم القناة]* لإضافتها وتفعيل إشعاراتها.'
                });
              } else {
                const list = subs.map((s, i) => `${i + 1}. ${s.channelName}`).join('\n');
                await sock.sendMessage(jid, {
                  text: `🔔 *قنواتك المشترك بيها (${subs.length}):*\n\n${list}\n\n💡 لفحص الجديد اكتب: *فحص القنوات*\n💡 للحذف اكتب: *الغاء اشتراك 1*`
                });
              }
              continue;
            }
            if (choice === 4) {
              st.chatMode = true;
              st.pendingMenu = null;
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, {
                text: '💬 *دخلت وضع دردشة جمناي (Gemini Pro)!*\nاسألني أي سؤال دراسي أو برمجي أو عام، وللخروج اكتب *0* أو *القائمة*.'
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
                  `🍪 *طريقة رفع كوكيزك الخاص (لكل مستخدم بشكل مستقل):*\n\n` +
                  `1. استخرج ملف الكوكيز من متصفحك بصيغة *Netscape (cookies.txt)*.\n` +
                  `2. أرسل الملف كمستند هنا بالمحادثة واكتب معاه بالوصف:\n` +
                  `   • *كوكيز يوتيوب* (لحسابك في يوتيوب والاشتراكات)\n` +
                  `   • *كوكيز تيك توك* (لصفحة For You الخاصة بيك)`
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
                  `🍪 كوكيز يوتيوب الخاص بك: ${hasYt ? 'مفعّل ✅' : 'غير مرفوع ❌'}\n` +
                  `🎵 كوكيز تيك توك الخاص بك: ${hasTt ? 'مفعّل ✅' : 'غير مرفوع ❌'}\n` +
                  `🔔 اشتراكاتك: ${(st.subscriptions || []).length} قناة\n` +
                  `🧠 ذكاء جمناي: ${process.env.GEMINI_API_KEY ? 'مفعّل ✅' : 'غير مضاف'}`
              });
              continue;
            }
          }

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

          if (menu.type === 'search_results') {
            const item = st.searchCache?.results?.[choice - 1];
            if (item) {
              st.pendingMenu = {
                type: 'video_options',
                url: `https://www.youtube.com/watch?v=${item.id}`,
                title: item.title,
                uploader: item.uploader,
                channelId: item.channelId,
                duration: item.duration
              };
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, {
                text:
                  `🎬 *${item.title}*\n` +
                  `📺 ${item.uploader} | ⏱ ${formatDuration(item.duration)}\n\n` +
                  `👇 رد برقم الخيار المطلوب:\n` +
                  `*1* ⬅️ تحميل مباشر (480p)\n` +
                  `*2* ⬅️ جودة عالية (720p HD)\n` +
                  `*3* ⬅️ أعلى جودة (1080p Full HD)\n` +
                  `*4* ⬅️ صوت فقط (MP3)\n` +
                  `*5* ⬅️ تقسيم إلى أجزاء (كل جزء نص ساعة)\n` +
                  `*6* ⬅️ 🔔 الاشتراك بهذه القناة\n` +
                  `*0* ⬅️ رجوع`
              });
              continue;
            }
          }

          if (menu.type === 'video_options') {
            if (choice === 6 && menu.channelId) {
              const subs = st.subscriptions || [];
              if (!subs.some((s) => s.channelId === menu.channelId)) {
                const realOk = await subscribeRealYouTubeAccount(effectivePhone, menu.channelId);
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

        // د. معالجة أي رابط مباشرة (سحب ملفات 2GB أو خيارات فيديو)
        const urlMatch = text.match(/(https?:\/\/[^\s]+)/i);
        if (urlMatch) {
          const cleanUrl = urlMatch[1].replace(/[)>\]"']+$/, '');
          const surroundingText = text.replace(urlMatch[1], ' ').trim();
          const options = parseModifiers(surroundingText);

          const downloadedAsFile = await tryAnalyzeAndDownloadAnyFile(sock, jid, cleanUrl);
          if (downloadedAsFile) continue;

          if (options.hasExplicitQuality || options.section || options.splitMode === 'split' || options.splitMode === 'full') {
            await processMediaDownloadWhatsApp(sock, jid, effectivePhone, {
              url: cleanUrl,
              quality: options.quality,
              splitMode: options.splitMode,
              section: options.section,
              sectionLabel: options.sectionLabel
            });
            continue;
          }

          await sock.sendMessage(jid, { text: '🔎 جاي أفحص الرابط وأجهزلك خياراته...' });
          let linkTitle = '';
          let linkDur = 0;
          try {
            const infoRaw = await runYtDlp([cleanUrl, '--dump-json', '--skip-download'], {
              phone: effectivePhone,
              cookieType: /youtube\.com|youtu\.be/i.test(cleanUrl) ? 'yt' : (/tiktok\.com/i.test(cleanUrl) ? 'tt' : 'none'),
              extraArgs: ['--impersonate', 'chrome'],
              timeoutMs: 20000
            });
            const info = JSON.parse(infoRaw.trim().split('\n')[0]);
            linkTitle = info.title || '';
            linkDur = info.duration || 0;
          } catch (_) {}

          st.pendingMenu = { type: 'video_options', url: cleanUrl, title: linkTitle || cleanUrl, duration: linkDur };
          saveUserState(effectivePhone, st);

          const durNote = linkDur ? `\n⏱ المدة: ${formatDuration(linkDur)}` : '';
          await sock.sendMessage(jid, {
            text:
              `⚙️ *خيارات التحميل:*\n` +
              `🎬 ${linkTitle || cleanUrl}${durNote}\n\n` +
              `👇 رد برقم الخيار المطلوب:\n` +
              `*1* ⬅️ تحميل مباشر (480p)\n` +
              `*2* ⬅️ جودة عالية (720p HD)\n` +
              `*3* ⬅️ أعلى جودة (1080p Full HD)\n` +
              `*4* ⬅️ صوت فقط (MP3)\n` +
              `*5* ⬅️ تقسيم إلى أجزاء (كل جزء نص ساعة)\n` +
              `*0* ⬅️ إلغاء ورجوع`
          });
          continue;
        }

        // =========================================================================
        // هـ. 🧠 تمرير كل رسالة نصية عبر Gemini أولاً لفهم القصد بأي لهجة وخطأ إملائي
        // =========================================================================
        const adminFlag = isAdminUser(effectivePhone);
        const intentObj = await understandUserMessageWithGemini(text, {
          isAdmin: adminFlag,
          hasPendingMenu: Boolean(st.pendingMenu),
          chatMode: Boolean(st.chatMode)
        });

        console.log('[GEMINI_INTENT]', JSON.stringify(intentObj));

        if (intentObj && intentObj.action) {
          const act = intentObj.action;
          const target = (intentObj.target || '').trim();

          if (act === 'main_menu') {
            st.chatMode = false;
            st.pendingMenu = { type: 'main_menu' };
            saveUserState(effectivePhone, st);
            await sock.sendMessage(jid, { text: getMainMenuText(effectivePhone) });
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
            await sock.sendMessage(jid, { text: '📺 جاي أجهزلك مقترحات يوتيوب على ذوقك...' });
            const feedItems = await buildYouTubeRecommendations(effectivePhone);
            st.searchCache = { results: feedItems, page: 0, query: 'مقترحات', mode: 'feed' };
            st.pendingMenu = { type: 'search_results' };
            saveUserState(effectivePhone, st);
            const listText = feedItems.map((v, i) => `*${i + 1}.* ${v.title}\n   📺 ${v.uploader} | ⏱ ${formatDuration(v.duration)}`).join('\n\n');
            await sock.sendMessage(jid, {
              text: `📺 *مقترحات يوتيوب لك:*\n\n${listText}\n\n👇 رد برقم الفيديو (1-${feedItems.length}) لاختيار الدقة، أو *0* للرئيسية:`
            });
            continue;
          }

          if (act === 'subscriptions_list') {
            const subs = st.subscriptions || [];
            if (!subs.length) {
              await sock.sendMessage(jid, {
                text: '📭 ما عندك قنوات مضافة بعد.\nكولي مثلاً: *اشترك بقناة فلان* وراح أضيفها وأفعل إشعاراتها.'
              });
            } else {
              const list = subs.map((s, i) => `${i + 1}. ${s.channelName}`).join('\n');
              await sock.sendMessage(jid, {
                text: `🔔 *قنواتك المشترك بيها (${subs.length}):*\n\n${list}\n\n💡 لفحص الجديد كولي: *فحص القنوات*\n💡 للحذف كولي: *الغاء اشتراك 1*`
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
            const items = await fetchYouTubeEntries(`ytsearch5:${target}`, 5, effectivePhone);
            const matched = items.find((it) => it.uploader.toLowerCase().includes(target.toLowerCase())) || items[0];
            if (!matched || !matched.channelId) {
              await sock.sendMessage(jid, { text: `❌ ما كدرت ألكه قناة بهذا الاسم ("${target}").` });
              continue;
            }
            const subs = st.subscriptions || [];
            if (subs.some((s) => s.channelId === matched.channelId)) {
              await sock.sendMessage(jid, { text: `✅ إنت مشترك أصلاً بقناة *${matched.uploader}*.` });
              continue;
            }
            const realOk = await subscribeRealYouTubeAccount(effectivePhone, matched.channelId);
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
              removed = subs.splice(num - 1, 1)[0];
            } else {
              const idx = subs.findIndex((s) => s.channelName.toLowerCase().includes(target.toLowerCase()));
              if (idx !== -1) removed = subs.splice(idx, 1)[0];
            }
            if (!removed) {
              await sock.sendMessage(jid, { text: 'ما لكيت هاي القناة باشتراكاتك.' });
            } else {
              st.subscriptions = subs;
              saveUserState(effectivePhone, st);
              await sock.sendMessage(jid, { text: `🗑️ تم إلغاء الاشتراك من قناة: *${removed.channelName}*` });
            }
            continue;
          }

          if (act === 'chat_mode_on') {
            st.chatMode = true;
            st.pendingMenu = null;
            saveUserState(effectivePhone, st);
            await sock.sendMessage(jid, {
              text: '💬 *دخلت وضع دردشة جمناي (Gemini Pro)!*\nاسألني أي سؤال دراسي أو برمجي أو عام، وللخروج اكتب *القائمة* أو *0*.'
            });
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

          if (act === 'chat_reply') {
            const finalReply = intentObj.reply || await askGemini(
              `أجب المستخدم باللهجة العراقية الواضحة والمهذبة (أو بالإنجليزية إذا طلب شرحاً دراسياً أو كوداً برمجياً):\n${text}`,
              { model: 'gemini-2.5-pro', timeoutMs: 30000 }
            );
            await sock.sendMessage(jid, { text: finalReply || 'هلا بيك! اكتب *قائمه* حتى أطلعلك كل الخدمات.' });
            continue;
          }

          if (act === 'search_youtube') {
            const searchQuery = target || text;
            await sock.sendMessage(jid, { text: `🔍 جاي أدور بيوتيوب على: "${searchQuery}"...` });
            const { items, correctionNote } = await smartYouTubeSearch(searchQuery, 8, effectivePhone);
            if (!items.length) {
              await sock.sendMessage(jid, { text: `❌ ما لكيت نتائج لـ "${searchQuery}".` });
              continue;
            }

            st.searchCache = { results: items, page: 0, query: searchQuery, mode: 'search' };
            st.pendingMenu = { type: 'search_results' };
            saveUserState(effectivePhone, st);

            const cardsText = items
              .map((v, i) => `*${i + 1}.* ${v.title}\n   📺 ${v.uploader} | ⏱ ${formatDuration(v.duration)} | 📅 ${formatUploadDateExact(v)}`)
              .join('\n\n');

            await sock.sendMessage(jid, {
              text:
                `${correctionNote ? correctionNote + '\n\n' : ''}` +
                `🔎 *نتائج البحث (${items.length}):*\n\n${cardsText}\n\n` +
                `👇 رد برقم الفيديو (1-${items.length}) لاختيار الدقة، أو *0* للرئيسية:`
            });
            continue;
          }
        }

        // خطة احتياطية في حال تعطل Gemini API مؤقتاً
        if (/^(قائمة|قائمه|القائمة|القائمه|رجوع|خروج|ابدأ|ابدا|start|menu)$/i.test(text)) {
          st.chatMode = false;
          st.pendingMenu = { type: 'main_menu' };
          saveUserState(effectivePhone, st);
          await sock.sendMessage(jid, { text: getMainMenuText(effectivePhone) });
          continue;
        }

        await sock.sendMessage(jid, { text: `🔍 جاي أدور بيوتيوب على: "${text}"...` });
        const { items, correctionNote } = await smartYouTubeSearch(text, 8, effectivePhone);
        if (!items.length) {
          await sock.sendMessage(jid, { text: `❌ ما لكيت نتائج لـ "${text}".` });
          continue;
        }
        st.searchCache = { results: items, page: 0, query: text, mode: 'search' };
        st.pendingMenu = { type: 'search_results' };
        saveUserState(effectivePhone, st);
        const cardsText = items
          .map((v, i) => `*${i + 1}.* ${v.title}\n   📺 ${v.uploader} | ⏱ ${formatDuration(v.duration)} | 📅 ${formatUploadDateExact(v)}`)
          .join('\n\n');
        await sock.sendMessage(jid, {
          text:
            `${correctionNote ? correctionNote + '\n\n' : ''}` +
            `🔎 *نتائج البحث (${items.length}):*\n\n${cardsText}\n\n` +
            `👇 رد برقم الفيديو (1-${items.length}) لاختيار الدقة، أو *0* للرئيسية:`
        });
      } catch (msgErr) {
        console.error('[WA_MSG_ERR]', msgErr.message);
      }
    }
  });
}

startWhatsAppBot();

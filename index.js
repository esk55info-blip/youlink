const {
  default: makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion,
  Browsers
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

const PORT = process.env.PORT || 7860;
http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('WhatsApp AI & YouTube Bridge is Running 24/7!');
}).listen(PORT, () => console.log('Server listening on port', PORT));

const AUTH_DIR = '/app/auth';
const CACHE_FILE = `${AUTH_DIR}/search_cache.json`;
const SUBS_FILE = `${AUTH_DIR}/subscriptions.json`;
const INTERESTS_FILE = `${AUTH_DIR}/interests.json`;

const sentByBot = new Set();
let searchSessionKeys = [];
let activeSock = null;
let selfChatJid = '';
let lastNotifiedItem = null;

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

let searchCache = readJson(CACHE_FILE, { results: [], page: 0, query: '', mode: 'search' });
let subscriptions = readJson(SUBS_FILE, []);
let userInterests = readJson(INTERESTS_FILE, { topics: [], channels: [], history: [] });

function recordInterest(title, channel = '') {
  if (title) {
    userInterests.history = [title, ...userInterests.history.filter((t) => t !== title)].slice(0, 20);
  }
  if (channel) {
    userInterests.channels = [channel, ...userInterests.channels.filter((c) => c !== channel)].slice(0, 15);
  }
  writeJson(INTERESTS_FILE, userInterests);
}

const HAS_COOKIES = fs.existsSync('/tmp/cookies.txt');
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

function runYtDlp(args, { useCookies = true, extraArgs = [], timeoutMs = 1000 * 60 * 12 } = {}) {
  const cookieArgs = useCookies && HAS_COOKIES ? ['--cookies', '/tmp/cookies.txt'] : [];
  return execCmd('yt-dlp', [...BASE_YTDLP_ARGS, ...cookieArgs, ...extraArgs, ...args], timeoutMs);
}

async function askGemini(prompt, { jsonMode = false, timeoutMs = 15000 } = {}) {
  const apiKey = (process.env.GEMINI_API_KEY || '').trim();
  if (!apiKey) return null;

  try {
    const url = `https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key=${encodeURIComponent(apiKey)}`;
    const body = {
      contents: [{ parts: [{ text: prompt }] }],
      generationConfig: {
        temperature: 0.3,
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

async function downloadDirectFile(url, destPath) {
  const res = await fetch(url, {
    redirect: 'follow',
    headers: {
      'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
    },
    signal: AbortSignal.timeout(1000 * 60 * 6)
  });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  const contentType = (res.headers.get('content-type') || '').toLowerCase();
  if (contentType.includes('text/html')) throw new Error('HTML_PAGE');
  const fileStream = fs.createWriteStream(destPath);
  await pipeline(Readable.fromWeb(res.body), fileStream);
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

function formatViews(num) {
  if (!num || isNaN(num)) return '';
  const n = Number(num);
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
  return String(n);
}

function formatRelativeUploadTime(v) {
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

  if (!uploadMs) return 'غير محدد';
  const diffSec = Math.max(0, Math.floor((Date.now() - uploadMs) / 1000));
  const mins = Math.floor(diffSec / 60);
  const hours = Math.floor(diffSec / 3600);
  const days = Math.floor(diffSec / 86400);
  const months = Math.floor(days / 30);
  const years = Math.floor(days / 365);

  if (mins < 60) return `قبل ${Math.max(1, mins)} دقيقة`;
  if (hours < 24) return hours === 1 ? 'قبل ساعة' : hours === 2 ? 'قبل ساعتين' : `قبل ${hours} ساعات`;
  if (days < 30) return days === 1 ? 'قبل يوم' : days === 2 ? 'قبل يومين' : `قبل ${days} أيام`;
  if (months < 12) return months === 1 ? 'قبل شهر' : months === 2 ? 'قبل شهرين' : `قبل ${months} أشهر`;
  return years === 1 ? 'قبل سنة' : years === 2 ? 'قبل سنتين' : `قبل ${years} سنوات`;
}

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
  const pattern = `/tmp/part_${idPrefix}_%03d.mp4`;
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
    .filter((f) => f.startsWith(`part_${idPrefix}_`) && f.endsWith('.mp4'))
    .sort()
    .map((f) => `/tmp/${f}`);
}

// استخراج الدقة + وضع التقسيم + النطاق الزمني المطلوب (مثل: اول 3 ساعات، من ساعة 3 الى 6، أو 00:00:00-03:00:00)
function parseModifiers(rawMod) {
  const text = (rawMod || '').trim();
  let quality = '480';
  let splitMode = 'auto';
  let section = '';
  let sectionLabel = '';

  // 1. صيغة طابع زمني صريح مثل 00:00:00-03:00:00 أو 03:00:00-06:00:00
  const explicitRange = text.match(/(\d{1,2}:\d{2}(?::\d{2})?)\s*[-–—]\s*(\d{1,2}:\d{2}(?::\d{2})?)/);
  if (explicitRange) {
    const start = normalizeTimestamp(explicitRange[1]);
    const end = normalizeTimestamp(explicitRange[2]);
    section = `*${start}-${end}`;
    sectionLabel = `من ${start} إلى ${end}`;
  }

  // 2. صيغة "اول X ساعات" أو "أول ساعتين" أو "اول ساعة"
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

  // 3. صيغة "اول X دقيقة"
  if (!section) {
    const firstMins = text.match(/(?:اول|أول)\s+(\d+)\s*(?:دقيقة|دقيقه|دقائق|دقايق|د)/i);
    if (firstMins) {
      const mins = parseInt(firstMins[1], 10);
      const end = secToHms(mins * 60);
      section = `*00:00:00-${end}`;
      sectionLabel = `أول ${mins} دقيقة`;
    }
  }

  // 4. صيغة "من ساعة X الى Y" أو "من X الى Y ساعات"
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
    if (t === 'صوت' || t === 'mp3' || t === 'ص') quality = 'audio';
    else if (t === '360' || t === 'ضعيف') quality = '360';
    else if (t === '480') quality = '480';
    else if (t === '720' || t === 'عالي' || t === 'عالية' || t === 'ع') quality = '720';
    else if (t === '1080' || t === 'فول' || t === 'ف') quality = '1080';
    else if (t === 'مقسم' || t === 'اجزاء' || t === 'أجزاء' || t === 'ق') splitMode = 'split';
    else if (t === 'كامل' || t === 'ك') splitMode = 'full';
  }

  return { quality, splitMode, section, sectionLabel };
}

function mapVideoItem(v) {
  return {
    id: v.id,
    title: v.title,
    duration: v.duration || 0,
    uploader: v.uploader || v.channel || 'YouTube',
    channelId: v.channel_id || '',
    timestamp: v.timestamp || v.release_timestamp || 0,
    upload_date: v.upload_date || '',
    published: v.published || '',
    viewCount: v.view_count || 0
  };
}

async function fetchYouTubeEntries(ytTarget, limit = 10) {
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

  try {
    const raw = await runYtDlp([
      ytTarget,
      '--dump-json',
      '--no-download',
      '--ignore-errors',
      '--extractor-args', 'youtube:player_skip=webpage,configs,js;skip=hls,dash'
    ], { timeoutMs: 22000 });
    const items = parseLines(raw);
    if (items.length > 0) return items;
  } catch (_) {}

  const rawFlat = await runYtDlp([
    ytTarget,
    '--dump-json',
    '--flat-playlist',
    '--ignore-errors'
  ], { timeoutMs: 25000 });
  return parseLines(rawFlat);
}

async function smartYouTubeSearch(rawQuery) {
  let usedQuery = rawQuery.trim();
  let correctionNote = '';

  if (usedQuery.length <= 2) {
    const suggestions = await getYouTubeSuggestions(usedQuery);
    if (suggestions.length > 0) {
      usedQuery = suggestions[0];
      correctionNote = `💡 تم توسيع البحث تلقائياً إلى: *${usedQuery}*`;
    }
  }

  try {
    const items = await fetchYouTubeEntries(`ytsearch10:${usedQuery}`, 10);
    if (items.length > 0) return { items, usedQuery, correctionNote };
  } catch (_) {}

  const suggestions = await getYouTubeSuggestions(rawQuery);
  for (const sug of suggestions.slice(0, 2)) {
    if (sug.toLowerCase() === usedQuery.toLowerCase()) continue;
    try {
      const items = await fetchYouTubeEntries(`ytsearch10:${sug}`, 10);
      if (items.length > 0) {
        return {
          items,
          usedQuery: sug,
          correctionNote: `💡 تم البحث بأقرب اقتراح من يوتيوب: *${sug}*`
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
      const items = await fetchYouTubeEntries(`ytsearch10:${fixedQuery}`, 10);
      if (items.length > 0) {
        return {
          items,
          usedQuery: fixedQuery,
          correctionNote: `🤖 تم تصحيح البحث تلقائياً إلى: *${fixedQuery}*`
        };
      }
    } catch (_) {}
  }

  return { items: [], usedQuery, correctionNote: '' };
}

async function subscribeRealYouTubeAccount(channelId) {
  if (!HAS_COOKIES || !channelId) return false;
  try {
    const cookieLines = fs.readFileSync('/tmp/cookies.txt', 'utf8').split('\n');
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
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
      },
      body: JSON.stringify({
        context: {
          client: { clientName: 'WEB', clientVersion: '2.20261101.00.00' }
        },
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

async function checkSubscriptionsForNewVideos(manualCheck = false) {
  if (!activeSock || !selfChatJid || subscriptions.length === 0) return 0;

  let newCount = 0;
  for (const sub of subscriptions) {
    const videos = await fetchChannelRssVideos(sub.channelId);
    if (!videos.length) continue;

    const latest = videos[0];
    if (!sub.lastVideoId) {
      sub.lastVideoId = latest.id;
      writeJson(SUBS_FILE, subscriptions);
      continue;
    }

    if (latest.id !== sub.lastVideoId) {
      sub.lastVideoId = latest.id;
      writeJson(SUBS_FILE, subscriptions);
      newCount++;

      lastNotifiedItem = {
        id: latest.id,
        title: latest.title,
        uploader: sub.channelName || latest.uploader,
        published: latest.published
      };

      searchCache.results = [mapVideoItem(lastNotifiedItem), ...searchCache.results.filter((x) => x.id !== latest.id)].slice(0, 12);
      writeJson(CACHE_FILE, searchCache);

      const caption =
        `🔔 *إشعار حلقة / فيديو جديد!*\n` +
        `📺 القناة: *${sub.channelName || latest.uploader}*\n` +
        `🎬 العنوان: *${latest.title}*\n` +
        `🕒 النشر: ${formatRelativeUploadTime(latest)}\n` +
        `━━━━━━━━━━━━━━\n` +
        `⚡ إذا أردت تحميله الآن أرسل:\n` +
        `• *1* (فيديو 480p) • *1ع* (720p) • *1ص* (صوت)`;

      try {
        const sent = await activeSock.sendMessage(selfChatJid, {
          image: { url: `https://i.ytimg.com/vi/${latest.id}/hqdefault.jpg` },
          caption
        });
        if (sent?.key?.id) sentByBot.add(sent.key.id);
      } catch (_) {
        const sent = await activeSock.sendMessage(selfChatJid, { text: caption });
        if (sent?.key?.id) sentByBot.add(sent.key.id);
      }
    }
  }

  if (manualCheck && newCount === 0 && activeSock && selfChatJid) {
    const sent = await activeSock.sendMessage(selfChatJid, {
      text: `✅ تم فحص *${subscriptions.length}* قناة مشترك بها، لا توجد حلقات جديدة حالياً.`
    });
    if (sent?.key?.id) sentByBot.add(sent.key.id);
  }

  return newCount;
}

async function buildYouTubeRecommendations() {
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

  if (HAS_COOKIES) {
    try {
      const homeItems = await fetchYouTubeEntries('https://www.youtube.com', 8);
      addUnique(homeItems);
    } catch (_) {}
  }

  for (const sub of subscriptions.slice(0, 4)) {
    const rssVids = await fetchChannelRssVideos(sub.channelId);
    addUnique(rssVids.slice(0, 2).map((v) => mapVideoItem({ ...v, uploader: sub.channelName, channel_id: sub.channelId })));
  }

  const seedTopics = [...userInterests.history.slice(0, 6), ...userInterests.channels.slice(0, 4)];
  if (seedTopics.length > 0) {
    const aiQueriesRaw = await askGemini(
      `بناءً على اهتمامات المستخدم التالية في يوتيوب: ${seedTopics.join(' | ')}\n` +
      `اقترح 2 عبارات بحث قصيرة لاكتشاف فيديوهات أو حلقات جديدة وممتعة تناسب ذوقه بالضبط.\n` +
      `أرجع النتيجة بصيغة JSON مصفوفة نصوص فقط مثل: ["عبارة 1", "عبارة 2"]`,
      { jsonMode: true, timeoutMs: 8000 }
    );
    if (aiQueriesRaw) {
      try {
        const queries = JSON.parse(aiQueriesRaw);
        for (const q of queries.slice(0, 2)) {
          const items = await fetchYouTubeEntries(`ytsearch4:${q}`, 4);
          addUnique(items);
        }
      } catch (_) {}
    }
  }

  if (collected.length < 4) {
    const fallbackItems = await fetchYouTubeEntries('ytsearch8:أحدث فيديوهات يوتيوب العراق والعرب', 8);
    addUnique(fallbackItems);
  }

  return collected.slice(0, 12);
}

let rssTimerStarted = false;

async function startBot() {
  const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
  const { version } = await fetchLatestBaileysVersion();

  const sock = makeWASocket({
    version,
    auth: state,
    logger: pino({ level: 'silent' }),
    browser: Browsers.ubuntu('Chrome'),
    syncFullHistory: false,
    markOnlineOnConnect: false
  });

  activeSock = sock;

  if (!sock.authState.creds.registered && process.env.PHONE_NUMBER) {
    setTimeout(async () => {
      try {
        const cleanNum = process.env.PHONE_NUMBER.replace(/[^0-9]/g, '');
        const code = await sock.requestPairingCode(cleanNum);
        console.log('\n=========================================');
        console.log('PAIRING CODE:', code);
        console.log('=========================================\n');
      } catch (e) {
        console.error('Pairing error:', e.message);
      }
    }, 6000);
  }

  sock.ev.on('creds.update', saveCreds);

  sock.ev.on('connection.update', ({ connection, lastDisconnect }) => {
    if (connection === 'open') {
      activeSock = sock;
      const myNum = (sock.user?.id || state.creds?.me?.id || '').split(':')[0].split('@')[0];
      if (myNum) selfChatJid = `${myNum}@s.whatsapp.net`;
      console.log('Connected to WhatsApp successfully! Self JID:', selfChatJid);

      if (!rssTimerStarted) {
        rssTimerStarted = true;
        setTimeout(() => checkSubscriptionsForNewVideos(false), 30000);
        setInterval(() => checkSubscriptionsForNewVideos(false), 10 * 60 * 1000);
      }
    } else if (connection === 'close') {
      const statusCode = lastDisconnect?.error?.output?.statusCode;
      if (statusCode === DisconnectReason.connectionReplaced) {
        console.log('Another bot instance took over. Exiting cleanly.');
        process.exit(0);
      }
      if (statusCode === DisconnectReason.loggedOut) {
        console.error('WhatsApp session logged out! Delete auth.enc and re-link.');
        process.exit(1);
      }
      console.log('Connection closed, reconnecting in 3s... code:', statusCode);
      setTimeout(() => startBot(), 3000);
    }
  });

  sock.ev.on('messages.upsert', async ({ messages }) => {
    const msg = messages[0];
    if (!msg?.message) return;
    if (sentByBot.has(msg.key.id)) return;
    if (!msg.key.fromMe) return;

    const remoteJid = msg.key.remoteJid || '';
    if (
      remoteJid.endsWith('@g.us') ||
      remoteJid.endsWith('@broadcast') ||
      remoteJid.endsWith('@newsletter')
    ) {
      return;
    }

    const myNum = (sock.user?.id || state.creds?.me?.id || '').split(':')[0].split('@')[0];
    const myLid = (sock.user?.lid || state.creds?.me?.lid || '').split(':')[0].split('@')[0];
    const remoteId = remoteJid.split(':')[0].split('@')[0];

    const isSelfChat =
      (myNum && remoteId === myNum) ||
      (myLid && remoteId === myLid);

    if (!isSelfChat) return;
    selfChatJid = remoteJid;

    const text = (
      msg.message.conversation ||
      msg.message.extendedTextMessage?.text ||
      msg.message.imageMessage?.caption ||
      msg.message.videoMessage?.caption ||
      ''
    ).trim();

    if (!text) return;
    if (/^(⏳|🔍|🔎|📥|✅|❌|🎬|✂️|🧹|🟢|🤖|💡|🔔|📋|👍|📺|\*1\.\*|\*6\.\*|رقم غير موجود|لم يتم العثور|لا توجد نتائج|قائمة البحث فارغة|وصلت إلى نهاية)/.test(text)) return;

    console.log('[CMD]', text.slice(0, 70));

    const reply = async (content, trackForCleanup = false) => {
      const targetSock = activeSock || sock;
      const sent = await targetSock.sendMessage(remoteJid, content);
      if (sent?.key?.id) {
        sentByBot.add(sent.key.id);
        if (trackForCleanup) searchSessionKeys.push(sent.key);
      }
      return sent;
    };

    const deleteKeys = async (keys) => {
      const targetSock = activeSock || sock;
      for (const k of keys) {
        try {
          await targetSock.sendMessage(remoteJid, { delete: k });
          await new Promise((r) => setTimeout(r, 150));
        } catch (_) {}
      }
    };

    const cleanSearchMessages = async (extraKeys = []) => {
      const toDelete = [...searchSessionKeys, ...extraKeys];
      searchSessionKeys = [];
      if (toDelete.length > 0) await deleteKeys(toDelete);
    };

    const showVideoCardsPage = async (pageIndex) => {
      const perPage = 5;
      const start = pageIndex * perPage;
      const slice = searchCache.results.slice(start, start + perPage);

      if (!slice.length) {
        return reply({ text: 'لا توجد نتائج إضافية حالياً.' }, true);
      }

      for (let i = 0; i < slice.length; i++) {
        const v = slice[i];
        const num = start + i + 1;
        const viewsText = formatViews(v.viewCount) ? `  |  👁 ${formatViews(v.viewCount)}` : '';
        const cardCaption =
          `*${num}.* ${v.title}\n` +
          `📺 ${v.uploader || 'YouTube'}\n` +
          `⏱ ${formatDuration(v.duration)}  |  📅 ${formatRelativeUploadTime(v)}${viewsText}\n` +
          `⚡ *${num}* فيديو • *${num}ع* HD • *${num}ف* 1080 • *${num}ص* صوت`;

        try {
          await reply({
            image: { url: `https://i.ytimg.com/vi/${v.id}/hqdefault.jpg` },
            caption: cardCaption
          }, true);
        } catch (_) {
          await reply({ text: cardCaption }, true);
        }
        await new Promise((r) => setTimeout(r, 200));
      }

      const hasMore = searchCache.results.length > start + perPage;
      const isFeed = searchCache.mode === 'feed';
      const controlFooter =
        `📋 *خيارات التحكم (${start + 1} - ${start + slice.length}):*\n` +
        `• أرسل رقم الفيديو للتحميل (مثل: *${start + 1}* أو *${start + 1}ع* أو *${start + 1}ص* أو *${start + 1}ق*)\n` +
        `• *اشتراك ${start + 1}* ⬅️ الاشتراك بقناة الفيديو وتفعيل الإشعارات\n` +
        (isFeed ? `• *عجبني ${start + 1}* ⬅️ تدريب المقترحات على نفس هذا المحتوى\n` : '') +
        (hasMore ? `• *المزيد* ⬅️ عرض الدفعة التالية\n` : '') +
        `• *مسح* ⬅️ تنظيف القائمة من المحادثة`;

      await reply({ text: controlFooter }, true);
    };

    const sendMedia = async (url, { quality = '480', splitMode = 'auto', section = '', sectionLabel = '' } = {}, metaItem = null, triggerMsgKey = null) => {
      const id = Date.now();
      let outFile = '';
      let splitFiles = [];
      const statusKeys = [];
      if (triggerMsgKey) statusKeys.push(triggerMsgKey);

      const customTitle = metaItem?.title || '';
      if (metaItem) recordInterest(metaItem.title, metaItem.uploader);

      const isYouTube = /(?:youtube\.com|youtu\.be)/i.test(url);
      const isKick = /kick\.com/i.test(url);
      const sectionArgs = section ? ['--download-sections', section] : [];

      const runSmartDownload = async (dlArgs) => {
        // لمنصة Kick نستخدم تقمص متصفح Chrome أولاً لتجاوز Cloudflare
        if (isKick) {
          try {
            return await runYtDlp(dlArgs, {
              useCookies: false,
              extraArgs: ['--impersonate', 'chrome']
            });
          } catch (_) {
            // خطة بديلة إذا لم تتوفر مكتبة curl_cffi
          }
        }

        try {
          return await runYtDlp(dlArgs, { useCookies: isYouTube });
        } catch (firstErr) {
          try {
            return await runYtDlp(dlArgs, {
              useCookies: false,
              extraArgs: [
                '--no-check-certificates',
                '--impersonate', 'chrome'
              ]
            });
          } catch (_) {
            try {
              return await runYtDlp(dlArgs, {
                useCookies: false,
                extraArgs: [
                  '--no-check-certificates',
                  '--user-agent',
                  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36'
                ]
              });
            } catch (_) {
              throw firstErr;
            }
          }
        }
      };

      try {
        const label = quality === 'audio' ? 'صوت MP3' : `دقة ${quality}p`;
        const rangeNote = sectionLabel ? ` | ⏱ ${sectionLabel}` : '';
        const statusMsg = await reply({ text: `⏳ جاري التحميل (${label}${rangeNote})، انتظر قليلاً...` });
        if (statusMsg?.key) statusKeys.push(statusMsg.key);

        if (quality === 'audio') {
          outFile = `/tmp/audio_${id}.mp3`;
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
          const safeName = `${(customTitle || 'audio').replace(/[\\/:*?"<>|]/g, '_')}.mp3`;

          if (sizeMB < 95) {
            await reply({ audio: { url: outFile }, mimetype: 'audio/mpeg', ptt: false });
            await reply({ text: `🎵 *${customTitle || 'تم تحميل الصوت'}*${rangeNote} (${sizeMB.toFixed(1)} MB)` });
          } else {
            await reply({
              document: { url: outFile },
              mimetype: 'audio/mpeg',
              fileName: safeName,
              caption: `🎵 ${customTitle || 'تم تحميل الصوت'}${rangeNote} (${sizeMB.toFixed(1)} MB)`
            });
          }
          await cleanSearchMessages(statusKeys);
          return;
        }

        outFile = `/tmp/video_${id}.mp4`;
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
        const safeTitle = (customTitle || (isKick ? 'kick_stream' : 'video')).replace(/[\\/:*?"<>|]/g, '_');
        const MAX_PART_SEC = 1800; // 30 دقيقة بالضبط لكل جزء

        const needsSplit =
          splitMode !== 'full' &&
          (splitMode === 'split' || durationSec > MAX_PART_SEC);

        if (needsSplit && durationSec > 60) {
          const splitNotice = await reply({
            text: `✂️ مدة المقطع (${formatDuration(durationSec)}) تتجاوز 30 دقيقة، جاري تقسيمه إلى أجزاء كل جزء 30 دقيقة...`
          });
          if (splitNotice?.key) statusKeys.push(splitNotice.key);

          splitFiles = await splitVideoFile(outFile, MAX_PART_SEC, id);

          if (splitFiles.length > 1) {
            for (let i = 0; i < splitFiles.length; i++) {
              const partPath = splitFiles[i];
              const partMB = fs.statSync(partPath).size / (1024 * 1024);
              const partLabel = `الجزء ${i + 1} من ${splitFiles.length} (30 دقيقة)`;

              if (partMB < 95) {
                await reply({
                  video: { url: partPath },
                  caption: `🎬 *${customTitle || 'فيديو'}*${rangeNote}\n📌 ${partLabel} [${maxH}p] (${partMB.toFixed(1)} MB)`
                });
              } else {
                await reply({
                  document: { url: partPath },
                  mimetype: 'video/mp4',
                  fileName: `${safeTitle}_part${i + 1}.mp4`,
                  caption: `🎬 ${customTitle || 'فيديو'}${rangeNote} — ${partLabel} [${maxH}p] (${partMB.toFixed(1)} MB)`
                });
              }
            }
            await cleanSearchMessages(statusKeys);
            return;
          }
        }

        if (sizeMB < 95) {
          await reply({
            video: { url: outFile },
            caption: `✅ *${customTitle || 'تم التحميل'}*${rangeNote} [${maxH}p] (${sizeMB.toFixed(1)} MB)`
          });
        } else {
          await reply({
            document: { url: outFile },
            mimetype: 'video/mp4',
            fileName: `${safeTitle}.mp4`,
            caption: `✅ ${customTitle || 'تم التحميل'}${rangeNote} [${maxH}p] (${sizeMB.toFixed(1)} MB)`
          });
        }

        await cleanSearchMessages(statusKeys);
      } catch (err) {
        console.error('[DL_ERR]', err.message);
        const aiExplain = await askGemini(
          `فشل تحميل هذا الرابط في أداة yt-dlp: ${url}\n` +
          `رسالة الخطأ: ${err.message.slice(0, 400)}\n` +
          `اشرح للمستخدم بالعربية في سطرين فقط سبب فشل الرابط واقترح حلاً بديلاً إن وجد.`
        );
        const reasonText = aiExplain ? `\n\n🤖 *التشخيص:* ${aiExplain}` : '';
        await reply({ text: `❌ تعذر تحميل الرابط:\n${err.message.slice(0, 220)}${reasonText}` });
      } finally {
        cleanup(outFile);
        cleanup(splitFiles);
      }
    };

    const executeSearch = async (rawQuery) => {
      const query = rawQuery.replace(/^(?:بحث|يوتيوب)\s+/i, '').trim();
      searchSessionKeys = [msg.key];
      await reply({ text: `🔍 جاري البحث في يوتيوب عن: "${query}"...` }, true);

      const { items, correctionNote } = await smartYouTubeSearch(query);
      if (!items.length) {
        await cleanSearchMessages();
        return reply({
          text: `❌ لم يتم العثور على نتائج مطابقة لعبارة "${query}".\n💡 جرّب كتابة اسم القناة أو الكلمة بشكل أوضح.`
        });
      }

      if (correctionNote) {
        await reply({ text: correctionNote }, true);
      }

      searchCache = { results: items, page: 0, query, mode: 'search' };
      writeJson(CACHE_FILE, searchCache);
      await showVideoCardsPage(0);
    };

    if (/^(حالة|فحص|ping|تيست)$/i.test(text)) {
      const aiStatus = process.env.GEMINI_API_KEY ? 'مفعّل ✅' : 'غير مضاف';
      const cookieStatus = HAS_COOKIES ? 'مفعّلة ✅' : 'غير مضافة';
      const patStatus = process.env.GH_TOKEN ? 'مفعّل ✅' : 'افتراضي';
      await reply({
        text:
          `🟢 البوت متصل وشغال 24/7.\n` +
          `🤖 الذكاء الاصطناعي (Gemini): ${aiStatus}\n` +
          `🍪 كوكيز يوتيوب: ${cookieStatus}\n` +
          `🔔 القنوات المشترك بها: ${subscriptions.length} قناة\n` +
          `♻️ تجديد السيرفر التلقائي: ${patStatus}`
      });
      return;
    }

    if (/^(مسح|تنظيف)$/i.test(text)) {
      await cleanSearchMessages([msg.key]);
      await reply({ text: '🧹 تم تنظيف رسائل القائمة.' });
      return;
    }

    if (/^(المزيد|بعد|التالي)$/i.test(text) && searchCache.results.length > 0) {
      searchSessionKeys.push(msg.key);
      const nextPage = searchCache.page + 1;
      if (nextPage * 5 >= searchCache.results.length) {
        return reply({ text: 'وصلت إلى نهاية القائمة الحالية.' }, true);
      }
      searchCache.page = nextPage;
      writeJson(CACHE_FILE, searchCache);
      await showVideoCardsPage(nextPage);
      return;
    }

    if (/^(مقترحات|المقترحات|الرئيسية|تصفح|اقترحلي|اقترح)$/i.test(text)) {
      searchSessionKeys = [msg.key];
      await reply({ text: '📺 جاري تجهيز مقترحات يوتيوب المخصصة لك...' }, true);
      const feedItems = await buildYouTubeRecommendations();
      if (!feedItems.length) {
        return reply({ text: 'تعذر جلب المقترحات حالياً، جرّب البحث عن أي فيديو أولاً.' });
      }
      searchCache = { results: feedItems, page: 0, query: 'مقترحات يوتيوب', mode: 'feed' };
      writeJson(CACHE_FILE, searchCache);
      await showVideoCardsPage(0);
      return;
    }

    const likeMatch = text.match(/^(?:عجبني|هذا تمام|تمام|ممتاز)\s*([1-9]|1[0-2])$/i);
    if (likeMatch && searchCache.results.length > 0) {
      const idx = parseInt(likeMatch[1], 10) - 1;
      const item = searchCache.results[idx];
      if (item) {
        recordInterest(item.title, item.uploader);
        await reply({ text: `👍 تم حفظ اهتمامك بـ (*${item.uploader}*)! سأعتمد هذا الذوق في المقترحات القادمة.` }, true);
      }
      return;
    }

    const subMatch = text.match(/^(?:اشتراك|اشترك)\s+(.+)$/i);
    if (subMatch) {
      const target = subMatch[1].trim();
      await reply({ text: `⏳ جاري البحث عن القناة وتفعيل الاشتراك والإشعارات...` });

      let channelId = '';
      let channelName = '';
      let latestVideoId = '';

      const numPick = target.match(/^([1-9]|1[0-2])$/);
      if (numPick && searchCache.results[parseInt(numPick[1], 10) - 1]) {
        const picked = searchCache.results[parseInt(numPick[1], 10) - 1];
        channelId = picked.channelId;
        channelName = picked.uploader;
        latestVideoId = picked.id;
        if (!channelId) {
          try {
            const rawInfo = await runYtDlp([`https://www.youtube.com/watch?v=${picked.id}`, '--dump-json', '--no-download'], { timeoutMs: 20000 });
            const info = JSON.parse(rawInfo.trim().split('\n')[0]);
            channelId = info.channel_id || '';
            channelName = info.channel || info.uploader || channelName;
          } catch (_) {}
        }
      } else if (target.startsWith('http://') || target.startsWith('https://')) {
        try {
          const rawInfo = await runYtDlp([target, '--playlist-items', '1', '--dump-json', '--flat-playlist'], { timeoutMs: 25000 });
          const info = JSON.parse(rawInfo.trim().split('\n')[0]);
          channelId = info.channel_id || info.playlist_channel_id || '';
          channelName = info.channel || info.uploader || info.playlist_uploader || 'قناة يوتيوب';
          latestVideoId = info.id || '';
        } catch (_) {}
      } else {
        try {
          const items = await fetchYouTubeEntries(`ytsearch3:${target}`, 3);
          if (items.length > 0) {
            channelId = items[0].channelId;
            channelName = items[0].uploader;
            latestVideoId = items[0].id;
            if (!channelId) {
              const rawInfo = await runYtDlp([`https://www.youtube.com/watch?v=${items[0].id}`, '--dump-json', '--no-download'], { timeoutMs: 20000 });
              const info = JSON.parse(rawInfo.trim().split('\n')[0]);
              channelId = info.channel_id || '';
              channelName = info.channel || info.uploader || channelName;
            }
          }
        } catch (_) {}
      }

      if (!channelId || !channelId.startsWith('UC')) {
        return reply({ text: `❌ لم أتمكن من تحديد معرّف القناة لـ "${target}".\n💡 ابحث عن فيديو للقناة أولاً ثم أرسل *اشتراك 1* أو الصق رابط القناة.` });
      }

      if (subscriptions.some((s) => s.channelId === channelId)) {
        return reply({ text: `✅ أنت مشترك بالفعل في قناة *${channelName}* وإشعاراتها مفعّلة.` });
      }

      const realSubOk = await subscribeRealYouTubeAccount(channelId);
      const rssVids = await fetchChannelRssVideos(channelId);
      const lastId = rssVids[0]?.id || latestVideoId || '';

      subscriptions.push({
        channelId,
        channelName,
        lastVideoId: lastId,
        addedAt: Date.now()
      });
      writeJson(SUBS_FILE, subscriptions);
      recordInterest('', channelName);

      const realNote = realSubOk
        ? '✅ تم الاشتراك في حسابك الحقيقي على يوتيوب + تفعيل إشعارات واتساب.'
        : '✅ تم تفعيل إشعارات القناة في واتساب (سأبلغك فور نزول أي حلقة جديدة).';

      await reply({
        text: `🔔 *تم الاشتراك بنجاح!*\n📺 القناة: *${channelName}*\n${realNote}`
      });
      return;
    }

    if (/^(قنواتي|اشتراكاتي|القنوات)$/i.test(text)) {
      if (!subscriptions.length) {
        return reply({ text: '📭 لم تشترك في أي قناة بعد.\nللاشتراك أرسل: *اشتراك اسم القناة* أو *اشتراك 1* بعد البحث.' });
      }
      const list = subscriptions.map((s, i) => `*${i + 1}.* ${s.channelName}`).join('\n');
      await reply({
        text: `📺 *القنوات المشترك بها (${subscriptions.length}):*\n\n${list}\n\n💡 أرسل *فحص القنوات* للتحقق الآن، أو *الغاء اشتراك 1* للحذف.`
      });
      return;
    }

    const unsubMatch = text.match(/^(?:الغاء اشتراك|إلغاء اشتراك|حذف قناة)\s+(.+)$/i);
    if (unsubMatch) {
      const q = unsubMatch[1].trim();
      const num = parseInt(q, 10);
      let removed = null;
      if (!isNaN(num) && subscriptions[num - 1]) {
        removed = subscriptions.splice(num - 1, 1)[0];
      } else {
        const idx = subscriptions.findIndex((s) => s.channelName.toLowerCase().includes(q.toLowerCase()));
        if (idx !== -1) removed = subscriptions.splice(idx, 1)[0];
      }
      if (!removed) return reply({ text: 'لم يتم العثور على هذه القناة في اشتراكاتك.' });
      writeJson(SUBS_FILE, subscriptions);
      await reply({ text: `🗑️ تم إلغاء الاشتراك من قناة *${removed.channelName}*.` });
      return;
    }

    if (/^(فحص القنوات|تحديث القنوات)$/i.test(text)) {
      if (!subscriptions.length) return reply({ text: 'لا توجد قنوات مشترك بها حالياً.' });
      await reply({ text: '🔎 جاري فحص القنوات المشترك بها...' });
      await checkSubscriptionsForNewVideos(true);
      return;
    }

    // اختيار رقم من القائمة (يدعم أيضاً القص الزمني مثل: 1 اول 3 ساعات)
    const pickMatch = text.match(/^([1-9]|1[0-2])(?:\s+(.+))?$/);
    if (pickMatch) {
      const restText = (pickMatch[2] || '').trim();
      const isPickCommand =
        !restText ||
        /^(?:[عفقصك]|360|480|720|1080|صوت|mp3|عالي|عالية|فول|ضعيف|مقسم|اجزاء|أجزاء|كامل|اول|أول|من|\d{1,2}:\d{2})/i.test(restText);

      if (isPickCommand) {
        if (!searchCache.results.length) {
          return reply({ text: 'قائمة البحث فارغة حالياً، اكتب اسم الفيديو للبحث أولاً.' });
        }
        const idx = parseInt(pickMatch[1], 10) - 1;
        const item = searchCache.results[idx];
        if (!item) return reply({ text: 'رقم غير موجود في القائمة.' });

        const options = parseModifiers(restText);
        await sendMedia(`https://www.youtube.com/watch?v=${item.id}`, options, item, msg.key);
        return;
      }
    }

    // اكتشاف أي رابط مباشر أو رابط موقع فيديو/بثوث (Kick, YouTube, TikTok, إلخ)
    const urlMatch = text.match(/(https?:\/\/[^\s]+)/i);
    if (urlMatch) {
      const cleanUrl = urlMatch[1].replace(/[)>\]"']+$/, '');
      const surroundingText = text.replace(urlMatch[1], ' ').trim();
      const isDirectExtension = /\.(zip|rar|7z|apk|ipa|pdf|exe|dmg|iso|mp3|m4a|wav|aac|ogg|flac|mp4|mkv|avi|mov|webm|ts)(\?.*)?$/i.test(cleanUrl);
      const isKnownVideoSite = /(?:youtube\.com|youtu\.be|kick\.com|tiktok\.com|instagram\.com|facebook\.com|fb\.watch|twitter\.com|x\.com|vimeo\.com|dailymotion\.com|twitch\.tv|soundcloud\.com|t\.me)/i.test(cleanUrl);

      if (isDirectExtension && !isKnownVideoSite) {
        const urlName = decodeURIComponent(path.basename(new URL(cleanUrl).pathname) || 'download.bin');
        const tempFile = `/tmp/file_${Date.now()}_${urlName.replace(/[\\/:*?"<>|]/g, '_')}`;
        const statusMsg = await reply({ text: `📥 جاري سحب الملف المباشر (${urlName})...` });
        try {
          await downloadDirectFile(cleanUrl, tempFile);
          await reply({
            document: { url: tempFile },
            mimetype: 'application/octet-stream',
            fileName: urlName
          });
          if (statusMsg?.key) await deleteKeys([statusMsg.key]);
          return;
        } catch (err) {
          cleanup(tempFile);
          if (statusMsg?.key) await deleteKeys([statusMsg.key]);
        }
      }

      const options = parseModifiers(surroundingText);
      await sendMedia(cleanUrl, options, null, msg.key);
      return;
    }

    if (/^(اخر|آخر)\s+فيديو\s+/i.test(text) || /الفيديو\s+(الاخير|الأخير)/i.test(text)) {
      const query = text
        .replace(/^(اخر|آخر)\s+فيديو\s+/i, '')
        .replace(/الفيديو\s+(الاخير|الأخير)/i, '')
        .trim();
      if (!query) return;
      const searchNotice = await reply({ text: `🔎 جاري جلب أحدث فيديو لـ: "${query}"...` }, true);
      const { items } = await smartYouTubeSearch(query);
      if (!items.length) return reply({ text: 'لم يتم العثور على فيديو مطابق.' });
      if (searchNotice?.key) searchSessionKeys.push(searchNotice.key);
      await sendMedia(`https://www.youtube.com/watch?v=${items[0].id}`, { quality: '480', splitMode: 'auto' }, items[0], msg.key);
      return;
    }

    const isExplicitAi = /^(?:ذكاء|سؤال|اسأل|ai)\s+/i.test(text);
    const isExplicitYt = /^(?:بحث|يوتيوب|فيديو|اغنية|أغنية|حلقة|مقطع)\s+/i.test(text);

    if (isExplicitAi) {
      const q = text.replace(/^(?:ذكاء|سؤال|اسأل|ai)\s+/i, '').trim();
      const aiReply = await askGemini(`أجب المستخدم بوضوح واختصار عملي باللغة العربية:\n${q}`, { timeoutMs: 20000 });
      await reply({ text: aiReply || '❌ تعذر الاتصال بالذكاء الاصطناعي حالياً.' });
      return;
    }

    if (!isExplicitYt && process.env.GEMINI_API_KEY) {
      const routerRaw = await askGemini(
        `صنّف رسالة المستخدم التالية في واتساب وأرجع JSON فقط:\n` +
        `{"type":"chat"|"search"|"pick","reply":string,"query":string,"index":number|null,"quality":"360"|"480"|"720"|"1080"|"audio","splitMode":"auto"|"split"|"full"}\n` +
        `القواعد:\n` +
        `- إذا كانت الرسالة سؤالاً عاماً، طلب كتابة، ترجمة، برمجة، معلومة، أو دردشة: اجعل type="chat" واكتب الإجابة الكاملة الوافية باللغة العربية في "reply".\n` +
        `- إذا كانت الرسالة اسم فنان، أغنية، مسلسل، فيلم، قناة، أو بحث عن فيديو: اجعل type="search" واكتب عبارة البحث في "query".\n` +
        `- إذا طلب تحميل رقم من القائمة: اجعل type="pick" وحدد index و quality و splitMode.\n` +
        `رسالة المستخدم: "${text}"`,
        { jsonMode: true, timeoutMs: 12000 }
      );

      if (routerRaw) {
        try {
          const decision = JSON.parse(routerRaw);
          if (decision.type === 'chat' && decision.reply) {
            await reply({ text: decision.reply });
            return;
          }
          if (decision.type === 'pick' && decision.index && searchCache.results[decision.index - 1]) {
            const item = searchCache.results[decision.index - 1];
            await sendMedia(
              `https://www.youtube.com/watch?v=${item.id}`,
              { quality: decision.quality || '480', splitMode: decision.splitMode || 'auto' },
              item,
              msg.key
            );
            return;
          }
          if (decision.type === 'search' && decision.query) {
            await executeSearch(decision.query);
            return;
          }
        } catch (_) {}
      }
    }

    await executeSearch(text);
  });
}

startBot();

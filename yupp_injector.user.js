// ==UserScript==
// @name         Yupp.ai Injector
// @namespace    https://yupp.ai/
// @version      1.0.0
// @description  Browser bridge between yupp.ai and local proxy (WS), streaming chat and file upload with Cloudflare/Turnstile support
// @author       CosineAI
// @match        https://*.yupp.ai/*
// @grant        GM_setValue
// @grant        GM_getValue
// @grant        GM_deleteValue
// @grant        GM_xmlhttpRequest
// @run-at       document-start
// @updateURL    
// @downloadURL  
// ==/UserScript==

/*
 * Yupp.ai Injector: Tampermonkey userscript that proxies local websocket requests to yupp.ai endpoints, streaming SSE responses.
 * Designed for compatibility with proxy_server using the same external protocol as lmarena_injector.user.js.
 */

(function() {
  'use strict';

  // ---- CONFIGURATION ----
  const CONFIG = {
    WS_URL:      'ws://localhost:9080/ws',
    DOMAIN:      'yupp.ai',
    BASE:        'https://yupp.ai',
    AUTH_COOKIE: '__Secure-yupp.session-token',
    AUTH_META_KEY: 'yupp.auth',
    MODEL_REGISTRY_PATH: '/api/trpc/model.getAll?batch=1',
    CHAT_PATH:   '/chat/', // + UUID, ?stream=true
    FILE_UPLOAD1: '/?mode=direct', // step 1 POST; next-action 709...
    FILE_UPLOAD2: '', // step 2 is to uploadUrl returned by step 1
    FILE_UPLOAD3: '/?mode=direct', // step 3 POST; next-action 602...
    REWARD_CLAIM_PATH: '/api/trpc/reward.claim?batch=1',
    SIGNIN_PATH: '/api/trpc/auth.signIn?batch=1',
    PING_INTERVAL_MS: 25000,
    LOG_PREFIX: '[YuppInjector]',
    UPLOADER_PREFIX: '[YuppUploader]',
    AUTH_PREFIX: '[YuppAuth]',
    // Regex to extract chat UUID and Turnstile sitekey
    CHAT_PATH_RE: /^\/chat\/([a-zA-Z0-9-]{36,})/,
    TURNSTILE_IFRAME_RE: /challenges.cloudflare.com\/cdn-cgi\/challenge-platform\/h\/.\/turnstile/,
    // Timeouts
    SSE_CHUNK_TIMEOUT: 20000,
    FILE_UPLOAD_TIMEOUT: 30000,
    DEBUG: false,
  };

  // ---- SITE PROFILE ----
  const SITE_PROFILE = {
    name: 'Yupp',
    wsUrl: CONFIG.WS_URL,
    authCookie: CONFIG.AUTH_COOKIE,
    getAuthMeta: () => localStorage.getItem(CONFIG.AUTH_META_KEY),
    setAuthMeta: v => localStorage.setItem(CONFIG.AUTH_META_KEY, v),
    clearAuth: () => localStorage.removeItem(CONFIG.AUTH_META_KEY),
    getAuthCookie: getAuthCookie,
    setAuthCookie: setAuthCookie,
    domain: CONFIG.DOMAIN,
    chatPath: CONFIG.CHAT_PATH,
    modelRegistryPath: CONFIG.MODEL_REGISTRY_PATH,
    rewardClaimPath: CONFIG.REWARD_CLAIM_PATH,
    signinPath: CONFIG.SIGNIN_PATH,
    fileUpload1: CONFIG.FILE_UPLOAD1,
    fileUpload3: CONFIG.FILE_UPLOAD3,
    logPrefix: CONFIG.LOG_PREFIX,
    uploaderPrefix: CONFIG.UPLOADER_PREFIX,
    authPrefix: CONFIG.AUTH_PREFIX,
    chatPathRe: CONFIG.CHAT_PATH_RE,
    // Functions
    getChatUUIDFromUrl: url => {
      let m = url.pathname.match(CONFIG.CHAT_PATH_RE);
      return m ? m[1] : null;
    },
    getTurnstileSitekey: findTurnstileSitekey,
    // Reward claim POST
    makeRewardClaim: makeRewardClaim,
    // File upload flow
    uploadFiles: yuppUploadFiles,
    // Auth flow
    signinWithTurnstile: yuppSignInWithTurnstile,
    // Streaming SSE
    streamChat: yuppStreamChat,
    // Model registry
    fetchModelRegistry: yuppFetchModelRegistry,
    // Cloudflare token
    getLatestTurnstileToken: () => window.latestTurnstileToken,
    // Misc
    supportsAttachments: true,
  };

  // ---- CORE INJECTOR LOGIC ----
  function coreInjector(SITE) {
    log(`${SITE.name} injector initializing...`);

    // --- WebSocket Bridge ---
    let ws;
    let wsConnected = false;
    let wsReconnectTries = 0;
    let wsPingInterval;
    let pendingRequests = {};

    function wsConnect() {
      ws = new window.WebSocket(SITE.wsUrl);
      ws.onopen = () => {
        wsConnected = true;
        wsReconnectTries = 0;
        log('WebSocket connected');
        wsPingInterval = setInterval(() => {
          wsSend({type: 'ping'});
        }, CONFIG.PING_INTERVAL_MS);
        // After connect, send handshake: model registry
        SITE.fetchModelRegistry().then(registry => {
          wsSend({type: 'model_registry', payload: registry});
        }).catch(err => {
          wsSend({type: 'model_registry', payload: []});
        });
      };
      ws.onmessage = async evt => {
        let msg;
        try { msg = JSON.parse(evt.data); } catch (e) { return; }
        if (msg.type === 'pong') return;
        if (msg.type === 'ping') {
          wsSend({type: 'pong'});
          return;
        }
        if (msg.type === 'model_registry') {
          SITE.fetchModelRegistry().then(registry => {
            wsSend({type: 'model_registry', payload: registry});
          });
          return;
        }
        if (msg.request_id) {
          handleRequest(msg);
        }
      };
      ws.onclose = () => {
        wsConnected = false;
        log('WebSocket disconnected');
        clearInterval(wsPingInterval);
        setTimeout(wsConnect, Math.min(3000 * ++wsReconnectTries, 30000));
      };
      ws.onerror = (e) => { log('WebSocket error', e); };
    }

    function wsSend(obj) {
      if (ws && wsConnected) ws.send(JSON.stringify(obj));
    }

    // --- Request Handler ---
    async function handleRequest(msg) {
      const {request_id, payload, files_to_upload} = msg;
      try {
        // File upload flow if files present
        let attachments = [];
        if (SITE.supportsAttachments && Array.isArray(files_to_upload) && files_to_upload.length) {
          attachments = await SITE.uploadFiles(files_to_upload);
        }
        // Stream chat
        await SITE.streamChat({
          payload,
          attachments,
          onChunk: chunk => wsSend({request_id, chunk}),
          onDone: () => wsSend({request_id, done: true}),
          onError: err => wsSend({request_id, error: err && err.message ? err.message : String(err)}),
        });
      } catch (err) {
        wsSend({request_id, error: err && err.message ? err.message : String(err)});
      }
    }

    // -- Expose heartbeat (optional) --
    window.__YuppInjector = { wsSend, handleRequest, wsConnect };

    // --- Cloudflare & Turnstile Trap ---
    trapTurnstile();

    // --- Start WebSocket ---
    wsConnect();
  }

  // ---- SITE-SPECIFIC IMPLEMENTATIONS ----

  // -- Auth Cookie helpers --
  function getAuthCookie() {
    return readCookie(CONFIG.AUTH_COOKIE);
  }
  function setAuthCookie(val) {
    document.cookie = `${CONFIG.AUTH_COOKIE}=${val}; path=/; domain=.${CONFIG.DOMAIN}; secure; samesite=lax`;
  }

  // -- Logging --
  function log(...a) {
    if (!CONFIG.DEBUG && a.length == 1 && String(a[0]).startsWith('[DEBUG]')) return;
    console.debug(CONFIG.LOG_PREFIX, ...a);
  }

  // -- Cookie Reader (safe) --
  function readCookie(name) {
    const v = document.cookie.match('(^|;)\\s*' + name + '\\s*=\\s*([^;]+)');
    return v ? v.pop() : '';
  }

  // ---- Cloudflare/Turnstile Trap ----
  function trapTurnstile() {
    let sitekey = null;
    let latestToken = null;

    // Trap turnstile.render and document.createElement to extract sitekey once iframe loads
    const origCreateElement = document.createElement;
    document.createElement = function(...args) {
      const el = origCreateElement.apply(this, args);
      if (args[0] === 'iframe') {
        const origSetAttribute = el.setAttribute;
        el.setAttribute = function(k, v) {
          if (k === 'src' && CONFIG.TURNSTILE_IFRAME_RE.test(v)) {
            const key = v.match(/sitekey=([a-zA-Z0-9-_]+)/);
            if (key) {
              sitekey = key[1];
              log('Found Turnstile sitekey:', sitekey);
            }
          }
          return origSetAttribute.apply(this, arguments);
        };
      }
      return el;
    };

    // Patch window.turnstile.render to intercept token
    const origRender = window.turnstile ? window.turnstile.render : null;
    window.turnstile = window.turnstile || {};
    window.turnstile.render = function(container, opts) {
      if (opts && opts.sitekey) sitekey = opts.sitekey;
      if (opts && typeof opts.callback === 'function') {
        const origCb = opts.callback;
        opts.callback = function(token) {
          latestToken = token;
          window.latestTurnstileToken = token;
          log('Turnstile token updated', token);
          return origCb(token);
        };
      }
      if (origRender) return origRender(container, opts);
    };
    window.latestTurnstileToken = latestToken;

    log('Turnstile trap installed');
  }

  // -- Turnstile sitekey extractor --
  function findTurnstileSitekey() {
    // Look for .cf-challenge-widget, extract sitekey attr, else use trap
    const el = document.querySelector('.cf-challenge-widget[data-sitekey]');
    if (el) return el.getAttribute('data-sitekey');
    return null;
  }

  // ---- Yupp Model Registry ----
  async function yuppFetchModelRegistry() {
    try {
      const resp = await fetch(CONFIG.BASE + CONFIG.MODEL_REGISTRY_PATH, {
        credentials: 'include',
        headers: { 'accept': 'application/json' }
      });
      if (!resp.ok) throw new Error('Registry fetch error');
      const batch = await resp.json();
      // Yupp batch-1 trpc: array, .result.data holds models
      let items = [];
      for (const k in batch) {
        const arr = batch[k]?.result?.data;
        if (Array.isArray(arr)) items.push(...arr);
      }
      return items;
    } catch (e) {
      log('Model registry failed', e);
      return [];
    }
  }

  // ---- Yupp Chat Stream ----
  async function yuppStreamChat({payload, attachments, onChunk, onDone, onError}) {
    try {
      // Determine chat UUID from location or payload
      let uuid = SITE_PROFILE.getChatUUIDFromUrl(window.location);
      if (!uuid && payload && payload.chatUuid) uuid = payload.chatUuid;
      if (!uuid) throw new Error('Missing chat UUID');
      // Compose POST body
      let body = JSON.stringify(payload);
      // If attachments, embed as per protocol
      if (attachments && attachments.length) {
        if (!Array.isArray(payload.attachments)) payload.attachments = [];
        payload.attachments.push(...attachments);
        body = JSON.stringify(payload);
      }
      // POST with stream=true
      const url = `${CONFIG.BASE}${CONFIG.CHAT_PATH}${uuid}?stream=true`;
      const resp = await fetch(url, {
        method: 'POST',
        credentials: 'include',
        headers: {
          'accept': 'text/event-stream',
          'content-type': 'application/json',
        },
        body,
      });
      if (!resp.ok) throw new Error('Yupp chat POST failed: ' + resp.status);
      const reader = resp.body.getReader();
      let textBuf = '';
      while (true) {
        const {done, value} = await reader.read();
        if (done) break;
        // SSE: chunked data, possibly multiple lines
        const chunk = new TextDecoder().decode(value);
        textBuf += chunk;
        let lines = textBuf.split('\n');
        textBuf = lines.pop(); // trailing partial
        for (let line of lines) {
          if (line.startsWith('data:')) {
            let data = line.slice(5).trim();
            try { data = JSON.parse(data); } catch {}
            onChunk(data);
          }
        }
      }
      onDone();
    } catch (e) {
      onError(e);
    }
  }

  // ---- Yupp File Upload (3-step) ----
  async function yuppUploadFiles(files) {
    // Returns array of attachment objects
    let out = [];
    for (let file of files) {
      try {
        // Step 1: POST to get signed URL
        let step1 = await fetch(CONFIG.BASE + CONFIG.FILE_UPLOAD1, {
          method: 'POST',
          credentials: 'include',
          headers: {
            'content-type': 'application/json',
            'accept': 'application/json',
          },
          body: JSON.stringify({
            nextAction: "70921b78972dce2a8502e777b245519ec3b4304009",
            fileName: file.name,
            fileSize: file.size,
            fileType: file.type,
          }),
        });
        let j1 = await step1.json();
        if (!j1.uploadUrl || !j1.key) throw new Error('Upload step 1 failed');
        // Step 2: PUT file to uploadUrl
        let put = await fetch(j1.uploadUrl, {
          method: 'PUT',
          body: file,
          headers: { 'content-type': file.type }
        });
        if (!put.ok) throw new Error('Upload step 2 failed');
        // Step 3: POST to get final URL
        let step3 = await fetch(CONFIG.BASE + CONFIG.FILE_UPLOAD3, {
          method: 'POST',
          credentials: 'include',
          headers: {
            'content-type': 'application/json',
            'accept': 'application/json',
          },
          body: JSON.stringify({
            nextAction: "6022a52184b31a48befd4697f8aa5cca57a0c68dd5",
            keys: [j1.key]
          }),
        });
        let j3 = await step3.json();
        let url = j3.url || (j3[0] && j3[0].url);
        if (!url) throw new Error('Upload step 3 failed');
        out.push({name: file.name, url, type: file.type, size: file.size});
      } catch (e) {
        log(CONFIG.UPLOADER_PREFIX, 'File upload failed:', file && file.name, e);
      }
    }
    return out;
  }

  // ---- Yupp Reward Claim ----
  async function makeRewardClaim(rewardId) {
    try {
      const body = { "0": { "json": {"rewardId": rewardId } } };
      const resp = await fetch(CONFIG.BASE + CONFIG.REWARD_CLAIM_PATH, {
        method: 'POST',
        credentials: 'include',
        headers: {
          'content-type': 'application/json',
          'accept': 'application/json',
        },
        body: JSON.stringify(body),
      });
      if (!resp.ok) throw new Error('Reward claim failed');
      const j = await resp.json();
      return j;
    } catch (e) {
      log(CONFIG.LOG_PREFIX, 'Reward claim error:', e);
      return null;
    }
  }

  // ---- Yupp Auth (Turnstile) ----
  async function yuppSignInWithTurnstile(token) {
    try {
      const body = { "0": { "json": { "turnstileToken": token } } };
      const resp = await fetch(CONFIG.BASE + CONFIG.SIGNIN_PATH, {
        method: 'POST',
        credentials: 'include',
        headers: {
          'content-type': 'application/json',
          'accept': 'application/json',
        },
        body: JSON.stringify(body),
      });
      if (!resp.ok) throw new Error('SignIn failed');
      const j = await resp.json();
      // Store cookie, meta etc if needed
      // (Tampermonkey may not let us set HTTP-only cookie, but try)
      if (j.result && j.result.data && j.result.data.sessionToken) {
        setAuthCookie(j.result.data.sessionToken);
        SITE_PROFILE.setAuthMeta(JSON.stringify(j.result.data));
        log(CONFIG.AUTH_PREFIX, 'Signed in, sessionToken stored');
      }
      return j;
    } catch (e) {
      log(CONFIG.AUTH_PREFIX, 'SignIn error:', e);
      return null;
    }
  }

  // ---- INIT ----
  coreInjector(SITE_PROFILE);

})();
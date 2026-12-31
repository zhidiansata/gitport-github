/* GitPort GitHub 工作台前端：状态轮询 + 测速 + 日志增量 + 镜像/设置管理；开关状态由 mitmOn 等变量驱动，不解析按钮文字。 */
const $ = id => document.getElementById(id);

let toastTimer = null;
function toast(msg) {
  const el = $('toast');
  if (!el) return;
  el.textContent = msg;
  el.classList.add('show');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => el.classList.remove('show'), 2200);
}
let logSeq = 0;
let mitmOn = false;

const titles = {
  overview: '概览',
  logs:     '日志',
  download: '下载',
  mirrors:  '镜像',
  settings: '设置',
};

async function copyText(t) {
  if (!t) return;
  // 壳内 window.ipc 由 wry 注入、Rust 直写剪贴板（WebView2 的 clipboard API/execCommand 会权限假成功）；浏览器无 ipc 才走网页 API。
  if (window.ipc) {
    try { window.ipc.postMessage('copy:' + t); toast('已复制'); }
    catch (e) { toast('复制失败'); }
    return;
  }
  let ok = false;
  try { await navigator.clipboard.writeText(t); ok = true; } catch (e) {}
  if (!ok) {
    try {
      const ta = document.createElement('textarea');
      ta.value = t; ta.style.position = 'fixed'; ta.style.opacity = '0';
      document.body.appendChild(ta); ta.focus(); ta.select();
      ok = document.execCommand('copy'); ta.remove();
    } catch (e) {}
  }
  toast(ok ? '已复制' : '复制失败, 请手动选中复制');
}

/* hash 路由 */
function route() {
  const view = (location.hash || '#overview').slice(1);
  if (view === 'download') { refreshSettings(); refreshDownload(); refreshClone(); }
  if (view === 'mirrors') refreshSettings();
  if (view !== 'download') { stopDlTimer(); stopCloneTimer(); }
  document.querySelectorAll('.view').forEach(v => v.classList.remove('active'));
  const el = $('view-' + view);
  if (el) el.classList.add('active');
  document.querySelectorAll('.item').forEach(a => a.classList.toggle('active', a.dataset.view === view));
  $('pageTitle').textContent = titles[view] || titles.overview;
  $('logsClear').hidden = view !== 'logs';
}
window.onhashchange = route;

/* 状态轮询 */
async function refreshStatus() {
  let s;
  try { s = await (await fetch('/api/status')).json(); } catch (e) { return; }
  mitmOn = s.mitm;

  $('dot').classList.toggle('on', s.running);
  $('footState').textContent = s.running ? '运行中' : '已停止';
  $('footState').style.color = s.running ? 'var(--green)' : '';
  $('footPort').textContent = '127.0.0.1:' + s.port;
  if (s.version) $('footVer').textContent = 'v' + s.version;
  $('addr').textContent = '127.0.0.1:' + s.port;

  const bMitm = $('bMitm');
  bMitm.textContent = s.mitm ? 'MITM 开' : 'MITM 关';
  bMitm.classList.toggle('on', s.mitm);
  $('sDomains').textContent = '分流域名 ' + s.domainCount + ' 个';

  $('mitmBtn').className = 'btn ' + (s.mitm ? 'danger' : 'primary');
  $('mitmBtn').textContent = s.mitm ? '关闭' : '开启';

  /* 路由展开后的 IP 总数：概览只留一个数 */
  const total = s.poolTotal || 0;
  $('sPoolCount').textContent = total;
  $('sPoolCount').style.color = total ? 'var(--green)' : '';
}

/* 日志增量 */
/* 日志行着色：入参是剥掉时间戳后的正文，按标签与结果标记分级 */
function logTone(m) {
  // 顺序即优先级：降级类（垫底/换通道）先判黄——红先判则黄永远走不到。
  if (/冷却|垫底|降权|拦截|假页|退化|注入|被拒|作废/.test(m)) return 'warn';
  if (/❌|^\[(拒绝|设置|panic)\]|失败|错误|全灭|超时|放弃|不通|无可用|-> [45]\d\d/.test(m)) return 'err';
  // 明示成功标记优先于后台压暗：下载器建连 ✅h2 是成功路径。
  if (/✅/.test(m)) return 'ok';
  // 后台动作（拨号/竞速/换 IP/通道生命周期）：压暗，不与「用通道」这条主线争注意力。
  if (/^\[(建连|串发|会话通道)\]/.test(m)) return 'bg';
  if (/^\[(隧道|CONNECT)\]|已解密|已保存|成功|直通|完成|握手|via /.test(m)) return 'ok';
  return '';
}

/* 只认 release-assets 资产地址（带一长串 SAS 签名查询串）：命中把中间折掉——头留到「?」、尾留最后一个参数；不匹配的行原样显示。 */
const SIGNED_ASSET =
  /(?:https?:\/\/)?release-assets\.githubusercontent\.com\/github-production-release-asset\/\S+/g;

function foldOne(u) {
  const q = u.indexOf('?');
  if (q < 0) return u;
  const amp = u.lastIndexOf('&');
  if (amp <= q) return u; // 只有一个参数，折了也没变化
  return u.slice(0, q + 1) + '…(省略 ' + (amp - q - 1) + ' 字)…' + u.slice(amp);
}

function foldLine(s) {
  return s.replace(SIGNED_ASSET, foldOne);
}

async function refreshLogs() {
  let d;
  try { d = await (await fetch('/api/logs?after=' + logSeq)).json(); } catch (e) { return; }
  if (d.logs.length) {
    const lines = d.logs.map(x => x[1]);
    const box = $('logsBox');
    const atBottom = box.scrollTop + box.clientHeight >= box.scrollHeight - 4;
    const frag = document.createDocumentFragment();
    for (const l of lines) {
      const row = document.createElement('div');
      const m = l.match(/^\[(\d\d:\d\d:\d\d)\] ([\s\S]*)$/);
      const full = m ? m[2] : l;
      row.className = 'lg ' + logTone(full);
      const ts = document.createElement('span');
      ts.className = 'lt';
      ts.textContent = m ? m[1] : '';
      const msg = document.createElement('span');
      msg.className = 'lm';
      const folded = foldLine(full);
      if (folded !== full) {
        msg.dataset.full = full;
        msg.textContent = folded;
        const more = document.createElement('span');
        more.className = 'lg-more';
        more.textContent = '展开';
        more.onclick = () => {
          const open = msg.dataset.open === '1';
          msg.textContent = open ? folded : full;
          more.textContent = open ? '展开' : '收起';
          msg.dataset.open = open ? '' : '1';
        };
        row.append(ts, msg, more);
      } else {
        msg.textContent = full;
        row.append(ts, msg);
      }
      frag.appendChild(row);
    }
    box.appendChild(frag);
    while (box.childElementCount > 400) box.removeChild(box.firstChild);
    if (atBottom) box.scrollTop = box.scrollHeight;
  }
  logSeq = d.latest;
}

async function clearLogs() {
  try { await fetch('/api/logs/clear', { method: 'POST' }); } catch (e) { return; }
  document.getElementById('logsBox').textContent = '';
}

/* 开关 */
async function postJSON(url, body) {
  return (await fetch(url, {method:'POST', headers:{'Content-Type':'application/json','X-GitPort-Request':'1'}, body: JSON.stringify(body || {})})).json();
}

function esc(s) {
  return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
async function toggleMitm(on) {
  const r = await postJSON('/api/mitm', {on});
  if (!r.ok) alert('操作失败: ' + (r.error || ''));
  else toast(on ? 'MITM 已开启, 重启浏览器后生效' : 'MITM 已关闭');
  refreshStatus();
}
$('mitmBtn').onclick = () => toggleMitm(!mitmOn);

/* 设置页 */
function applySettings(s) {
  $('swAutostart').checked = s.autostart;
  $('swTray').checked = s.closeToTray;
  $('swGh').checked = s.githubPAC !== false; // 旧版无此键时维持缺省(开)
  $('dlPath').value = s.downloadPath || '';
  $('swDlHide').checked = s.downloadDoneHideWindow === true;
  $('swDlOpen').checked = s.downloadOpenPage !== false; // 旧版无此键时维持缺省(开)
  applyTheme(s.lightTheme === true);
  const light = s.lightTheme === true;
  document.querySelectorAll('input[name="theme"]').forEach(r => { r.checked = (r.value === 'light') === light; });
}
/* 主题：亮色在根元素标 data-theme="light"，暗色去掉标记用默认暗色变量 */
function applyTheme(light) {
  if (light) document.documentElement.dataset.theme = 'light';
  else delete document.documentElement.dataset.theme;
}
async function pickTheme(wantLight, prevLight) {
  applyTheme(wantLight);
  try {
    const r = await postJSON('/api/settings/lightTheme', {on: wantLight});
    if (!r.ok) throw new Error(r.error || '设置失败');
  } catch (e) {
    applyTheme(prevLight);
    const back = document.querySelector('input[name="theme"][value="' + (prevLight ? 'light' : 'dark') + '"]');
    if (back) back.checked = true;
    alert('设置失败: ' + (e.message || e));
  }
}
document.querySelectorAll('input[name="theme"]').forEach(r => r.onchange = () => {
  const prevLight = document.documentElement.dataset.theme === 'light';
  pickTheme(r.value === 'light', prevLight);
});
function applyMirrors(s) {
  MIRRORS = (s.workerMirrors || []).map(w => ({url: w.url, on: !!w.on, template: w.template || ''}));
  renderMirrors();
}
/* 一次 /api/settings 喂两边：开关回显 + 镜像列表 */
async function refreshSettings() {
  let s;
  try { s = await (await fetch('/api/settings')).json(); } catch (e) { return; }
  applySettings(s);
  applyMirrors(s);
}
/* 开关乐观翻转：失败只回滚本开关 */
async function setSetting(path, on, el) {
  const r = await postJSON(path, {on});
  if (!r.ok) { el.checked = !on; alert('设置失败: ' + (r.error || '')); }
}
$('swAutostart').onchange = e => setSetting('/api/settings/autostart', e.target.checked, e.target);
$('swTray').onchange = e => setSetting('/api/settings/closeToTray', e.target.checked, e.target);
$('swGh').onchange = e => setSetting('/api/settings/githubPAC', e.target.checked, e.target);
$('swDlHide').onchange = e => setSetting('/api/settings/downloadDoneHide', e.target.checked, e.target);
$('swDlOpen').onchange = e => setSetting('/api/settings/downloadOpen', e.target.checked, e.target);
$('dlPathSave').onclick = async () => {
  const path = $('dlPath').value.trim();
  try {
    const r = await postJSON('/api/settings/downloadPath', {path});
    if (!r.ok) alert('保存失败: ' + (r.error || ''));
    else { toast('已保存下载目录'); refreshSettings(); }
  } catch (e) { alert('保存失败: ' + e); }
};
$('dlPick').onclick = async () => {
  const msg = $('dlMsg');
  msg.textContent = '选择中…';
  try {
    const r = await postJSON('/api/download/pick-folder', {});
    if (r.ok && r.path) { $('dlPath').value = r.path; msg.textContent = ''; }
    else if (r.canceled) msg.textContent = '';
    else msg.textContent = '选择失败';
  } catch (e) { msg.textContent = '选择失败: ' + e; }
};
$('dlOpen').onclick = async () => {
  const msg = $('dlMsg');
  const path = $('dlPath').value.trim();
  if (!path) { msg.textContent = '请先填写保存文件夹'; return; }
  try {
    const r = await postJSON('/api/download/open-folder', {path});
    if (!r.ok) msg.textContent = r.error || '打开失败';
    else msg.textContent = '';
  } catch (e) { msg.textContent = '打开失败: ' + e; }
};
$('dlUrlClear').onclick = () => { $('dlUrl').value = ''; $('dlUrl').focus(); };
function fmtBytes(n) {
  if (n < 1024) return n + 'B';
  if (n < 1048576) return (n / 1024).toFixed(1) + 'KB';
  if (n < 1073741824) return (n / 1048576).toFixed(1) + 'MB';
  return (n / 1073741824).toFixed(2) + 'GB';
}
let dlTimer = null;
let dlTimerMs = 0;
function stopDlTimer() {
  if (dlTimer) { clearInterval(dlTimer); dlTimer = null; }
  dlTimerMs = 0;
}
function startDlTimer(ms) {
  if (dlTimer) clearInterval(dlTimer);
  dlTimer = setInterval(refreshDownload, ms);
  dlTimerMs = ms;
}
async function refreshDownload() {
  let s;
  try { s = await (await fetch('/api/download')).json(); } catch (e) { return; }
  const box = $('dlProgress');
  if (!s || !s.stage) {
    if (box) box.style.display = 'none';
    // 自动弹到下载页时下载器可能还没出第一帧进度：停在下载页就慢拍等它出现。
    if ((location.hash || '#overview') === '#download') {
      if (dlTimerMs !== 1000) startDlTimer(1000);
    } else {
      stopDlTimer();
    }
    return;
  }
  if (box) box.style.display = 'block';
  const pct = s.total > 0 ? Math.min(100, s.done / s.total * 100) : 0;
  $('dlBar').style.width = pct + '%';
  $('dlPercent').textContent = pct.toFixed(1) + '%';
  const spd = s.speed ? ' · ' + fmtBytes(s.speed) + '/s' : '';
  const err = s.error ? ' · ' + s.error : '';
  $('dlDetail').textContent = (s.stage || '') + ' · ' + fmtBytes(s.done || 0)
    + ' / ' + (s.total ? fmtBytes(s.total) : '未知') + spd + err;
  if (s.finished) { stopDlTimer(); }
  else if (dlTimerMs !== 250) { startDlTimer(250); }
}
$('dlStart').onclick = async () => {
  const dl = $('dlUrl').value.trim();
  const clone = $('cloneUrl').value.trim();
  const msg = $('dlMsg');
  if (!dl && !clone) { msg.textContent = '请填写下载 URL 或 git clone 地址'; return; }
  if (dl && clone) { msg.textContent = '两个输入框只能填一个'; return; }
  if (dl) {
    msg.textContent = '启动中…';
    try {
      const r = await postJSON('/api/download', {url: dl});
      msg.textContent = r.ok ? '已开始下载' : ('失败: ' + (r.error || ''));
      if (r.ok) refreshDownload();
    } catch (e) { msg.textContent = '请求失败: ' + e; }
    return;
  }
  msg.textContent = '启动中…';
  $('cloneDetail').textContent = '';
  try {
    const r = await postJSON('/api/clone', {url: clone});
    if (!r.ok) { msg.textContent = '失败: ' + (r.error || ''); return; }
    stopCloneTimer();
    refreshClone();
  } catch (e) { msg.textContent = '请求失败: ' + e; }
};

/* 克隆仓库：临时带代理参数调 git clone，状态轮询显示 */
let cloneTimer = null;
function stopCloneTimer() {
  if (cloneTimer) { clearTimeout(cloneTimer); cloneTimer = null; }
}
function renderClone(s) {
  if (!s) return;
  const cancel = $('cloneCancel');
  const msg = $('dlMsg'), detail = $('cloneDetail');
  if (s.running) {
    cancel.style.display = '';
    msg.textContent = s.message || '克隆中…';
    detail.textContent = (s.target ? '保存到: ' + s.target : '') +
      (s.progress ? (s.target ? ' · ' : '') + s.progress : '');
    stopCloneTimer();
    cloneTimer = setTimeout(refreshClone, 500);
    return;
  }
  cancel.style.display = 'none';
  stopCloneTimer();
  if (!s.finished) return;
  detail.textContent = s.target ? '保存到: ' + s.target : '';
  if (s.ok) msg.textContent = s.message || '克隆完成';
  else if (s.canceled) msg.textContent = '已取消';
  else msg.textContent = '失败: ' + (s.error || s.message || '克隆失败');
}
async function refreshClone() {
  let s;
  try { s = await (await fetch('/api/clone')).json(); } catch (e) { return; }
  renderClone(s);
}
$('cloneUrlClear').onclick = () => { $('cloneUrl').value = ''; $('cloneUrl').focus(); };
$('cloneCancel').onclick = async () => {
  try {
    const r = await postJSON('/api/clone/cancel', {});
    if (!r.ok) $('dlMsg').textContent = '取消失败: ' + (r.error || '');
    else refreshClone();
  } catch (e) { $('dlMsg').textContent = '取消失败: ' + e; }
};

/* 自定义镜像注册表：settings.json 的 workerMirrors 记录全部网址，启停/增删都写回 settings.json */
let MIRRORS = [];
const TRASH_SVG = '<svg viewBox="0 0 24 24" width="15" height="15" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 6h18M8 6V4h8v2M6 6l1 14h10l1-14M10 11v6M14 11v6"/></svg>';

function renderMirrors() {
  $('mirrorRows').innerHTML = MIRRORS.length
    ? MIRRORS.map((m, i) => mirrorRow(m, i)).join('')
    : '<div>暂无镜像</div>';
}

function mirrorRow(m, i) {
  const toggle = m.on ? '关闭' : '启动';
  const cls = m.on ? 'btn sm' : 'btn sm primary';
  return '<div class="mirror-row">' +
    '<input type="text" class="text-input" value="' + esc(m.url) + '" data-idx="' + i + '" placeholder="https://your-worker.example.com" spellcheck="false" autocomplete="off">' +
    '<button class="' + cls + '" data-act="toggle" data-idx="' + i + '">' + toggle + '</button>' +
    '<button class="icon-btn" data-act="del" data-idx="' + i + '" title="删除">' + TRASH_SVG + '</button>' +
    '</div>';
}

async function commitMirrors(drop = null) {
  // 先拉服务端最新清单并入本地（防旧页面覆盖新增、双窗口别家新增丢失）；drop=本次被删 URL，合并时跳过。
  try {
    const s = await (await fetch('/api/settings')).json();
    for (const l of (s.workerMirrors || [])) {
      if (drop && l.url === drop) continue;
      if (!MIRRORS.some(m => m.url === l.url)) MIRRORS.push({url: l.url, on: !!l.on, template: l.template || ''});
    }
  } catch (e) { /* 拉取失败按本地状态提交 */ }
  const mirrors = MIRRORS.filter(m => m.url).map(m => ({url: m.url, on: !!m.on, template: m.template || ''}));
  let r;
  try { r = await postJSON('/api/settings/workerMirrors', {mirrors}); }
  catch (e) { alert('保存失败: ' + e); return; }
  if (!r.ok) { alert('保存失败: ' + (r.error || '')); }
  MIRRORS = (r.workerMirrors || []).map(w => ({url: w.url, on: !!w.on, template: w.template || ''}));
  renderMirrors();
}

$('mirrorAdd').onclick = () => {
  MIRRORS.push({url: '', on: false, template: '{mirror}/{url}'});
  renderMirrors();
  const inputs = $('mirrorRows').querySelectorAll('input[data-idx]');
  if (inputs.length) inputs[inputs.length - 1].focus();
};

$('mirrorRows').addEventListener('click', async e => {
  const btn = e.target.closest('button[data-act]');
  if (!btn) return;
  const idx = +btn.dataset.idx;
  const row = MIRRORS[idx];
  if (!row) return;
  if (btn.dataset.act === 'toggle') {
    const input = $('mirrorRows').querySelector('input[data-idx="' + idx + '"]');
    const url = (input ? input.value : row.url).trim();
    if (!url) { toast('请先填入镜像地址'); return; }
    row.url = url;
    row.on = !row.on;
    await commitMirrors();
  } else if (btn.dataset.act === 'del') {
    const url = row.url;
    MIRRORS.splice(idx, 1);
    await commitMirrors(url);
    toast('已彻底删除');
  }
});

$('mirrorRows').addEventListener('input', e => {
  if (e.target.matches('input[type="text"][data-idx]')) {
    const idx = +e.target.dataset.idx;
    if (MIRRORS[idx]) MIRRORS[idx].url = e.target.value;
  }
});

/* IP 串发测速 */
// 点击 → 全部 IP 串发建通道（TCP+TLS）实测延迟，写排序基线（routes.json）并清空游标；此后顺序由 latency 升序+同 IP 互避接管。
async function runProbe(btn) {
  const box = $('probeResult');
  btn.disabled = true;
  box.style.display = 'block';
  try {
    const r = await fetch('/api/probe', {method: 'POST', headers: {'Content-Type': 'application/json','X-GitPort-Request':'1'}, body: '{}'});
    const text = await r.text();
    box.textContent = text;
    toast('IP 测速已在后台开始');
    refreshLogs();
    // 后台任务完成前轮询状态；完成后把测速报告（逐 IP 延迟 + 汇总）回显出来
    const timer = setInterval(async () => {
      try {
        const st = await (await fetch('/api/probe')).json();
        if (st.running) { box.textContent = '测速中…'; return; }
        clearInterval(timer);
        box.textContent = st.report || 'IP 测速完成';
        toast('IP 测速完成');
        refreshLogs();
      } catch (e) { /* 网络抖动继续轮询 */ }
    }, 1500);
  } catch (e) {
    box.textContent = '测速启动失败: ' + e;
  }
  btn.disabled = false; // 测速已后台化，按钮立即恢复（防重入在服务端）
}
$('probeBtn').onclick = () => runProbe($('probeBtn'));

/* 启动 */
route(); refreshStatus(); refreshLogs(); refreshSettings();
// 页面在后台(挂托盘/切走)时完全停轮询 —— 后台零请求
setInterval(() => { if (!document.hidden) refreshStatus(); }, 2000);
setInterval(() => { if (!document.hidden) refreshLogs(); }, 2000);

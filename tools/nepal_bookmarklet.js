/*
 * Nepal Airlines (Crane) capture bookmarklet - source form.
 *
 * What it does: on a book-nac.crane.aero page (a search result or a cart), it
 * grabs the page's rendered HTML as the browser shows it and keeps a running
 * list in this site's localStorage. You click it on each search (and any cart
 * page whose tax breakdown you want), then "Export JSON" writes one small
 * nepal-*.crane.json. Drop that in the app's capture folder; the Fare tab reads
 * it exactly like a HAR - without the 90 MB DevTools "Save all as HAR" dance.
 *
 * It makes NO network requests of its own. It only reads the page you have
 * already opened and passed Cloudflare on, in your own browser. The minified
 * one-liner the app's Copy button hands you is this same code, embedded in
 * desktop/ui.html as NEPAL_BOOKMARKLET (and in tools/nepal_bookmarklet.min.txt);
 * regenerate both from here when you edit this file.
 */
(function () {
  var KEY = 'otaNepalCapture.v1';
  var HOST = 'book-nac.crane.aero';
  if (location.hostname.indexOf(HOST) === -1) {
    alert('Open a Nepal Airlines search on ' + HOST + ' first, then click this.');
    return;
  }
  function load() {
    try { return JSON.parse(localStorage.getItem(KEY) || '[]'); } catch (e) { return []; }
  }
  function save(list) {
    try { localStorage.setItem(KEY, JSON.stringify(list)); } catch (e) { alert('Capture store is full - Export then Clear.'); }
  }
  function add(list) {
    var url = location.href;
    var page = { url: url, html: document.documentElement.outerHTML, at: new Date().toISOString() };
    var at = -1;
    for (var i = 0; i < list.length; i++) { if (list[i].url === url) { at = i; break; } }
    if (at >= 0) { list[at] = page; } else { list.push(page); }
    save(list);
    return list;
  }
  function download(list) {
    if (!list.length) { alert('Nothing captured yet. Open a search and click the bookmarklet.'); return; }
    var payload = { source: 'crane-bookmarklet', version: 1, captured_at: new Date().toISOString(), pages: [] };
    for (var i = 0; i < list.length; i++) { payload.pages.push({ url: list[i].url, html: list[i].html }); }
    var blob = new Blob([JSON.stringify(payload)], { type: 'application/json' });
    var a = document.createElement('a');
    a.href = URL.createObjectURL(blob);
    a.download = 'nepal-' + new Date().toISOString().replace(/[:.]/g, '-').slice(0, 19) + '.crane.json';
    document.body.appendChild(a);
    a.click();
    setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 1500);
  }
  function button(text, bg, fn) {
    var b = document.createElement('button');
    b.textContent = text;
    b.style.cssText = 'margin:2px 6px 0 0;border:0;border-radius:6px;padding:6px 10px;color:#fff;cursor:pointer;font:inherit;background:' + bg;
    b.onclick = fn;
    return b;
  }
  function render(list) {
    var el = document.getElementById('otaNepalPanel');
    if (!el) {
      el = document.createElement('div');
      el.id = 'otaNepalPanel';
      el.style.cssText = 'position:fixed;z-index:2147483647;right:16px;bottom:16px;max-width:280px;background:#1F4E78;color:#fff;font:13px/1.45 system-ui,Segoe UI,Arial,sans-serif;padding:12px 14px;border-radius:12px;box-shadow:0 8px 28px rgba(0,0,0,.4)';
      document.body.appendChild(el);
    }
    el.textContent = '';
    var title = document.createElement('div');
    title.style.cssText = 'font-weight:700;margin-bottom:4px';
    title.textContent = 'Nepal capture: ' + list.length + ' page(s)';
    el.appendChild(title);
    var hint = document.createElement('div');
    hint.style.cssText = 'opacity:.85;margin-bottom:8px';
    hint.textContent = 'Click on each search (and any cart page), then Export.';
    el.appendChild(hint);
    el.appendChild(button('Export JSON', '#2E7D32', function () { download(load()); }));
    el.appendChild(button('Clear', '#9A2A2A', function () { save([]); render([]); }));
    el.appendChild(button('Hide', '#55657A', function () { el.remove(); }));
  }
  render(add(load()));
})();

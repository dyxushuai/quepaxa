(function () {
  var tabs = Array.prototype.slice.call(document.querySelectorAll('[role="tab"]'));
  function activate(tab, focus) {
    tabs.forEach(function (t) {
      var sel = t === tab;
      t.setAttribute('aria-selected', sel ? 'true' : 'false');
      t.setAttribute('tabindex', sel ? '0' : '-1');
      var panel = document.getElementById(t.getAttribute('aria-controls'));
      if (panel) panel.hidden = !sel;
    });
    if (focus) tab.focus();
  }
  tabs.forEach(function (tab, idx) {
    tab.addEventListener('click', function () {
      activate(tab, false);
    });
    tab.addEventListener('keydown', function (e) {
      if (e.key === 'ArrowRight') {
        e.preventDefault();
        activate(tabs[(idx + 1) % tabs.length], true);
      } else if (e.key === 'ArrowLeft') {
        e.preventDefault();
        activate(tabs[(idx - 1 + tabs.length) % tabs.length], true);
      } else if (e.key === 'Home') {
        e.preventDefault();
        activate(tabs[0], true);
      } else if (e.key === 'End') {
        e.preventDefault();
        activate(tabs[tabs.length - 1], true);
      }
    });
  });

  function copyFallback(text) {
    var ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.top = '-9999px';
    ta.style.left = '-9999px';
    document.body.appendChild(ta);
    ta.select();
    var ok = false;
    try {
      ok = document.execCommand('copy');
    } catch (_err) {
      ok = false;
    }
    document.body.removeChild(ta);
    return ok;
  }

  var liveStatus = document.getElementById('copy-status');
  function announce(msg) {
    if (!liveStatus) return;
    liveStatus.textContent = '';
    setTimeout(function () {
      liveStatus.textContent = msg;
    }, 10);
  }

  function showCopied(btn) {
    btn.textContent = 'Copied';
    btn.setAttribute('data-copied', 'true');
    btn.setAttribute('aria-label', 'Command copied');
    announce('Command copied to clipboard');
    setTimeout(function () {
      btn.textContent = 'Copy';
      btn.removeAttribute('data-copied');
      btn.setAttribute('aria-label', 'Copy command');
    }, 1400);
  }

  function showFailed(btn) {
    btn.textContent = 'Select';
    btn.setAttribute('aria-label', 'Copy unavailable; select text manually');
    announce('Clipboard unavailable; select command text manually');
    setTimeout(function () {
      btn.textContent = 'Copy';
      btn.setAttribute('aria-label', 'Copy command');
    }, 1600);
  }

  var pres = document.querySelectorAll('#quickstart pre');
  Array.prototype.forEach.call(pres, function (pre) {
    if (pre.scrollWidth > pre.clientWidth) {
      pre.setAttribute('tabindex', '0');
    }
    var wrap = document.createElement('div');
    wrap.className = 'code-wrap';
    pre.parentNode.insertBefore(wrap, pre);
    wrap.appendChild(pre);
    var btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'copy-btn';
    btn.textContent = 'Copy';
    btn.setAttribute('aria-label', 'Copy command');
    btn.addEventListener('click', function () {
      var text = pre.textContent || '';
      if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(
          function () {
            showCopied(btn);
          },
          function () {
            if (copyFallback(text)) showCopied(btn);
            else showFailed(btn);
          }
        );
      } else if (copyFallback(text)) {
        showCopied(btn);
      } else {
        showFailed(btn);
      }
    });
    wrap.appendChild(btn);
  });
})();

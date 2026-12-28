(() => {
  if (!window.ragSessionActivity) {
    let active = false;
    let due = Date.now() + 3600000;
    const renew = async () => {
      due = Date.now() + 3600000;
      try {
        const response = await fetch('/api/auth/session/refresh', {
          method: 'POST', credentials: 'same-origin', mode: 'same-origin', cache: 'no-store',
        });
        if (response.status === 401) active = false;
        if (!response.ok) due = Date.now() + 60000;
      } catch {
        due = Date.now() + 60000;
      }
    };
    window.ragSessionActivity = mode => {
      active = mode !== 'stop';
      // Socket logins have no HTTP response to carry the renewed cookie.
      if (mode === 'login') void renew();
    };
    const onActivity = event => {
      if (active && event.isTrusted && Date.now() >= due) void renew();
    };
    for (const type of ['pointerdown', 'keydown', 'wheel']) {
      document.addEventListener(type, onActivity, {capture: true, passive: true});
    }
  }

  // This script can be installed from the document head and again on NiceGUI connect.
  if (!window.ragPushScreen) {
    const route = () => location.pathname + location.search + location.hash;
    const screenOf = url => new URL(url, location.href).pathname.slice(1);
    const busy = document.getElementById('rag-global-busy');
    const skeleton = document.getElementById('rag-nav-loading');
    let renderedRoute = route();
    let pending = null;
    let busyTimer;
    let pushing = false;
    let restoreY = null;
    const scrollPositions = new Map();
    const rememberScroll = () => {
      scrollPositions.set(renderedRoute, window.scrollY);
      if (scrollPositions.size > 100) scrollPositions.delete(scrollPositions.keys().next().value);
    };

    // Quasar scrolls the table horizontally, but the page owns vertical scrolling.
    // Move the real header only on Y so its buttons and columns stay in the same grid.
    const syncShiftHeader = () => {
      if (location.pathname !== '/shifts') return;
      const table = document.querySelector('.rag-shift-journal table.q-table');
      if (!table?.tHead) return;
      const rect = table.getBoundingClientRect();
      if (!rect.height) return;
      const top = document.querySelector('.rag-header-v2')?.getBoundingClientRect().bottom || 0;
      const max = rect.height - table.tHead.getBoundingClientRect().height;
      const offset = Math.max(0, Math.min(top - rect.top, max));
      table.tHead.style.transform = offset ? `translateY(${offset}px)` : '';
    };
    window.addEventListener('scroll', syncShiftHeader, { passive: true });
    window.addEventListener('resize', syncShiftHeader);
    // Keep the open tab visible when the window narrows or a phone rotates.
    let tabResizeTimer;
    window.addEventListener('resize', () => {
      clearTimeout(tabResizeTimer);
      tabResizeTimer = setTimeout(() => {
        for (const tabs of document.querySelectorAll('.rag-payroll-view .q-tabs__content, .rag-index-tabs .q-tabs__content')) {
          const active = tabs.querySelector('.q-tab--active');
          if (!active || !tabs.clientWidth || tabs.scrollWidth <= tabs.clientWidth) continue;
          const area = tabs.getBoundingClientRect();
          const item = active.getBoundingClientRect();
          if (item.left < area.left || item.right > area.right) {
            tabs.scrollLeft += item.left - area.left - (area.width - item.width) / 2;
          }
        }
      }, 160);
    });
    // Loading rows or changing the filters above them can move the grid without a scroll.
    new ResizeObserver(syncShiftHeader).observe(document.body);

    window.ragShiftSortDrag = (down, send) => {
      const bar = down.currentTarget;
      const chip = down.target.closest('[data-sort-field]');
      if (!down.isPrimary || down.button !== 0 || !chip || down.target.closest('.rag-sort-remove')) return;
      const rect = chip.getBoundingClientRect();
      const control = new AbortController();
      const options = {capture: true, signal: control.signal};
      const levels = [...bar.querySelectorAll('[data-sort-field]')];
      const from = levels.indexOf(chip);
      const others = levels.filter(item => item !== chip);
      const animations = new Map();
      const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)').matches;
      let ghost, position = from, destination = from;

      // Measure layout rather than animated coordinates: a moving neighbour must not
      // shift the insertion point back underneath a stationary pointer.
      const insertion = e => {
        const bounds = bar.getBoundingClientRect();
        const x = e.clientX - bounds.left, y = e.clientY - bounds.top;
        if (x < -6 || x > bounds.width + 6 || y < -6 || y > bounds.height + 6) return -1;
        if (x >= chip.offsetLeft && x <= chip.offsetLeft + chip.offsetWidth &&
            y >= chip.offsetTop && y <= chip.offsetTop + chip.offsetHeight) return position;
        for (const [i, node] of others.entries()) {
          if (y < node.offsetTop - 4) return i;
          if (y > node.offsetTop + node.offsetHeight + 4) continue;
          const threshold = node.offsetLeft + node.offsetWidth * (i < position ? .55 : .45);
          if (x < threshold) return i;
        }
        return others.length;
      };
      const number = (node, rank) => {
        const label = node.querySelector('.q-btn .block');
        if (label) label.textContent = label.textContent.replace(/^\d+\./, rank + '.');
      };
      const preview = index => {
        if (index === position) return;
        const previous = others.map(node => node.getBoundingClientRect());
        animations.forEach(animation => animation.cancel());
        animations.clear();
        position = index;
        const order = others.slice();
        order.splice(index, 0, chip);
        order.forEach((node, i) => {
          node.style.order = i + 1;
          number(node, i + 1);
        });
        number(ghost, index + 1);
        if (reducedMotion) return;
        others.forEach((node, i) => {
          const now = node.getBoundingClientRect();
          const dx = previous[i].left - now.left, dy = previous[i].top - now.top;
          if (dx || dy) animations.set(node, node.animate([
            {transform: 'translate(' + dx + 'px,' + dy + 'px)'}, {transform: 'none'},
          ], {duration: 160, easing: 'ease-out'}));
        });
      };
      const finish = e => {
        if (e.pointerId != null && e.pointerId !== down.pointerId) return;
        control.abort();
        if (!ghost) return;
        // Commit the visible preview, without hit-testing a second time after the row reflows.
        const next = e.type === 'pointerup' && chip.isConnected && destination >= 0 ? destination : from;
        preview(next);
        ghost.remove();
        chip.classList.remove('dragging', 'outside');
        if (next !== from) send([chip.dataset.sortField, levels[next].dataset.sortField]);
        else levels.forEach(node => node.style.removeProperty('order'));
      };
      const move = e => {
        if (e.pointerId !== down.pointerId) return;
        const dx = e.clientX - down.clientX, dy = e.clientY - down.clientY;
        if (!ghost) {
          if (Math.hypot(dx, dy) < 6) return;
          if (!chip.isConnected) return finish(e);
          // Capture on the wrapper, not the direction button, so dropping cannot also toggle it.
          chip.setPointerCapture(e.pointerId);
          ghost = chip.cloneNode(true);
          ghost.removeAttribute('id');
          ghost.removeAttribute('data-sort-field');
          ghost.querySelectorAll('[id]').forEach(node => node.removeAttribute('id'));
          ghost.inert = true;
          ghost.classList.add('rag-sort-ghost');
          ghost.style.width = rect.width + 'px';
          document.body.append(ghost);
          chip.classList.add('dragging');
        }
        const left = Math.max(0, Math.min(rect.left + dx, innerWidth - rect.width));
        const top = e.clientY > rect.height + 30 ? e.clientY - rect.height - 20 : e.clientY + 20;
        ghost.style.transform = 'translate(' + left + 'px,' + top + 'px)';
        destination = insertion(e);
        chip.classList.toggle('outside', destination < 0);
        preview(destination < 0 ? from : destination);
      };
      document.addEventListener('pointermove', move, options);
      document.addEventListener('pointerup', finish, options);
      document.addEventListener('pointercancel', finish, options);
      window.addEventListener('resize', finish, {signal: control.signal});
      document.addEventListener('keydown', e => { if (e.key === 'Escape') finish(e); }, options);
      window.addEventListener('blur', finish, {signal: control.signal});
    };

    window.ragHideBusy = (screen) => {
      if (screen && pending && pending.screen !== screen) return;
      clearTimeout(busyTimer);
      busy.classList.remove('show');
      if (!pending) return;
      const previous = pending;
      pending = null;
      delete skeleton.dataset.screen;
      skeleton.firstElementChild.textContent = '';
      document.querySelector('.rag-page')?.removeAttribute('aria-busy');
      document.title = previous.title;
      if (restoreY !== null) {
        window.scrollTo({top: restoreY, behavior: 'instant'});
        restoreY = null;
      }
      if (previous.screen === 'shifts') requestAnimationFrame(syncShiftHeader);
      previous.finish();
    };

    window.ragShowBusy = (label = 'Выполняется...', options = {}) => {
      const screen = options.navigation;
      if (pending && (!screen || pending.screen === screen)) return;
      if (pending) window.ragHideBusy();
      clearTimeout(busyTimer);
      if (screen) {
        rememberScroll();
        busy.classList.remove('show');
        let finish;
        const done = new Promise(resolve => { finish = resolve; });
        pending = {screen, title: document.title, done, finish};
        document.title = 'Загрузка… · ' + pending.title;
        skeleton.dataset.screen = screen;
        skeleton.firstElementChild.textContent = label;
        document.querySelector('.rag-page')?.setAttribute('aria-busy', 'true');
      } else {
        busy.querySelector('.rag-busy-label').textContent = label;
        busy.classList.add('show');
      }
      busyTimer = setTimeout(() => window.ragHideBusy(), options.timeout || (screen ? 90000 : 1200));
    };

    // Tell supporting browsers when our same-document navigation actually finishes.
    // Leave downloads, external URLs, reloads and other history mutations alone.
    window.navigation?.addEventListener('navigate', event => {
      if (!event.canIntercept || !event.destination.sameDocument) return;
      const traverse = event.navigationType === 'traverse';
      if (!pushing && !traverse) return;
      const url = new URL(event.destination.url);
      if (!/^\/(search|explorer|shifts|fleet|payroll|settings|index|stats|jobs)$/.test(url.pathname)) return;
      if (traverse && url.pathname + url.search + url.hash === renderedRoute) return;
      const screen = screenOf(url);
      if (traverse) window.ragShowBusy('Загрузка…', {navigation: screen});
      const task = pending;
      if (!task || task.screen !== screen) return;
      event.intercept({scroll: 'manual', focusReset: 'manual', handler: () => task.done});
      event.signal.addEventListener('abort', () => {
        if (pending === task) window.ragHideBusy();
      }, {once: true});
    });

    window.ragReplaceScreen = (path) => {
      window.ragHideBusy();
      history.replaceState({ragScreen: true}, '', path);
      renderedRoute = route();
    };
    window.ragPushScreen = (path) => {
      if (route() === path) return;
      const screen = screenOf(path);
      window.ragShowBusy('Загрузка…', {navigation: screen});
      history.replaceState({ ...history.state, ragScreen: true }, '');
      renderedRoute = path;
      restoreY = screen === 'search' ? scrollPositions.get(path) || 0 : 0;
      pushing = true;
      try {
        history.pushState({ragScreen: true}, '', path);
      } finally {
        pushing = false;
        renderedRoute = route();
      }
    };
    window.addEventListener('popstate', (event) => {
      if (!event.state?.ragScreen || route() === renderedRoute) return;
      window.ragShowBusy('Загрузка…', {navigation: screenOf(location.href)});
      renderedRoute = route();
      restoreY = scrollPositions.get(renderedRoute) || 0;
      const params = new URLSearchParams(location.search);
      emitEvent('rag_history_screen', {
        route: location.pathname, path: params.get('path') || '',
        kind: params.get('kind') || '', share: params.get('share') === '1',
        section: location.hash.replace(/^#settings-/, ''),
      });
    });

    const clickBusy = (event) => {
      const target = event.target.closest('button, .q-btn, [role="button"], a[href], [data-rag-target]');
      if (!target || target.closest('.q-menu, .rag-context-menu, .rag-shift-sort, [aria-haspopup="true"], [data-rag-local]')) return;
      if (target.disabled || target.getAttribute('aria-disabled') === 'true') return;
      const raw = target.getAttribute('aria-label') || target.querySelector('.block')?.textContent ||
        target.getAttribute('title') || target.innerText || '';
      const label = raw.trim().replace(/\s+/g, ' ').slice(0, 64) || 'Выполняется...';
      const usage = target.getAttribute('data-rag-usage') || '';
      const screen = usage.startsWith('navigation.') ? usage.slice(11) : target.dataset.ragTarget;
      if (screen) window.ragShowBusy('Открываю: ' + label, {navigation: screen});
      else window.ragShowBusy(label);
    };
    document.addEventListener('click', clickBusy, true);
    window.addEventListener('pagehide', () => window.ragHideBusy());
  }

  const installDiagnostics = () => {
    if (window._ragDiagInit) return;
    window._ragDiagInit = true;
    const routes = new Set(['/', '/search', '/explorer', '/cloud', '/shifts', '/fleet', '/payroll', '/settings',
      '/index', '/stats', '/jobs', '/auth/device']);
    const send = (action, extra = {}) => {
      const details = {};
      for (const key of ['duration_ms', 'downtime_ms', 'attempt', 'request_id', 'results']) {
        if (Number.isSafeInteger(extra[key]) && extra[key] >= 0) details[key] = extra[key];
      }
      for (const key of ['connected', 'persisted']) {
        if (typeof extra[key] === 'boolean') details[key] = extra[key];
      }
      if (['pushState', 'replaceState', 'popstate'].includes(extra.method)) details.method = extra.method;
      const body = JSON.stringify({ action, path: routes.has(location.pathname) ? location.pathname : '',
        online: navigator.onLine, elapsed_ms: Math.round(performance.now()), details });
      fetch('/api/ui-events', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body,
        keepalive: true,
        referrerPolicy: 'no-referrer',
      }).catch(() => {});
    };
    const searchActions = new Set(['search_run_start', 'search_render_final', 'search_run_done',
      'search_schedule', 'search_loading_render']);
    window.ragDiagLog = (action, details) => { if (searchActions.has(action)) send(action, details); };

    send('client_diag_ready');
    window.addEventListener('online', () => send('browser_online'));
    window.addEventListener('offline', () => send('browser_offline'));
    window.addEventListener('visibilitychange', () => send('visibility_change'));
    window.addEventListener('pagehide', (event) => send('pagehide', { persisted: !!event.persisted }));
    window.addEventListener('pageshow', (event) => send('pageshow', { persisted: !!event.persisted }));
    window.addEventListener('beforeunload', () => send('beforeunload'));
    window.addEventListener('error', () => send('javascript_error'));
    window.addEventListener('unhandledrejection', () => send('unhandled_rejection_error'));

    let socketAttached = false;
    let disconnectedAt = 0;
    const attachSocketDiagnostics = () => {
      const socket = window.socket;
      if (socketAttached || !socket || typeof socket.on !== 'function') return false;
      socketAttached = true;
      socket.on('disconnect', () => {
        window.ragHideBusy();
        disconnectedAt = Date.now();
        send('socket_disconnect');
      });
      socket.on('connect_error', () => send('socket_connect_error'));
      socket.io?.on('reconnect_attempt', (attempt) => send('socket_reconnect_attempt', { attempt: Number(attempt || 0) }));
      socket.io?.on('reconnect', (attempt) => {
        send('socket_reconnected', {
          attempt: Number(attempt || 0),
          downtime_ms: disconnectedAt ? Date.now() - disconnectedAt : 0,
        });
        setTimeout(() => {
          document.querySelector('[data-rag-refresh-screen]')?.click();
        }, 350);
        disconnectedAt = 0;
      });
      send('socket_diagnostics_ready', { connected: !!socket.connected });
      return true;
    };
    if (!attachSocketDiagnostics()) {
      const socketTimer = setInterval(() => {
        if (attachSocketDiagnostics()) clearInterval(socketTimer);
      }, 250);
      setTimeout(() => clearInterval(socketTimer), 15000);
    }

    const wrapHistory = (name) => {
      const original = history[name];
      if (!original || original._ragDiagWrapped) return;
      const wrapped = function(...args) {
        const result = original.apply(this, args);
        setTimeout(() => send('route_change', { method: name }), 0);
        return result;
      };
      wrapped._ragDiagWrapped = true;
      history[name] = wrapped;
    };
    wrapHistory('pushState');
    wrapHistory('replaceState');
    window.addEventListener('popstate', () => send('route_change', { method: 'popstate' }));

    let lastLost = false;
    let lastLoading = false;
    let lastPreparing = false;
    const scan = () => {
      const text = document.body ? document.body.innerText : '';
      const lost = text.includes('Соединение потеряно');
      const loading = text.includes('Ищу совпадения');
      const preparing = text.includes('Файловый индекс еще подготавливается');
      if (lost !== lastLost) {
        lastLost = lost;
        send(lost ? 'connection_lost_visible' : 'connection_lost_hidden');
      }
      if (loading !== lastLoading) {
        lastLoading = loading;
        send(loading ? 'search_loading_visible' : 'search_loading_hidden');
      }
      if (preparing !== lastPreparing) {
        lastPreparing = preparing;
        send(preparing ? 'preparing_error_visible' : 'preparing_error_hidden');
      }
    };
    let pending = false;
    const scheduleScan = () => {
      if (pending) return;
      pending = true;
      setTimeout(() => {
        pending = false;
        scan();
      }, 120);
    };
    new MutationObserver(scheduleScan).observe(document.documentElement, {
      childList: true,
      subtree: true,
      characterData: true,
    });
    setInterval(scan, 2000);
    scan();
  };
  installDiagnostics();

  const installOverflowTitles = () => {
    if (window.__ragOverflowTitlesInstalled) return;
    window.__ragOverflowTitlesInstalled = true;

    const closestElement = (target, selector) => {
      const node = target && typeof target.closest === 'function' ? target : target?.parentElement;
      return node && typeof node.closest === 'function' ? node.closest(selector) : null;
    };
    const textBoxFor = (el) => el.querySelector('.block') || el;
    const isOverflowing = (el) => el && el.scrollWidth > el.clientWidth + 1;
    const sync = (event) => {
      const el = closestElement(event.target, '[data-rag-overflow-title]');
      if (!el) return;
      const textBox = textBoxFor(el);
      if (isOverflowing(textBox)) {
        el.setAttribute('title', el.dataset.ragOverflowTitle || '');
      } else {
        el.removeAttribute('title');
      }
    };
    const clear = (event) => {
      const el = closestElement(event.target, '[data-rag-overflow-title]');
      if (el) el.removeAttribute('title');
    };

    document.addEventListener('mouseenter', sync, true);
    document.addEventListener('focusin', sync, true);
    document.addEventListener('mouseleave', clear, true);
    document.addEventListener('focusout', clear, true);
  };
  installOverflowTitles();

  if (window.__ragContextMenuInstalled) return;
  window.__ragContextMenuInstalled = true;

  document.addEventListener('dblclick', (event) => {
    const target = event.target instanceof Element ? event.target : event.target?.parentElement;
    if (!target || target.closest('button, a, input, textarea, select, [role="button"], .q-checkbox')) return;
    const item = target.closest('[data-rag-context="explorer-item"]');
    const opener = item?.querySelector('[data-rag-open]');
    if (opener) {
      event.preventDefault();
      opener.click();
    }
  });

  const menu = () => document.getElementById('rag-global-context-menu');
  const hide = () => { const m = menu(); if (m) m.style.display = 'none'; };
  const addButton = (m, label, action) => {
    const b = document.createElement('button');
    b.textContent = label;
    b.onclick = () => { hide(); action(); };
    m.appendChild(b);
  };
  const show = (event) => {
    const root = event.target.closest('.q-layout');
    if (!root) return;
    event.preventDefault();
    const m = menu();
    if (!m) return;
    const item = event.target.closest('[data-rag-context="explorer-item"]');
    m.innerHTML = '';
    if (item) {
      const itemType = item.dataset.ragType || 'file';
      const itemPath = decodeURIComponent(item.dataset.ragPath || '');
      const itemUrl = item.dataset.ragUrl || '';
      addButton(m, 'Открыть', () => {
        item.querySelector('[data-rag-open]')?.click();
      });
      if (itemType === 'file' && itemUrl) {
        addButton(m, 'Скачать', () => {
          const downloadButton = item.querySelector('[data-rag-download]');
          if (downloadButton) {
            downloadButton.click();
          } else {
            const a = document.createElement('a');
            a.href = itemUrl;
            a.download = '';
            document.body.appendChild(a);
            a.click();
            a.remove();
          }
        });
      }
      addButton(m, 'Копировать', () => item.querySelector('[data-rag-copy]')?.click());
      if (item.querySelector('[data-rag-cut]')) addButton(m, 'Вырезать', () => item.querySelector('[data-rag-cut]').click());
      if (item.querySelector('[data-rag-delete]')) addButton(m, 'Удалить', () => item.querySelector('[data-rag-delete]').click());
      addButton(m, 'Поделиться', () => item.querySelector('[data-rag-share]')?.click());
      if (item.querySelector('[data-rag-archive]')) addButton(m, 'Архивировать', () => item.querySelector('[data-rag-archive]').click());
      if (item.dataset.ragHidden === 'true') {
        addButton(m, 'Показать в интерфейсе', () => item.querySelector('[data-rag-unhide]')?.click());
      } else {
        addButton(m, 'Скрыть из интерфейса', () => item.querySelector('[data-rag-hide]')?.click());
      }
      addButton(m, item.dataset.ragFavorite === 'true' ? 'Убрать из избранного' : 'Добавить в избранное', () => item.querySelector('[data-rag-favorite-button]')?.click());
      addButton(m, 'Поделиться путем', () => navigator.clipboard && navigator.clipboard.writeText(itemPath));
    } else {
      addButton(m, 'Обновить экран', () => document.querySelector('[data-rag-refresh-screen]')?.click());
      addButton(m, 'Скопировать адрес экрана', () => navigator.clipboard && navigator.clipboard.writeText(location.href));
      addButton(m, 'Настройки', () => document.querySelector('[data-rag-open-settings]')?.click());
    }
    m.style.left = Math.min(event.clientX, window.innerWidth - 240) + 'px';
    m.style.top = Math.min(event.clientY, window.innerHeight - 160) + 'px';
    m.style.display = 'block';
  };

  let longPressTimer = null;
  let longPressX = 0;
  let longPressY = 0;
  const clearLongPress = () => {
    if (longPressTimer) clearTimeout(longPressTimer);
    longPressTimer = null;
  };
  const longPressSelect = (event) => {
    if (event.pointerType !== 'touch' && event.pointerType !== 'pen') return;
    if (event.target.closest('.rag-select-checkbox, input, textarea, select, .q-menu')) return;
    const item = event.target.closest('.rag-file-table-row, .rag-explorer-item');
    if (!item) return;
    const checkbox = item.querySelector('.rag-select-checkbox');
    if (!checkbox) return;
    longPressX = event.clientX;
    longPressY = event.clientY;
    longPressTimer = window.setTimeout(() => {
      item.dataset.ragLongPress = '1';
      checkbox.click();
      if (navigator.vibrate) navigator.vibrate(12);
      clearLongPress();
    }, 520);
  };
  const longPressMove = (event) => {
    if (!longPressTimer) return;
    if (Math.abs(event.clientX - longPressX) > 10 || Math.abs(event.clientY - longPressY) > 10) {
      clearLongPress();
    }
  };
  const suppressLongPressClick = (event) => {
    const item = event.target.closest('.rag-file-table-row, .rag-explorer-item');
    if (!item || item.dataset.ragLongPress !== '1') return;
    event.preventDefault();
    event.stopPropagation();
    delete item.dataset.ragLongPress;
  };

  document.addEventListener('contextmenu', show);
  document.addEventListener('pointerdown', longPressSelect, { passive: true });
  document.addEventListener('pointermove', longPressMove, { passive: true });
  document.addEventListener('pointerup', clearLongPress, true);
  document.addEventListener('pointercancel', clearLongPress, true);
  document.addEventListener('click', suppressLongPressClick, true);
  document.addEventListener('click', hide);
  document.addEventListener('scroll', hide, true);
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape') hide(); });
})();

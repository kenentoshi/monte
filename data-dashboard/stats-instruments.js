function statsInstrumentParts(instrument) {
  const exchange = instrument.split('.', 1)[0];
  return { instrument, exchange, family: instrumentFamily(instrument, exchange) };
}

function statsInstrumentOptions(instruments, filters, key) {
  const other = key === 'exchange' ? 'family' : 'exchange';
  const counts = new Map([...filters[key]].map(value => [value, 0]));
  for (const item of instruments) {
    if (!counts.has(item[key])) counts.set(item[key], 0);
    if (!filters[other].size || filters[other].has(item[other])) counts.set(item[key], counts.get(item[key]) + 1);
  }
  return [...counts].sort((a, b) => (key !== 'exchange' && counts.size < 20 ? b[1] - a[1] : 0)
    || a[0].localeCompare(b[0], undefined, { numeric: true }));
}

function createStatsInstrumentPicker(container, onSelect) {
  const names = { exchange: 'exchanges', family: 'families' };
  const filters = { exchange: new Set(), family: new Set() };
  let instruments = [], selected = '';
  const escape = value => String(value).replace(/[&<>"']/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[char]);
  container.innerHTML = `<div class="instrument-filters">${Object.keys(names).map(key => `
    <div class="filter" data-filter="${key}">
      <div class="filter-trigger"><button type="button" data-action="toggle" aria-expanded="false" aria-controls="${key}Menu"></button><button type="button" data-action="clear" aria-label="Clear ${key} filter" hidden>×</button></div>
      <div class="filter-menu" id="${key}Menu" hidden>
        <input type="search" aria-label="Search ${names[key]}" placeholder="Search ${names[key]}">
        <div class="filter-actions"><button type="button" data-action="none">Deselect All</button><button type="button" data-action="all">Select All</button></div>
        <div class="filter-options"></div><div class="filter-no-matches" hidden>No matches</div>
      </div>
    </div>`).join('')}</div>
    <div class="instrument-buttons" role="group" aria-label="Instruments" hidden></div>
    <div class="instrument-no-matches" hidden>No instruments match these filters.</div>`;
  const roots = [...container.querySelectorAll('[data-filter]')];
  const buttons = container.querySelector('.instrument-buttons');
  function search(root) {
    const query = root.querySelector('input[type="search"]').value.trim().toLowerCase();
    let count = 0;
    root.querySelectorAll('.filter-option').forEach(row => {
      row.hidden = !row.dataset.value.toLowerCase().includes(query);
      if (!row.hidden) count++;
    });
    root.querySelector('.filter-no-matches').hidden = count > 0;
  }
  function close() {
    for (const root of roots) {
      root.querySelector('.filter-menu').hidden = true;
      root.querySelector('[data-action="toggle"]').setAttribute('aria-expanded', 'false');
      root.querySelector('input[type="search"]').value = '';
      search(root);
    }
  }
  function positionMenu(root) {
    const menu = root.querySelector('.filter-menu');
    menu.style.left = '0px';
    const rect = menu.getBoundingClientRect();
    menu.style.left = `${Math.min(0, window.innerWidth - 16 - rect.right)}px`;
  }
  function render() {
    for (const root of roots) {
      const key = root.dataset.filter, chosen = filters[key];
      const title = !chosen.size ? `All ${names[key]}` : chosen.size === 1 ? [...chosen][0] : `${chosen.size} ${names[key]}`;
      root.querySelector('[data-action="toggle"]').textContent = `${title} ▾`;
      root.querySelector('[data-action="clear"]').hidden = !chosen.size;
      root.querySelector('.filter-trigger').classList.toggle('active', chosen.size > 0);
      const focused = document.activeElement;
      const focusedValue = focused.closest('.filter-option')?.dataset.value;
      root.querySelector('.filter-options').innerHTML = statsInstrumentOptions(instruments, filters, key).map(([value, count]) => `
        <div class="filter-option" data-value="${escape(value)}"><label><input type="checkbox" ${chosen.has(value) ? 'checked' : ''}><span>${escape(value)}</span></label><span class="filter-count">${count}</span><button type="button" data-action="only" aria-label="Only ${escape(value)}">Only</button></div>`).join('');
      search(root);
      if (focusedValue && root.contains(focused) === false) {
        [...root.querySelectorAll('.filter-option')].find(row => row.dataset.value === focusedValue)?.querySelector(focused.tagName === 'INPUT' ? 'input' : 'button').focus();
      }
    }
    const active = filters.exchange.size > 0 || filters.family.size > 0;
    const matches = active ? instruments.filter(item => Object.keys(filters).every(key => !filters[key].size || filters[key].has(item[key]))) : [];
    const visible = instruments.filter(item => item.instrument === selected || matches.includes(item));
    buttons.hidden = visible.length === 0;
    buttons.innerHTML = visible.map(item => `<button type="button" data-instrument="${escape(item.instrument)}" aria-pressed="${selected === item.instrument}">${escape(item.instrument)}</button>`).join('');
    container.querySelector('.instrument-no-matches').hidden = !active || matches.length > 0;
  }
  function apply() {
    const url = new URL(window.location.href);
    for (const key of Object.keys(filters)) {
      url.searchParams.delete(key);
      for (const value of filters[key]) url.searchParams.append(key, value);
    }
    window.history.replaceState(window.history.state, '', url);
    render();
  }
  function restore() {
    const params = new URLSearchParams(window.location.search);
    for (const key of Object.keys(filters)) filters[key] = new Set(params.getAll(key).filter(Boolean));
    close();
    render();
  }
  container.addEventListener('click', event => {
    const instrument = event.target.closest('[data-instrument]');
    if (instrument) { selected = instrument.dataset.instrument; render(); onSelect(selected); return; }
    const root = event.target.closest('[data-filter]');
    const action = event.target.closest('[data-action]')?.dataset.action;
    if (!root || !action) return;
    const key = root.dataset.filter;
    if (action === 'toggle') {
      const opening = root.querySelector('.filter-menu').hidden;
      close();
      if (opening) {
        root.querySelector('.filter-menu').hidden = false;
        root.querySelector('[data-action="toggle"]').setAttribute('aria-expanded', 'true');
        positionMenu(root);
        root.querySelector('input[type="search"]').focus();
      }
      return;
    }
    if (action === 'clear' || action === 'none') filters[key].clear();
    if (action === 'all') filters[key] = new Set(statsInstrumentOptions(instruments, filters, key).map(([value]) => value));
    if (action === 'only') filters[key] = new Set([event.target.closest('[data-value]').dataset.value]);
    apply();
  });
  container.addEventListener('change', event => {
    if (!event.target.matches('input[type="checkbox"]')) return;
    const key = event.target.closest('[data-filter]').dataset.filter;
    const value = event.target.closest('[data-value]').dataset.value;
    if (event.target.checked) filters[key].add(value); else filters[key].delete(value);
    apply();
  });
  container.addEventListener('input', event => {
    if (event.target.type === 'search') search(event.target.closest('[data-filter]'));
  });
  container.addEventListener('keydown', event => {
    if (event.key === 'Escape') { const root = event.target.closest('[data-filter]'); close(); root?.querySelector('[data-action="toggle"]').focus(); }
  });
  document.addEventListener('click', event => { if (!event.target.closest('[data-filter]')) close(); });
  container.addEventListener('focusout', event => { if (!container.contains(event.relatedTarget)) close(); });
  window.addEventListener('resize', () => roots.forEach(root => { if (!root.querySelector('.filter-menu').hidden) positionMenu(root); }));
  restore();
  return { restore, setData(values, value) { instruments = values.map(statsInstrumentParts); selected = value; render(); } };
}

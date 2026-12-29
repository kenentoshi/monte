/* Strategy table filters. Null selects all; an empty Set selects none. */
window.StrategyFilters = class StrategyFilters {
  static keys = ["instrument"];
  static labels = { instrument: "Instrument" };
  constructor(root, onChange) {
    this.root = root;
    this.onChange = onChange;
    this.items = [];
    this.readUrl();
    root.innerHTML = `<div class="market-filters" aria-label="Strategy filters">
      <div class="strategy-view-switch" role="group" aria-label="Show strategies">
        ${["all", "online", "running"].map(view => `<label><input type="radio" name="strategy-view" value="${view}"><span>${view[0].toUpperCase() + view.slice(1)}</span></label>`).join("")}
      </div>
      ${window.StrategyFilters.keys.map(key => `<div class="market-filter" data-filter="${key}">
        <div class="filter-trigger"><button type="button" data-toggle aria-expanded="false" aria-controls="strategy-${key}-menu"></button><button type="button" data-clear aria-label="Clear ${key}" hidden>×</button></div>
        <div class="filter-menu" id="strategy-${key}-menu" hidden>
          <input type="search" aria-label="Search ${window.StrategyFilters.labels[key].toLowerCase()}" placeholder="Search ${window.StrategyFilters.labels[key].toLowerCase()}">
          <div class="filter-actions"><button type="button" data-bulk="none">Deselect All</button><button type="button" data-bulk="all">Select All</button></div>
          <div class="filter-options"></div>
        </div>
      </div>`).join("")}
      <button type="button" data-reset>Reset</button>
    </div>`;
    root.addEventListener("click", event => this.click(event));
    root.addEventListener("change", event => {
      if (event.target.name === "strategy-view") {
        this.view = event.target.value;
        this.changed();
        return;
      }
      const input = event.target.closest("input[data-value]");
      if (!input) return;
      const key = input.closest("[data-filter]").dataset.filter;
      if (this.selected[key] === null) this.selected[key] = new Set(this.options(key).map(item => item.value));
      if (input.checked) this.selected[key].add(input.dataset.value);
      else this.selected[key].delete(input.dataset.value);
      this.changed();
    });
    root.addEventListener("input", event => {
      if (event.target.type === "search") this.renderOptions(event.target.closest("[data-filter]"));
    });
    document.addEventListener("click", event => {
      if (!event.composedPath().includes(root)) this.close();
    });
    document.addEventListener("keydown", event => {
      if (event.key !== "Escape") return;
      const filter = this.root.querySelector('[aria-expanded="true"]')?.closest("[data-filter]");
      this.close();
      filter?.querySelector("[data-toggle]").focus();
    });
    window.addEventListener("popstate", () => { this.readUrl(); this.render(); this.onChange(); });
    window.addEventListener("resize", () => this.position());
    this.render();
  }

  readUrl() {
    const params = new URLSearchParams(window.location.search);
    const view = params.get("strats");
    this.view = ["all", "online", "running"].includes(view) ? view : "online";
    this.selected = Object.fromEntries(window.StrategyFilters.keys.map(key =>
      [key, params.has(key) ? new Set(params.getAll(key).filter(Boolean)) : null]));
  }

  update(items) {
    const signature = JSON.stringify(items);
    if (signature === this.signature) return;
    this.signature = signature;
    this.items = items;
    this.render();
  }

  matches(item, except = null) {
    if ((this.view === "online" || this.view === "running") && !item.telemetry.includes("Online")) return false;
    if (this.view === "running" && item.state.includes("Stopped")) return false;
    return window.StrategyFilters.keys.every(key => key === except
      || this.selected[key] === null || item[key].some(value => this.selected[key].has(value)));
  }

  options(key) {
    const values = new Set([...this.items.flatMap(item => item[key]), ...(this.selected[key] || [])]);
    return [...values].map(value => ({ value, count: this.items.filter(item =>
      item[key].includes(value) && this.matches(item, key)).length }))
      .sort((a, b) => a.value.localeCompare(b.value, undefined, { numeric: true }));
  }

  click(event) {
    if (event.target.closest("[data-reset]")) {
      this.view = "online";
      for (const key of window.StrategyFilters.keys) this.selected[key] = null;
      this.close();
      this.changed();
      return;
    }
    const filter = event.target.closest("[data-filter]");
    if (!filter) { this.close(); return; }
    const key = filter.dataset.filter;
    if (event.target.closest("[data-toggle]")) {
      const menu = filter.querySelector(".filter-menu");
      const opening = menu.hidden;
      this.close();
      if (opening) {
        menu.hidden = false;
        filter.querySelector("[data-toggle]").setAttribute("aria-expanded", "true");
        this.position();
        menu.querySelector("input").focus();
      }
      return;
    }
    const clear = event.target.closest("[data-clear]");
    const bulk = event.target.closest("[data-bulk]");
    const only = event.target.closest("[data-only]");
    if (clear || bulk || only) {
      this.selected[key] = clear || bulk?.dataset.bulk === "all" ? null : new Set(only ? [only.dataset.only] : []);
      this.changed();
    }
  }

  changed() {
    const url = new URL(window.location.href);
    url.searchParams.delete("telemetry");
    url.searchParams.delete("state");
    url.searchParams.delete("strategy_view");
    url.searchParams.delete("strats");
    if (this.view !== "online") url.searchParams.set("strats", this.view);
    for (const key of window.StrategyFilters.keys) {
      url.searchParams.delete(key);
      if (this.selected[key] !== null) {
        for (const value of this.selected[key].size ? [...this.selected[key]].sort() : [""]) url.searchParams.append(key, value);
      }
    }
    window.history.replaceState(null, "", url);
    this.render();
    this.onChange();
  }

  close() {
    for (const filter of this.root.querySelectorAll("[data-filter]")) {
      filter.querySelector(".filter-menu").hidden = true;
      filter.querySelector("[data-toggle]").setAttribute("aria-expanded", "false");
      filter.querySelector("input[type=search]").value = "";
      this.renderOptions(filter);
    }
  }

  position() {
    for (const menu of this.root.querySelectorAll(".filter-menu:not([hidden])")) {
      menu.style.left = "0px";
      const rect = menu.getBoundingClientRect();
      menu.style.left = `${Math.min(0, window.innerWidth - rect.right - 12)}px`;
      menu.style.maxHeight = `${Math.max(120, window.innerHeight - rect.top - 12)}px`;
    }
  }

  renderOptions(filter) {
    const key = filter.dataset.filter;
    const search = filter.querySelector("input[type=search]").value.toLowerCase();
    const rows = this.options(key).filter(item => item.value.toLowerCase().includes(search));
    const focused = document.activeElement;
    const focusValue = filter.contains(focused) ? focused.dataset.value : undefined;
    const focusOnly = filter.contains(focused) ? focused.dataset.only : undefined;
    filter.querySelector(".filter-options").innerHTML = rows.map(({ value, count }) => `<div class="filter-option">
      <label><input type="checkbox" data-value="${escapeHtml(value)}" ${(this.selected[key] === null || this.selected[key].has(value)) ? "checked" : ""}><span>${escapeHtml(value)}</span><span class="filter-count">${count}</span></label>
      <button type="button" data-only="${escapeHtml(value)}" aria-label="Only ${escapeHtml(value)}">Only</button>
    </div>`).join("") || '<div class="filter-no-matches">No matches</div>';
    if (focusValue !== undefined || focusOnly !== undefined) {
      [...filter.querySelectorAll('[data-value], [data-only]')].find(element =>
        focusValue !== undefined ? element.dataset.value === focusValue : element.dataset.only === focusOnly
      )?.focus({ preventScroll: true });
    }
  }

  render() {
    for (const radio of this.root.querySelectorAll('input[name="strategy-view"]')) {
      radio.checked = radio.value === this.view;
    }
    for (const filter of this.root.querySelectorAll("[data-filter]")) {
      const key = filter.dataset.filter;
      const selected = this.selected[key];
      const label = window.StrategyFilters.labels[key];
      const values = selected === null ? [] : [...selected];
      const summary = selected === null ? "All"
        : values.length === 1 ? values[0] : `${values.length} selected`;
      filter.querySelector("[data-toggle]").textContent = `${label}: ${summary} ▾`;
      filter.querySelector("[data-toggle]").setAttribute("aria-label", `${label}: ${summary}`);
      filter.querySelector("[data-clear]").hidden = selected === null;
      filter.querySelector(".filter-trigger").classList.toggle("active", selected !== null);
      this.renderOptions(filter);
    }
    this.position();
  }

};

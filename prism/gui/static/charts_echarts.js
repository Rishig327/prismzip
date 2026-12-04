/* PRISM charts: draws the line / area / bar / donut / heatmap widgets with Apache ECharts (static/echarts.min.js, loaded before this file).
   The server sends the chart as JSON (data-option on .echart-host) plus an SVG fallback inside the same box; this file replaces the SVG with the
   ECharts chart. If ECharts or the JSON is missing, the SVG simply stays. No inline scripts, no eval: the option is data, formatting is done here.
   Exposes window.PrismCharts.mount(scope) / dispose(scope) for dash.js (widgets that load later). A click on a mark fires "prism:mark" {fk, fv}. */
(function () {
  "use strict";
  var live = [];

  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(v, kind, d) {
    if (v === null || v === undefined || isNaN(v)) return "\u2013";
    v = Number(v);
    if (kind === "int") return v.toLocaleString(undefined, { maximumFractionDigits: 0 });
    if (kind === "pct") return v.toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d }) + "%";
    return v.toLocaleString(undefined, { minimumFractionDigits: d, maximumFractionDigits: d });
  }
  function axisNum(v, kind) {                       // short numbers on the axis: 12k, 3.4M, 40%
    var a = Math.abs(v), s;
    if (a >= 1e6) s = (v / 1e6) + "M"; else if (a >= 1e4) s = (v / 1e3) + "k"; else s = String(v);
    return kind === "pct" ? s + "%" : s;
  }
  function prune() {
    live = live.filter(function (c) {
      if (document.body.contains(c.host)) return true;
      if (c.ro) c.ro.disconnect();
      c.chart.dispose();
      return false;
    });
  }

  function format(opt, m) {
    var kind = m.fmt || "int", d = m.decimals == null ? 1 : m.decimals, f = function (v) { return num(v, kind, d); };
    if (m.type === "pie") {
      opt.tooltip.formatter = function (p) { return p.marker + " " + esc(p.name) + ": <b>" + f(p.value) + "</b>" + (m.additive ? " (" + p.percent + "%)" : ""); };
    } else if (m.type === "heat") {
      opt.tooltip.formatter = function (p) { return esc(m.ys[p.value[1]]) + " \u00b7 " + esc(m.xs[p.value[0]]) + ": <b>" + f(p.value[2]) + "</b>"; };
      if (opt.series && opt.series[0].label) opt.series[0].label.formatter = function (p) { return f(p.value[2]); };
      if (opt.visualMap) opt.visualMap.formatter = function (v) { return axisNum(Math.round(v * 100) / 100, kind); };
    } else {
      opt.tooltip.valueFormatter = f;
      [opt.xAxis, opt.yAxis].forEach(function (ax) { if (ax && ax.type === "value") ax.axisLabel.formatter = function (v) { return axisNum(v, kind); }; });
    }
  }

  function mount(scope) {
    if (!window.echarts) return;                    // not loaded: the SVG fallback stays
    prune();
    [].forEach.call((scope || document).querySelectorAll(".echart-host:not([data-mounted])"), function (host) {
      var opt;
      try { opt = JSON.parse(host.getAttribute("data-option")); } catch (e) { return; }
      var m = opt._meta || {}; delete opt._meta;
      host.setAttribute("data-mounted", "1");
      try {
        format(opt, m);
        opt.textStyle = opt.textStyle || {};
        opt.textStyle.fontFamily = getComputedStyle(host).fontFamily || "sans-serif";      // the page font (a canvas cannot take "inherit")
        host.textContent = "";                      // remove the SVG fallback
        host.style.height = (parseInt(host.getAttribute("data-height"), 10) || 300) + "px";
        var chart = window.echarts.init(host, null, { renderer: "canvas" });
        chart.setOption(opt);
        var ro = "ResizeObserver" in window ? new ResizeObserver(function () { chart.resize(); }) : null;
        if (ro) ro.observe(host); else window.addEventListener("resize", function () { chart.resize(); });
        chart.on("click", function (p) {
          if (!m.fk) return;
          var v = m.by === "series" ? p.seriesName : m.by === "y" ? (m.ys || [])[p.value && p.value[1]] : p.name;
          if (v !== undefined && v !== null) host.dispatchEvent(new CustomEvent("prism:mark", { bubbles: true, detail: { fk: m.fk, fv: String(v) } }));
        });
        live.push({ chart: chart, host: host, ro: ro });
        var lg = host.parentNode && host.parentNode.querySelector(".legend");   // ECharts draws its own legend
        if (lg) lg.hidden = true;
      } catch (e) {                                 // anything goes wrong: put the plain-HTML message back rather than an empty box
        host.textContent = "The chart could not be drawn.";
        if (window.console) console.error("PRISM chart", e);
      }
    });
  }
  function dispose(scope) {
    live = live.filter(function (c) {
      if (!scope || !scope.contains(c.host)) return true;
      if (c.ro) c.ro.disconnect();
      c.chart.dispose();
      return false;
    });
  }

  window.PrismCharts = { mount: mount, dispose: dispose };
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", function () { mount(document); }); else mount(document);
})();

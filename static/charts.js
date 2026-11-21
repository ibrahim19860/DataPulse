/* Trend charts for a pipeline. Reads JSON from <script id="chart-data"> and draws with Chart.js.
   window.renderCharts() is called on page load and again after every live redraw. */
(function () {
  var STAGE_COLOR = {extract: "#2a78d6", transform: "#eb6834", load: "#1baf7a", "": "#2a78d6"};
  var STATUS_COLOR = {Healthy: "#138a5b", Warning: "#b8730a", Critical: "#d23b3b"};
  var INK = "#14213d", STEEL = "#5b6b86", GRID = "#e6eaf0";
  var charts = [];

  function label(s) { return s ? s.charAt(0).toUpperCase() + s.slice(1) : "Output"; }
  function ms(t) { return Date.parse(t); }
  function clock(v) { var d = new Date(v); return d.toLocaleTimeString([], {hour: "2-digit", minute: "2-digit"}); }
  function full(v) { var d = new Date(v); return d.toLocaleString([], {month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit"}); }

  function baseOptions(yTitle, yFmt) {
    return {
      responsive: true, maintainAspectRatio: false, animation: false,
      interaction: {mode: "nearest", axis: "x", intersect: false},
      plugins: {
        legend: {position: "top", align: "start", labels: {boxWidth: 10, boxHeight: 10, usePointStyle: true, pointStyle: "rectRounded", color: INK, font: {size: 12.5}}},
        tooltip: {backgroundColor: "#fff", titleColor: INK, bodyColor: INK, borderColor: "#d5dbe5", borderWidth: 1, padding: 10,
                  callbacks: {title: function (items) { return items.length ? full(items[0].parsed.x) : ""; }}}
      },
      scales: {
        x: {type: "linear", grid: {display: false}, border: {color: GRID},
            ticks: {color: STEEL, maxTicksLimit: 6, callback: function (v) { return clock(v); }, font: {size: 11.5}}},
        y: {beginAtZero: true, grid: {color: GRID}, border: {display: false},
            title: {display: !!yTitle, text: yTitle, color: STEEL, font: {size: 11.5}},
            ticks: {color: STEEL, maxTicksLimit: 5, font: {size: 11.5}, callback: yFmt || function (v) { return v.toLocaleString(); }}}
      },
      elements: {line: {borderWidth: 2, tension: 0}, point: {radius: 0, hoverRadius: 5, hitRadius: 8}}
    };
  }

  function line(el, datasets, yTitle, yFmt) {
    if (!el) return;
    charts.push(new Chart(el, {type: "line", data: {datasets: datasets}, options: baseOptions(yTitle, yFmt)}));
  }

  function series(data, key) {
    return Object.keys(data.series).map(function (stage) {
      var pts = data.series[stage].filter(function (p) { return p[key] !== null && p[key] !== undefined; })
        .map(function (p) { return {x: ms(p.t), y: p[key], status: p.status, col: p.missing_col}; });
      return {label: label(stage), data: pts, borderColor: STAGE_COLOR[stage], backgroundColor: STAGE_COLOR[stage], spanGaps: true};
    });
  }

  window.renderCharts = function () {
    charts.forEach(function (c) { c.destroy(); });
    charts = [];
    var node = document.getElementById("chart-data");
    if (!node || typeof Chart === "undefined") return;
    var data = JSON.parse(node.textContent);

    // Row counts: Extract vs Transform vs Load
    line(document.getElementById("c-rows"), series(data, "rows"), "Rows");

    // Missing values and duplicates (two small charts, same unit)
    var pct = function (v) { return v + "%"; };
    line(document.getElementById("c-missing"), series(data, "missing_pct"), "Worst column, % empty", pct);
    line(document.getElementById("c-dupes"), series(data, "dup_pct"), "% duplicate rows", pct);

    // Stage run durations, failed runs marked
    var byStage = {};
    data.runs.forEach(function (r) {
      if (r.duration_ms === null) return;
      (byStage[r.stage] = byStage[r.stage] || []).push({x: ms(r.t), y: r.duration_ms / 1000, status: r.status, msg: r.message});
    });
    var runSets = Object.keys(byStage).map(function (s) {
      var pts = byStage[s];
      return {label: label(s), data: pts, borderColor: STAGE_COLOR[s], backgroundColor: STAGE_COLOR[s],
              pointRadius: pts.map(function (p) { return p.status === "failed" ? 6 : 0; }),
              pointStyle: pts.map(function (p) { return p.status === "failed" ? "crossRot" : "circle"; }),
              pointBorderColor: pts.map(function (p) { return p.status === "failed" ? STATUS_COLOR.Critical : STAGE_COLOR[s]; }),
              pointBorderWidth: 2};
    });
    var dEl = document.getElementById("c-duration");
    if (dEl) {
      var opt = baseOptions("Seconds", function (v) { return v + " s"; });
      opt.plugins.tooltip.callbacks.label = function (ctx) {
        var p = ctx.raw;
        return ctx.dataset.label + ": " + p.y.toFixed(1) + " s" + (p.status === "failed" ? "  FAILED: " + p.msg : "");
      };
      if (runSets.length) charts.push(new Chart(dEl, {type: "line", data: {datasets: runSets}, options: opt}));
      else dEl.parentNode.innerHTML = '<p class="muted small chart-empty">No run durations reported yet. The ETL job reports them in runs.log or through the API.</p>';
    }

    // Healthy / Warning / Critical distribution per stage (horizontal stacked bars)
    var distEl = document.getElementById("c-dist");
    if (distEl) {
      var stages = Object.keys(data.distribution);
      var sets = ["Healthy", "Warning", "Critical"].map(function (s) {
        return {label: s, data: stages.map(function (st) { return data.distribution[st][s]; }),
                backgroundColor: STATUS_COLOR[s], borderColor: "#fff", borderWidth: 2, borderRadius: 4, borderSkipped: false, barThickness: 22};
      });
      charts.push(new Chart(distEl, {type: "bar", data: {labels: stages.map(label), datasets: sets},
        options: {indexAxis: "y", responsive: true, maintainAspectRatio: false, animation: false,
          plugins: {legend: {position: "top", align: "start", labels: {boxWidth: 10, boxHeight: 10, usePointStyle: true, pointStyle: "rectRounded", color: INK}},
                    tooltip: {backgroundColor: "#fff", titleColor: INK, bodyColor: INK, borderColor: "#d5dbe5", borderWidth: 1,
                              callbacks: {label: function (c) { return c.dataset.label + ": " + c.raw + " checks"; }}}},
          scales: {x: {stacked: true, grid: {color: GRID}, border: {display: false}, ticks: {color: STEEL, precision: 0},
                       title: {display: true, text: "Checks (last " + data.limit + ")", color: STEEL, font: {size: 11.5}}},
                   y: {stacked: true, grid: {display: false}, ticks: {color: INK, font: {size: 13}}}}}}));
    }
  };

  document.addEventListener("DOMContentLoaded", function () { window.renderCharts(); });
})();

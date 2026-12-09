/*
 * Move Plotly legends that sit outside the right edge of a plot to below the
 * plot when the graph is narrow (phones), so the legend does not squeeze the
 * plotting area. Desktop layouts are restored when the graph widens again.
 *
 * Multiple outside legends (e.g. the site-ranking bar charts) are merged into
 * a single legend, with each original legend becoming a titled group.
 */
(function () {
    "use strict";

    const NARROW_WIDTH = 576;
    const LEGEND_KEY = /^legend\d*$/;

    function legendKeys(layout) {
        return Object.keys(layout || {}).filter(key => LEGEND_KEY.test(key));
    }

    function isOutsideRight(legend) {
        return Boolean(legend) && Number(legend.x) >= 1;
    }

    function clone(value) {
        return value === undefined ? undefined : JSON.parse(JSON.stringify(value));
    }

    function orNull(value) {
        return value === undefined ? null : value;
    }

    function legendTitle(legend) {
        const title = legend && legend.title;
        return typeof title === "string" ? title : (title && title.text) || "";
    }

    function applyMobile(gd) {
        const layout = gd.layout;
        const outside = legendKeys(layout).filter(key => isOutsideRight(layout[key]));
        if (!outside.includes("legend")) {
            return;
        }
        const legendHeight = () => {
            const node = gd.querySelector(".legend");
            return node ? node.getBoundingClientRect().height : 0;
        };
        const original = {
            // Autosized figures take the container height, which this script
            // grows, so remember the rendered height rather than undefined.
            height: layout.height || gd._fullLayout.height,
            width: layout.width,
            autosize: layout.autosize,
            marginB: layout.margin ? layout.margin.b : undefined,
            marginR: layout.margin ? layout.margin.r : undefined,
            legends: {},
            traces: gd.data.map(trace => ({
                legend: trace.legend,
                legendgroup: trace.legendgroup,
                legendgrouptitle: clone(trace.legendgrouptitle),
            })),
        };
        outside.forEach(key => {
            original.legends[key] = clone(layout[key]);
        });
        gd._aeMobileLegend = original;

        const merged = outside.length > 1;
        const relayout = {};
        outside.forEach(key => {
            if (key !== "legend") {
                relayout[key] = { visible: false };
            }
        });
        relayout.legend = {
            title: merged ? { text: "" } : clone(layout.legend.title),
            orientation: merged ? "v" : "h",
            groupclick: "toggleitem",
            x: 0,
            xanchor: "left",
            y: 0,
            yanchor: "top",
            yref: "container",
            visible: true,
        };

        let restyle = null;
        if (merged) {
            restyle = { legend: [], legendgroup: [], "legendgrouptitle.text": [] };
            gd.data.forEach(trace => {
                const key = trace.legend || "legend";
                const grouped = outside.includes(key);
                restyle.legend.push(grouped ? "legend" : trace.legend);
                restyle.legendgroup.push(grouped ? key : trace.legendgroup);
                restyle["legendgrouptitle.text"].push(
                    grouped ? legendTitle(layout[key]) : trace.legendgrouptitle?.text
                );
            });
        }

        const apply = restyle
            ? window.Plotly.restyle(gd, restyle).then(() =>
                window.Plotly.relayout(gd, relayout))
            : window.Plotly.relayout(gd, relayout);
        return apply.then(() => {
            // Grow the figure so the legend sits below the existing plot area
            // instead of shrinking it, then anchor the legend at the bottom.
            const baseHeight = original.height;
            const extra = Math.ceil(legendHeight()) + 10;
            return window.Plotly.relayout(gd, {
                height: baseHeight + extra,
                // Relayouting height otherwise pins the width and disables
                // autosize, so later window resizes would not reflow the plot.
                width: orNull(original.width),
                autosize: orNull(original.autosize),
                "margin.b": (gd._fullLayout.margin.b || 0) + extra,
                "margin.r": Math.min(gd._fullLayout.margin.r, 20),
                "legend.y": extra / (baseHeight + extra),
            });
        });
    }

    function restoreDesktop(gd) {
        const original = gd._aeMobileLegend;
        delete gd._aeMobileLegend;
        const relayout = {
            height: original.height,
            width: orNull(original.width),
            autosize: orNull(original.autosize),
            "margin.b": orNull(original.marginB),
            "margin.r": orNull(original.marginR),
        };
        Object.entries(original.legends).forEach(([key, value]) => {
            relayout[key] = value;
        });
        const restyle = {
            legend: original.traces.map(trace => trace.legend),
            legendgroup: original.traces.map(trace => trace.legendgroup),
            legendgrouptitle: original.traces.map(trace => trace.legendgrouptitle || {}),
        };
        return window.Plotly.restyle(gd, restyle)
            .then(() => window.Plotly.relayout(gd, relayout))
            .then(() => window.Plotly.Plots.resize(gd));
    }

    function update(gd) {
        if (gd._aeLegendBusy || !window.Plotly || !gd.layout || !gd.data) {
            return;
        }
        const narrow = gd.offsetWidth > 0 && gd.offsetWidth < NARROW_WIDTH;
        // Plotly can emit plotly_afterplot synchronously from restyle/relayout,
        // so mark the graph busy before changing it to avoid re-entry.
        gd._aeLegendBusy = true;
        let work = null;
        try {
            if (narrow && !gd._aeMobileLegend) {
                work = applyMobile(gd);
            } else if (narrow && gd._aeMobileLegend) {
                // Dash replaced the figure (Plotly.react) with desktop legends.
                const outside = legendKeys(gd.layout).some(key =>
                    isOutsideRight(gd.layout[key]));
                if (outside) {
                    delete gd._aeMobileLegend;
                    work = applyMobile(gd);
                }
            } else if (!narrow && gd._aeMobileLegend) {
                work = restoreDesktop(gd);
            }
        } finally {
            Promise.resolve(work).catch(() => {}).finally(() => {
                gd._aeLegendBusy = false;
            });
        }
    }

    function bind(gd) {
        if (gd._aeLegendBound || typeof gd.on !== "function") {
            return;
        }
        gd._aeLegendBound = true;
        gd.on("plotly_afterplot", () => update(gd));
        update(gd);
    }

    function scan() {
        document.querySelectorAll(".js-plotly-plot").forEach(bind);
    }

    let resizeTimer = null;
    window.addEventListener("resize", () => {
        clearTimeout(resizeTimer);
        resizeTimer = setTimeout(() => {
            document.querySelectorAll(".js-plotly-plot").forEach(update);
        }, 200);
    });

    new MutationObserver(scan).observe(document.documentElement, {
        childList: true,
        subtree: true,
    });
    scan();
})();

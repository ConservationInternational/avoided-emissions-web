const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const test = require("node:test");
const vm = require("node:vm");

function harness(fetch) {
    const controls = [];
    const elements = {};
    const document = {
        readyState: "loading",
        addEventListener() {},
        removeEventListener() {},
        getElementById: id => elements[id] || null,
        querySelectorAll: () => [],
        createElement: () => ({
            style: {},
            appendChild() {},
            setAttribute() {},
            addEventListener() {},
        }),
    };
    const context = {
        window: { location: new URL("https://example.test/") },
        document,
        AbortController,
        URL,
        console,
        fetch,
        setTimeout: (callback) => callback(),
        MutationObserver: class { observe() {} },
        ol: {
            control: { Control: class { constructor(options) { controls.push(options); } } },
            proj: { transformExtent: (extent) => extent },
        },
    };
    const source = fs.readFileSync(
        path.join(__dirname, "../../webapp/assets/openlayersSitesMap.js"), "utf8"
    ).replace(/\}\)\(\);\s*$/, `
        globalThis.subject = { makeMvtTileLoadFunction, zoomToFeature, renderElement,
            renderAll, mountedMaps, focusTableRow, featureStyle, selectPlotSiteFromMap,
            bindPlotSiteSelection, selectRankingYear, setSelectedSites, filterPixelsBySite };
    })();`);
    context.window.ol = context.ol;
    vm.runInNewContext(source, context);
    return { ...context, controls, elements };
}

function mapElement() {
    return {
        _requestGeneration: 1,
        _tileAborts: new Set(),
        _cleanup: [],
        _olMap: { addControl() {} },
        getAttribute: () => null,
        isConnected: true,
    };
}

async function loadTile(subject, element) {
    const tile = {
        features: null,
        state: null,
        setLoader(loader) { this.loader = loader; },
        setFeatures(features) { this.features = features; },
        setState(state) { this.state = state; },
    };
    subject.makeMvtTileLoadFunction(element)(tile, "/api/sites-tiles/set/1/1/1");
    await tile.loader([], 1, "EPSG:3857");
    return tile;
}

test("valid empty tiles are successes, not errors", async () => {
    const env = harness(async () => ({
        ok: true, status: 200, arrayBuffer: async () => new ArrayBuffer(0),
    }));
    const tile = await loadTile(env.subject, mapElement());
    assert.equal(tile.features.length, 0);
    assert.equal(tile.state, null);
});

for (const status of [429, 503]) {
    test(`HTTP ${status} tiles retry finitely and expose an accessible error`, async () => {
        let requests = 0;
        const env = harness(async () => {
            requests++;
            return { ok: false, status };
        });
        const element = mapElement();
        const tile = await loadTile(env.subject, element);
        assert.equal(requests, 3);
        assert.equal(tile.features, null);
        assert.equal(tile.state, 3);
        assert.match(element._mapStatus.text.textContent, /could not load/);
        assert.equal(element._tileAborts.size, 0);
    });
}

test("expired sessions are visible and never decoded as successful empty tiles", async () => {
    let requests = 0;
    const env = harness(async () => {
        requests++;
        return { ok: true, status: 200, redirected: true };
    });
    const element = mapElement();
    const tile = await loadTile(env.subject, element);
    assert.equal(requests, 1);
    assert.equal(tile.state, 3);
    assert.match(element._mapStatus.text.textContent, /Session expired/);
});

test("stale tile generations cannot publish features", async () => {
    const element = mapElement();
    const env = harness(async () => {
        element._requestGeneration++;
        return { ok: true, status: 200, arrayBuffer: async () => new ArrayBuffer(0) };
    });
    const tile = await loadTile(env.subject, element);
    assert.equal(tile.features, null);
    assert.equal(tile.state, null);
});

test("table selection aborts the older extent lookup and fits only the latest feature", async () => {
    const pending = [];
    const fits = [];
    const env = harness((_url, options) => new Promise(resolve => {
        pending.push({ resolve, signal: options.signal });
    }));
    const element = mapElement();
    element.getAttribute = name =>
        name === "data-tile-url" ? "/api/sites-tiles/set/{z}/{x}/{y}" : null;
    const map = { getView: () => ({ fit: extent => fits.push(extent) }) };
    const oldRequest = env.subject.zoomToFeature(element, map, "old-feature");
    const newRequest = env.subject.zoomToFeature(element, map, "new-feature");
    assert.equal(pending[0].signal.aborted, true);
    for (const [index, request] of pending.entries()) {
        request.resolve({
            ok: true,
            json: async () => ({
                bounds: { west: index, south: index, east: index + 1, north: index + 1 },
            }),
        });
    }
    await Promise.all([oldRequest, newRequest]);
    assert.equal(fits.length, 1);
    assert.deepEqual(Array.from(fits[0]), [1, 1, 2, 2]);
});

test("initial bounds fit immediately without downloading all centroids", () => {
    let requests = 0;
    const env = harness(async () => { requests++; });
    const fits = [];
    const tileUrl = "/api/sites-tiles/set/{z}/{x}/{y}";
    const attributes = {
        "data-tile-url": tileUrl,
        "data-centroids-url": "/api/site-centroids/set",
        "data-bounds": JSON.stringify({ west: 1, south: 2, east: 3, north: 4 }),
    };
    const element = {
        ...mapElement(),
        id: "preview",
        classList: { contains: () => true },
        style: {},
        _lastTileUrl: tileUrl,
        _resizeObserverAttached: true,
        getAttribute: name => attributes[name] || "",
        _olMap: {
            getView: () => ({ fit: extent => fits.push(extent) }),
            updateSize() {},
        },
    };
    env.subject.renderElement(element);
    assert.equal(requests, 0);
    assert.equal(fits.length, 1);
    assert.deepEqual(Array.from(fits[0]), [1, 2, 3, 4]);
});

test("unloaded map selections use server filtering by canonical feature identity", () => {
    let filter;
    const api = {
        getRowNode: () => null,
        deselectAll() {},
        addEventListener() {},
        setFilterModel: value => { filter = value; },
    };
    const env = harness();
    env.window.dash_ag_grid = { getApi: () => api };
    env.subject.focusTableRow("site-preview-table", "canonical-feature");
    assert.equal(filter.feature_id.filter, "canonical-feature");
    assert.equal(filter.feature_id.type, "equals");
});

test("plot-map clicks publish the selected site to the plot selector", () => {
    const env = harness();
    const updates = [];
    env.elements["site-map-selection"] = {};
    env.window.dash_clientside = {
        set_props: (id, properties) => updates.push({ id, properties }),
    };

    env.subject.selectPlotSiteFromMap({ id: "task-sites-map" }, "canonical-site");

    assert.equal(updates.length, 1);
    assert.equal(updates[0].id, "site-map-selection");
    assert.equal(updates[0].properties.value, "canonical-site");
});

test("site legend clicks select canonical identities without hiding traces", () => {
    const env = harness();
    const updates = [];
    const handlers = {};
    let bindings = 0;
    const plot = {
        data: [{ meta: { site_id: "canonical-site" } }, { name: "All other sites" }],
        on(name, handler) { handlers[name] = handler; bindings++; },
    };
    env.document.querySelectorAll = () => [plot];
    env.elements["site-map-selection"] = {};
    env.window.dash_clientside = {
        set_props: (id, properties) => updates.push({ id, properties }),
    };
    env.subject.bindPlotSiteSelection();
    env.subject.bindPlotSiteSelection();
    assert.equal(bindings, 4);
    assert.equal(handlers.plotly_legendclick({ curveNumber: 0 }), false);
    assert.equal(updates[0].id, "site-map-selection");
    assert.equal(updates[0].properties.value, "canonical-site");
    assert.equal(handlers.plotly_legenddoubleclick({ curveNumber: 0 }), false);
    assert.equal(handlers.plotly_legendclick({ curveNumber: 1 }), undefined);
    assert.equal(updates.length, 1);
    plot.data[0].meta.site_id = "filtered-site";
    handlers.plotly_legendclick({ curveNumber: 0 });
    assert.equal(updates[1].properties.value, "filtered-site");
});

test("ranked bar clicks select canonical IDs, not display labels", () => {
    const env = harness();
    const selections = [];
    const handlers = {};
    env.document.querySelectorAll = () => [{
        on(name, handler) { handlers[name] = handler; },
    }];
    env.elements["site-map-selection"] = {};
    env.window.dash_clientside = {
        set_props: (_id, properties) => selections.push(properties.value),
    };
    env.subject.bindPlotSiteSelection();
    handlers.plotly_click({
        points: [{ x: "duplicate", customdata: "canonical-a" }],
    });
    handlers.plotly_click({
        points: [{ x: 2020, data: { meta: { site_id: "canonical-b" } } }],
    });
    handlers.plotly_click({ points: [{ x: 2020, data: { name: "All other sites" } }] });
    handlers.plotly_click({ points: [] });
    assert.deepEqual(selections, ["canonical-a", "canonical-b"]);
});

test("filtered yearly bars remain selectable without the graph wrapper class", () => {
    const env = harness();
    const selections = [];
    const handlers = {};
    const plot = {
        data: [{ meta: { site_id: "filtered-site" } }, { name: "All other sites" }],
        on(name, handler) { handlers[name] = handler; },
    };
    env.document.querySelectorAll = selector =>
        selector.split(",").some(part => part.trim() === "#task-results-graphs .js-plotly-plot")
            ? [plot] : [];
    env.elements["site-map-selection"] = {};
    env.window.dash_clientside = {
        set_props: (_id, properties) => selections.push(properties.value),
    };
    env.subject.bindPlotSiteSelection();
    assert.equal(typeof handlers.plotly_click, "function");
    handlers.plotly_click({ points: [{ data: plot.data[0] }] });
    assert.equal(handlers.plotly_legendclick({ curveNumber: 0 }), false);
    handlers.plotly_click({ points: [{ data: plot.data[1] }] });
    assert.deepEqual(selections, ["filtered-site", "filtered-site"]);
});

test("year ticks rerank stacked charts without selecting sites or aggregate plots", () => {
    const env = harness();
    const updates = [];
    env.window.dash_clientside = {
        set_props: (id, props) => updates.push({ id, props }),
    };
    const plot = { layout: { meta: { site_ranking: true, ranking_years: [2024, 2025] } } };
    const event = { annotation: { name: "ranking-year:2024" } };
    env.subject.selectRankingYear(plot, event);
    assert.equal(updates[0].id, "task-ranking-year-request");
    assert.equal(updates[0].props.data.year, 2024);
    env.subject.selectRankingYear(plot, event);
    assert.notEqual(updates[0].props.data.sequence, updates[1].props.data.sequence);
    event.annotation.name = "ranking-year:2023";
    env.subject.selectRankingYear(plot, event);
    event.annotation.name = "ranking-year:2025";
    plot.layout.meta.site_ranking = false;
    env.subject.selectRankingYear(plot, event);
    assert.equal(updates.length, 2);
});

test("unmount cancels pending requests, removes listeners and disposes the map", () => {
    const env = harness();
    const element = mapElement();
    const lookup = new AbortController();
    const tile = new AbortController();
    let cleaned = 0;
    let disposed = 0;
    element.isConnected = false;
    element._lookupAbort = lookup;
    element._tileAborts.add(tile);
    element._cleanup.push(() => cleaned++);
    element._olMap = { setTarget() {}, dispose: () => disposed++ };
    env.subject.mountedMaps.add(element);
    env.subject.renderAll();
    assert.equal(lookup.signal.aborted, true);
    assert.equal(tile.signal.aborted, true);
    assert.equal(cleaned, 1);
    assert.equal(disposed, 1);
    assert.equal(env.subject.mountedMaps.size, 0);
});

test("unlabelled polygons share styles across site identities and zoom levels", () => {
    const env = harness();
    let styleCount = 0;
    env.ol.style = {
        Fill: class {},
        Stroke: class {},
        Style: class { constructor() { styleCount++; } },
    };
    const element = {
        _selectedSiteId: "",
        _olMap: { getView: () => ({ getZoom: () => 3 }) },
    };
    const style = env.subject.featureStyle(element);
    for (let index = 0; index < 10000; index++) {
        style({
            getGeometry: () => ({ getType: () => "MultiPolygon" }),
            get: key => key === "site_id" ? `feature-${index}` : undefined,
        });
    }
    assert.equal(styleCount, 1);
});

test("task map polygons and pixels respect both source filters and explicit site selection", () => {
    const env = harness();
    env.ol.style = Object.fromEntries(
        ["Fill", "Stroke", "Style", "Text"].map(name => [name, class {}]),
    );
    const features = ["a", "b", "c", "d"].map(id => ({
        get: key => key === "site_id" ? id : undefined,
        getGeometry: () => ({ getType: () => "MultiPolygon" }),
    }));
    let pixels;
    const element = {
        id: "task-sites-map",
        _allowedSiteIds: new Set(["a", "b", "c"]),
        _allPixelFeatures: features,
        _pixelSource: { clear() {}, addFeatures: filtered => { pixels = filtered; } },
    };
    const style = env.subject.featureStyle(element);
    for (const [selection, expected] of [
        [[], ["a", "b", "c"]],
        [["a", "c", "d"], ["a", "c"]],
        [["b"], ["b"]],
        [["d"], []],
        [[], ["a", "b", "c"]],
    ]) {
        env.subject.setSelectedSites(element, selection);
        env.subject.filterPixelsBySite(element);
        assert.deepEqual(features.filter(feature => style(feature)).map(f => f.get("site_id")), expected);
        assert.deepEqual(pixels.map(f => f.get("site_id")), expected);
    }
});

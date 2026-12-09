(function () {
    const stateKey = "aeTaskView";
    const tabs = {
        "tab-overview": "overview",
        "tab-results": "results",
        "tab-plots": "plots",
        "tab-raw-results": "raw-results",
    };
    let owner = null;
    let ownerPath = null;
    let ownerTask = null;
    let current = null;
    let restoring = null;
    let changingMap = false;
    let sequence = 0;

    function selectedSiteIds(selection) {
        const value = selection.sites ?? selection.site;
        const ids = Array.isArray(value) ? value : value ? [value] : [];
        return [...new Set(ids.map(String))];
    }

    function viewKey(selection, tab) {
        return JSON.stringify([
            tab, selectedSiteIds(selection), selection.field || "", selection.value ?? null,
            selection.field2 || "", selection.value2 ?? null, selection.year ?? null,
        ]);
    }

    function mapElement() {
        return document.getElementById("task-sites-map");
    }

    function snapshot() {
        const saved = window.history.state?.[stateKey];
        return saved?.owner === owner ? saved : null;
    }

    function replace(saved) {
        window.history.replaceState(
            { ...window.history.state, [stateKey]: saved }, "", window.location.href,
        );
    }

    function saveViewport() {
        const el = mapElement();
        const saved = snapshot();
        if (restoring || changingMap || !el?._olMap || !saved ||
            JSON.stringify(el._selectedSiteIds || []) !==
                JSON.stringify(selectedSiteIds(saved.selection))) {
            return;
        }
        const view = el._olMap.getView();
        const center = view.getCenter();
        const zoom = view.getZoom();
        if (center?.length === 2 && center.every(Number.isFinite) && Number.isFinite(zoom)) {
            replace({
                ...saved,
                viewport: { center: [...center], zoom, rotation: view.getRotation() },
            });
        }
    }

    function beforeMapChange(siteIds) {
        const requested = Array.isArray(siteIds) ? siteIds : siteIds ? [siteIds] : [];
        if (!restoring && current &&
            JSON.stringify(requested.map(String)) !==
                JSON.stringify(selectedSiteIds(current.selection))) {
            saveViewport();
            changingMap = true;
        }
    }

    function watchMap(el) {
        if (el._historyViewportBound) {
            return;
        }
        el._historyViewportBound = true;
        el._olMap.on("moveend", saveViewport);
        el._cleanup.push(() => el._olMap.un("moveend", saveViewport));
    }

    function zoomToSite(siteId) {
        const el = mapElement();
        if (!el) {
            return window.dash_clientside.no_update;
        }
        const requested = selectedSiteIds({ sites: siteId });
        const token = ++sequence;
        const path = window.location.pathname;
        beforeMapChange(requested);
        const zoom = function () {
            if (token !== sequence || path !== window.location.pathname || !el.isConnected) {
                return;
            }
            watchMap(el);
            const saved = snapshot();
            const viewport = saved &&
                JSON.stringify(selectedSiteIds(saved.selection)) === JSON.stringify(requested)
                ? saved.viewport : null;
            el.dispatchEvent(new CustomEvent("zoom-to-site", {
                detail: { siteIds: requested, viewport },
            }));
        };
        if (el._olMap) {
            zoom();
        } else {
            // Map-ready fires before the initial extent fit finishes.
            el.addEventListener("ol-map-ready", () => queueMicrotask(zoom), { once: true });
        }
        return window.dash_clientside.no_update;
    }

    function urlForView(selection, tab) {
        const url = new URL(window.location.href);
        url.searchParams.set("tab", tabs[tab]);
        ["site", "field", "value", "field2", "value2", "year"].forEach(key => url.searchParams.delete(key));
        selectedSiteIds(selection).forEach(siteId => {
            url.searchParams.append("site", siteId);
        });
        if (selection.field && selection.value != null) {
            url.searchParams.set("field", selection.field);
            url.searchParams.set("value", selection.value);
        }
        if (selection.field2 && selection.value2 != null) {
            url.searchParams.set("field2", selection.field2);
            url.searchParams.set("value2", selection.value2);
        }
        if (selection.year != null) {
            url.searchParams.set("year", selection.year);
        }
        return url;
    }

    function sync(selection, tab, taskId) {
        selection = selection || {};
        const nextOwner = window.location.pathname + ":" + taskId;
        if (!tabs[tab]) {
            return window.dash_clientside.no_update;
        }
        if (owner !== nextOwner) {
            owner = nextOwner;
            ownerPath = window.location.pathname;
            ownerTask = taskId;
            restoring = null;
            changingMap = false;
            current = null;
        }
        if (selection.error) {
            restoring = null;
            changingMap = false;
            current = { owner, selection, tab, viewport: null };
            return window.dash_clientside.no_update;
        }
        if ((selection.field && selection.value == null) ||
            (selection.field2 && selection.value2 == null)) {
            changingMap = true;
            return window.dash_clientside.no_update;
        }
        const next = { owner, selection, tab, viewport: null };
        if (restoring) {
            const target = snapshot();
            if (target && viewKey(selection, tab) !== viewKey(target.selection, target.tab)) {
                return window.dash_clientside.no_update;
            }
            current = next;
            restoring = null;
            changingMap = false;
            zoomToSite(selectedSiteIds(selection));
            return window.dash_clientside.no_update;
        }
        if (!current) {
            const saved = snapshot();
            current = next;
            replace(saved && viewKey(saved.selection, saved.tab) === viewKey(selection, tab)
                ? saved : next);
            window.history.replaceState(window.history.state, "", urlForView(selection, tab));
            zoomToSite(selectedSiteIds(selection));
        } else if (viewKey(current.selection, current.tab) !== viewKey(selection, tab)) {
            saveViewport();
            const previous = snapshot();
            if (JSON.stringify(selectedSiteIds(current.selection)) ===
                JSON.stringify(selectedSiteIds(selection))) {
                next.viewport = previous?.viewport || null;
            }
            current = next;
            changingMap = false;
            window.history.pushState(
                { ...window.history.state, [stateKey]: next }, "", urlForView(selection, tab),
            );
        } else {
            changingMap = false;
            saveViewport();
        }
        return window.dash_clientside.no_update;
    }

    window.addEventListener("popstate", function () {
        if (!owner || ownerPath !== window.location.pathname ||
            !document.getElementById("detail-tabs")) {
            sequence++;
            current = null;
            restoring = null;
            changingMap = false;
            return;
        }
        if (!current) {
            return;
        }
        sequence++;
        restoring = true;
        changingMap = false;
        const el = mapElement();
        el?._lookupAbort?.abort();
        el?._olMap?.getView().cancelAnimations();
        window.dash_clientside.set_props("task-view-navigation", {
            data: {
                task_id: ownerTask,
                search: window.location.search,
                sequence,
            },
        });
    });

    window.dash_clientside = window.dash_clientside || {};
    window.dash_clientside.taskViewHistory = { sync, zoomToSite, beforeMapChange };
})();

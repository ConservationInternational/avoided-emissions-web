"""Dash application layout definitions.

Defines the page layouts for login, dashboard, task submission, task detail,
admin panel, and navigation components. Uses AG Grid for sortable/filterable
tables following the same patterns as the trends.earth-api-ui.
"""

import dash_ag_grid as dag
import dash_bootstrap_components as dbc
from config import Config
from dash import dcc, html

# Default covariates for the matching formula
DEFAULT_COVARIATES = [
    "precip",
    "temp",
    "elev",
    "slope",
    "dist_cities",
    "friction_surface",
    "pop_2015",
    "pop_growth",
]

# All available covariates (matching + additional options).
# total_biomass_2025 is loss-masked to 2025, so it can reflect deforestation
# after a site's start; it is available but not a default covariate.
ALL_COVARIATES = DEFAULT_COVARIATES + [
    "agb_2000",
    "total_biomass_2000",
    "total_biomass_2025",
    "sdg_baseline",
    "sdg_status_2019",
    "sdg_status_2023",
    "pop_2000",
    "pop_2005",
    "pop_2010",
    "pop_2020",
    "cropland_2003",
    "cropland_2007",
    "cropland_2011",
    "cropland_2015",
    "cropland_2019",
    "ecoregion",
    "pa",
]

# Exact match variables — at least one must be selected for each task.
# Names must match the output_name values in webapp/rasterize_vectors.py.
EXACT_MATCH_OPTIONS = [
    {"label": "Admin 0 (Country)", "value": "admin0"},
    {"label": "Admin 1 (Province / State)", "value": "admin1"},
    {"label": "Admin 2 (District)", "value": "admin2"},
    {"label": "Ecoregion", "value": "ecoregion"},
    {"label": "Protected Area (WDPA)", "value": "pa"},
]

DEFAULT_EXACT_MATCH = ["admin1", "ecoregion", "pa"]

# Variables that can be used as *either* exact match *or* covariates
# (but never both simultaneously).  When used as a covariate they are
# included in the propensity score formula; when used as an exact match
# they define stratification groups.
DUAL_PURPOSE_VARS = ["ecoregion", "pa"]

MATCHING_JOB_QUEUE_OPTIONS = [
    {
        "label": "ae-spot-gp3 (default)",
        "value": "ae-spot-gp3",
    },
    {
        "label": "ae-ondemand-gp3",
        "value": "ae-ondemand-gp3",
    },
]

# -- Column definitions (AG Grid) -------------------------------------------

TRUNCATED_CELL = {
    "whiteSpace": "nowrap",
    "overflow": "hidden",
    "textOverflow": "ellipsis",
}

# -- Typed AG Grid filters ---------------------------------------------------
# Spread one of these into a column definition so filtering and sorting match
# the column's data type instead of the text filter from DEFAULT_COL_DEF.

TEXT_FILTER = {"filter": "agTextColumnFilter"}

NUMBER_FILTER = {"filter": "agNumberColumnFilter"}

NUMERIC_COLUMN = {**NUMBER_FILTER, "type": "numericColumn"}

# Values are ISO date or datetime strings; placeholders ("-", "Ongoing") are
# treated as blank.  Client-side grids only: infinite grids filter on the
# server and must use server_date_filter().
DATE_FILTER = {
    "filter": "agDateColumnFilter",
    "cellDataType": False,
    "filterValueGetter": {"function": "localDateFilterValue(params)"},
    "filterParams": {"buttons": ["clear"]},
}


def option_filter(options, *, server_side=False):
    """Text filter limited to fixed choices.

    ``options`` maps display labels to the value a matching cell must equal.
    Server-side models receive ``type == "is:<value>"``.
    """
    return {
        "filter": "agTextColumnFilter",
        "filterParams": {
            "maxNumConditions": 1,
            "debounceMs": 0,
            "buttons": ["clear"],
            "filterOptions": [
                # Without "empty" first, the first zero-input option would be
                # active by default and the filter could never be cleared.
                "empty",
                *(
                    {
                        "displayKey": (
                            f"is:{str(value).lower()}"
                            if isinstance(value, bool)
                            else f"is:{value}"
                        ),
                        "displayName": label,
                        "numberOfInputs": 0,
                        "predicate": (
                            {"function": "isTruthyCell"}
                            if value is True
                            else {"function": "isFalsyCell"}
                            if value is False
                            else {"function": f"cellEquals({value!r})"}
                        ),
                    }
                    for label, value in options.items()
                ),
            ],
        },
        **({} if server_side else {"cellDataType": False}),
    }


BOOLEAN_FILTER = option_filter({"Yes": True, "No": False})


def server_text_filter(options=None):
    """Text filter restricted to the operators an infinite grid's server
    implements, with a single condition."""
    return {
        "filter": "agTextColumnFilter",
        "filterParams": {
            "maxNumConditions": 1,
            "filterOptions": options
            or ["contains", "notContains", "equals", "startsWith", "endsWith"],
        },
    }


def server_date_filter(options=None):
    """Date filter for infinite grids; the server parses ``dateFrom``/``dateTo``."""
    return {
        "filter": "agDateColumnFilter",
        "filterParams": {
            "maxNumConditions": 1,
            "buttons": ["clear"],
            "filterOptions": options
            or [
                "equals",
                "notEqual",
                "lessThan",
                "greaterThan",
                "inRange",
                "blank",
                "notBlank",
            ],
        },
    }


TASK_LIST_COLUMNS = [
    {
        "headerName": "Name",
        "field": "name",
        "flex": 2,
        "minWidth": 200,
        "pinned": "left",
        "cellStyle": {**TRUNCATED_CELL, "cursor": "pointer"},
        "tooltipField": "name",
        "filter": "agTextColumnFilter",
        "sortable": True,
        "cellRenderer": "TaskLink",
    },
    {
        "headerName": "Status",
        "field": "status",
        "flex": 1,
        "minWidth": 110,
        "cellStyle": {"fontSize": "12px"},
        "filter": "agTextColumnFilter",
        "sortable": True,
        "filterParams": {
            "buttons": ["clear", "apply"],
            "closeOnApply": True,
        },
        "cellRenderer": "StatusBadge",
    },
    {
        "headerName": "Progress",
        "field": "progress",
        "flex": 1,
        "minWidth": 140,
        "filter": "agNumberColumnFilter",
        "sortable": True,
        "cellRenderer": "TaskProgress",
    },
    {
        "headerName": "Sites",
        "field": "n_sites",
        "flex": 0.6,
        "minWidth": 80,
        "filter": "agNumberColumnFilter",
        "sortable": True,
    },
    {
        "headerName": "Resolution",
        "field": "resolution_m",
        "flex": 0.7,
        "minWidth": 110,
        "filter": "agNumberColumnFilter",
        "sortable": True,
        "headerTooltip": "Analysis resolution (metres)",
        "valueFormatter": {
            "function": "params.value === 1000 ? '1 km' : params.value + ' m'"
        },
    },
    {
        "headerName": "Method",
        "field": "matching_method",
        "flex": 0.7,
        "minWidth": 90,
        "filter": "agTextColumnFilter",
        "sortable": True,
        "headerTooltip": "Matching method (optimal or nearest)",
        "filterParams": {
            "buttons": ["clear", "apply"],
            "closeOnApply": True,
        },
    },
    {
        "headerName": "Params",
        "field": "params",
        "flex": 0.6,
        "minWidth": 100,
        "cellRenderer": "TaskParams",
        "cellStyle": {"display": "flex", "alignItems": "center"},
        "sortable": False,
        "filter": False,
    },
    {
        "headerName": "Logs",
        "field": "has_logs",
        "flex": 0.6,
        "minWidth": 100,
        "cellRenderer": "TaskLogs",
        "cellStyle": {"display": "flex", "alignItems": "center"},
        "sortable": False,
        "filter": False,
    },
    {
        "headerName": "Created",
        "field": "created_at",
        "flex": 1.5,
        "minWidth": 160,
        "sort": "desc",
        "sortIndex": 0,
        "sortable": True,
        **DATE_FILTER,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
    },
    {
        "headerName": "Submitted",
        "field": "submitted_at",
        "flex": 1.5,
        "minWidth": 160,
        "sortable": True,
        **DATE_FILTER,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
    },
    {
        "headerName": "Elapsed",
        "field": "elapsed_seconds",
        "flex": 0.8,
        "minWidth": 115,
        "sortable": True,
        "filter": "agNumberColumnFilter",
        "headerTooltip": "Time since submission (HH:MM:SS); numeric filters use seconds",
        "cellRenderer": "TaskElapsed",
    },
    {
        "headerName": "Completed",
        "field": "completed_at",
        "flex": 1.5,
        "minWidth": 160,
        "sortable": True,
        **DATE_FILTER,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
    },
    {
        "headerName": "Actions",
        "field": "actions",
        "flex": 0.8,
        "minWidth": 240,
        "cellRenderer": "TaskActions",
        "cellStyle": {"display": "flex", "alignItems": "center"},
        "sortable": False,
        "filter": False,
        "pinned": "right",
    },
]

COVARIATE_COLUMNS = [
    {
        "headerName": "Covariate",
        "field": "covariate_name",
        "checkboxSelection": True,
        "headerCheckboxSelection": True,
        "headerCheckboxSelectionFilteredOnly": True,
        "flex": 2,
        "minWidth": 200,
        "pinned": "left",
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "description",
        **TEXT_FILTER,
    },
    {
        "headerName": "Category",
        "field": "category",
        "flex": 1.2,
        "minWidth": 120,
        "filter": "agTextColumnFilter",
    },
    {
        "headerName": "Resolution",
        "field": "resolution",
        "flex": 0.7,
        "minWidth": 80,
        "filter": "agTextColumnFilter",
    },
    {
        "headerName": "Status",
        "field": "status",
        "flex": 1,
        "minWidth": 110,
        "cellRenderer": "StatusBadge",
        "filter": "agTextColumnFilter",
    },
    {
        "headerName": "GEE Task ID",
        "field": "gee_task_id",
        "flex": 1.5,
        "minWidth": 150,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "11px"},
        "tooltipField": "gee_task_id",
        **TEXT_FILTER,
    },
    {
        "headerName": "GCS Tiles",
        "field": "gcs_tiles",
        "flex": 0.7,
        "minWidth": 85,
        "cellRenderer": "TileCount",
        **NUMBER_FILTER,
    },
    {
        "headerName": "On S3",
        "field": "on_s3",
        "flex": 0.5,
        "minWidth": 65,
        "cellRenderer": "S3Status",
        **BOOLEAN_FILTER,
    },
    {
        "headerName": "Analysis readiness",
        "field": "analysis_readiness",
        "minWidth": 210,
        "filter": "agTextColumnFilter",
        "tooltipField": "analysis_readiness",
    },
    {
        "headerName": "Size (MB)",
        "field": "size_mb",
        "flex": 0.8,
        "minWidth": 90,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {
            "function": "params.value ? d3.format(',.1f')(params.value) : ''"
        },
        "type": "numericColumn",
    },
    {
        "headerName": "Merged URL",
        "field": "merged_url",
        "flex": 2.5,
        "minWidth": 250,
        "cellRenderer": "CogLink",
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "11px"},
        "tooltipField": "merged_url",
        **TEXT_FILTER,
    },
    {
        "headerName": "Error",
        "field": "error_message",
        "flex": 2,
        "minWidth": 200,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "11px", "color": "#721C24"},
        "tooltipField": "error_message",
        **TEXT_FILTER,
    },
    {
        "headerName": "Actions",
        "field": "actions",
        "flex": 1.5,
        "minWidth": 170,
        "cellRenderer": "CovariateActions",
        "sortable": False,
        "filter": False,
        "pinned": "right",
    },
]

RESULTS_TOTAL_COLUMNS = [
    {
        "headerName": "Site ID",
        "field": "site_id",
        "flex": 1,
        "minWidth": 120,
        "pinned": "left",
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "site_id",
        **TEXT_FILTER,
    },
    {
        "headerName": "Name",
        "field": "site_name",
        "flex": 1.5,
        "minWidth": 150,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "site_name",
        **TEXT_FILTER,
    },
    {
        "headerName": "Emissions Avoided (MgCO₂e)",
        "field": "emissions_avoided_mgco2e",
        "flex": 1.5,
        "minWidth": 180,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',.1f')(params.value)"},
        "type": "numericColumn",
        "sort": "desc",
        "sortIndex": 0,
    },
    {
        "headerName": "Forest Loss Avoided (ha)",
        "field": "forest_loss_avoided_ha",
        "flex": 1.5,
        "minWidth": 170,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',.1f')(params.value)"},
        "type": "numericColumn",
    },
    {
        "headerName": "Area (ha)",
        "field": "area_ha",
        "flex": 1,
        "minWidth": 110,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',.0f')(params.value)"},
        "type": "numericColumn",
    },
    {
        "headerName": "Period",
        "field": "period",
        "flex": 1,
        "minWidth": 110,
        **TEXT_FILTER,
    },
    {
        "headerName": "Sampled %",
        "field": "sampled_percent",
        "flex": 0.8,
        "minWidth": 100,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format('.1f')(params.value)"},
        "type": "numericColumn",
    },
]

RESULTS_YEARLY_COLUMNS = [
    {
        "headerName": "Site ID",
        "field": "site_id",
        "flex": 1,
        "minWidth": 120,
        "pinned": "left",
        "cellStyle": {**TRUNCATED_CELL},
        **TEXT_FILTER,
    },
    {
        "headerName": "Year",
        "field": "year",
        "flex": 0.6,
        "minWidth": 80,
        "filter": "agNumberColumnFilter",
        "sort": "asc",
        "sortIndex": 0,
    },
    {
        "headerName": "Site Defor. (ha)",
        "field": "treatment_defor_ha",
        "flex": 1.2,
        "minWidth": 140,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',.1f')(params.value)"},
        "type": "numericColumn",
    },
    {
        "headerName": "Control Defor. (ha)",
        "field": "control_defor_ha",
        "flex": 1.2,
        "minWidth": 150,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',.1f')(params.value)"},
        "type": "numericColumn",
    },
    {
        "headerName": "Emissions Avoided (MgCO₂e)",
        "field": "emissions_avoided_mgco2e",
        "flex": 1.5,
        "minWidth": 180,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',.1f')(params.value)"},
        "type": "numericColumn",
    },
    {
        "headerName": "Forest Loss Avoided (ha)",
        "field": "forest_loss_avoided_ha",
        "flex": 1.5,
        "minWidth": 170,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',.1f')(params.value)"},
        "type": "numericColumn",
    },
    {
        "headerName": "Matched Pixels",
        "field": "n_matched_pixels",
        "flex": 1,
        "minWidth": 120,
        "filter": "agNumberColumnFilter",
        "valueFormatter": {"function": "d3.format(',')(params.value)"},
        "type": "numericColumn",
    },
]

USER_MANAGEMENT_COLUMNS = [
    {
        "headerName": "",
        "colId": "actions",
        "cellRenderer": "UserActions",
        "width": 64,
        "minWidth": 64,
        "maxWidth": 64,
        "pinned": "left",
        "sortable": False,
        "filter": False,
        "resizable": False,
        "cellStyle": {"display": "flex", "alignItems": "center"},
    },
    {
        "headerName": "Name",
        "field": "name",
        "flex": 1.5,
        "minWidth": 150,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "name",
        **TEXT_FILTER,
    },
    {
        "headerName": "Email",
        "field": "email",
        "flex": 2,
        "minWidth": 200,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "email",
        **TEXT_FILTER,
    },
    {
        "headerName": "Access",
        "field": "app_access",
        "flex": 0.8,
        "minWidth": 100,
        "cellRenderer": "AccessBadge",
        "filter": "agTextColumnFilter",
        "sort": "asc",
    },
    {
        "headerName": "Role",
        "field": "app_role",
        "flex": 0.8,
        "minWidth": 90,
        "filter": "agTextColumnFilter",
    },
    {
        "headerName": "Institution",
        "field": "institution",
        "flex": 1.5,
        "minWidth": 150,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "institution",
        **TEXT_FILTER,
    },
]

USER_SITE_SET_COLUMNS = [
    {
        "headerName": "Name",
        "field": "name",
        "flex": 1.6,
        "minWidth": 180,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "name",
        **TEXT_FILTER,
    },
    {
        "headerName": "Source File",
        "field": "filename",
        "flex": 1.8,
        "minWidth": 200,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "filename",
        **TEXT_FILTER,
    },
    {
        "headerName": "Sites",
        "field": "n_sites",
        "flex": 0.7,
        "minWidth": 90,
        "type": "numericColumn",
        "filter": "agNumberColumnFilter",
    },
    {
        "headerName": "Skipped",
        "field": "ingest_stats",
        "flex": 0.7,
        "minWidth": 90,
        "type": "numericColumn",
        "filter": "agNumberColumnFilter",
        "valueGetter": {
            "function": "params.data.ingest_stats ? (params.data.ingest_stats.skipped_total || null) : null"
        },
        "valueFormatter": {"function": "params.value != null ? params.value : ''"},
        "tooltipValueGetter": {
            "function": "params.data.ingest_stats && params.data.ingest_stats.skipped_total ? 'Missing start date: ' + (params.data.ingest_stats.skipped_missing_required || 0) + ', Bad start date: ' + (params.data.ingest_stats.skipped_bad_start_date || 0) + ', Bad geometry: ' + (params.data.ingest_stats.skipped_bad_geometry || 0) : null"
        },
    },
    {
        "headerName": "Format",
        "field": "file_format",
        "flex": 0.7,
        "minWidth": 90,
        **TEXT_FILTER,
    },
    {
        "headerName": "Uploaded",
        "field": "uploaded_at",
        "flex": 1.3,
        "minWidth": 170,
        "sort": "desc",
        "sortIndex": 0,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
        **DATE_FILTER,
    },
    {
        "headerName": "Archived",
        "field": "is_archived",
        "flex": 0.8,
        "minWidth": 100,
        "valueFormatter": {"function": "params.value ? 'Yes' : 'No'"},
        **BOOLEAN_FILTER,
    },
    {
        "headerName": "Actions",
        "field": "id",
        "flex": 1.2,
        "minWidth": 230,
        "sortable": False,
        "filter": False,
        "pinned": "right",
        "cellRenderer": "SiteSetActions",
    },
]

USER_SITE_UPLOAD_COLUMNS = [
    {
        "headerName": "Source File",
        "field": "filename",
        "flex": 1.7,
        "minWidth": 200,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "filename",
        **TEXT_FILTER,
    },
    {
        "headerName": "Status",
        "field": "status",
        "flex": 0.9,
        "minWidth": 110,
        "cellRenderer": "StatusBadge",
        **TEXT_FILTER,
    },
    {
        "headerName": "Detected Features",
        "field": "n_features",
        "flex": 0.9,
        "minWidth": 130,
        "type": "numericColumn",
        "filter": "agNumberColumnFilter",
    },
    {
        "headerName": "Imported Sites",
        "field": "n_sites_imported",
        "flex": 0.9,
        "minWidth": 130,
        "type": "numericColumn",
        "filter": "agNumberColumnFilter",
    },
    {
        "headerName": "Skipped",
        "field": "ingest_stats",
        "flex": 0.7,
        "minWidth": 90,
        "type": "numericColumn",
        "filter": "agNumberColumnFilter",
        "valueGetter": {
            "function": "params.data.ingest_stats ? (params.data.ingest_stats.skipped_total || null) : null"
        },
        "valueFormatter": {"function": "params.value != null ? params.value : ''"},
        "tooltipValueGetter": {
            "function": "params.data.ingest_stats && params.data.ingest_stats.skipped_total ? 'Missing start date: ' + (params.data.ingest_stats.skipped_missing_required || 0) + ', Bad start date: ' + (params.data.ingest_stats.skipped_bad_start_date || 0) + ', Bad geometry: ' + (params.data.ingest_stats.skipped_bad_geometry || 0) : null"
        },
    },
    {
        "headerName": "Site Set",
        "field": "site_set_name",
        "flex": 1.4,
        "minWidth": 180,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "site_set_name",
        **TEXT_FILTER,
    },
    {
        "headerName": "Queued",
        "field": "created_at",
        "flex": 1.2,
        "minWidth": 165,
        "sort": "desc",
        "sortIndex": 0,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
        **DATE_FILTER,
    },
    {
        "headerName": "Started",
        "field": "started_at",
        "flex": 1.2,
        "minWidth": 165,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
        **DATE_FILTER,
    },
    {
        "headerName": "Completed",
        "field": "completed_at",
        "flex": 1.2,
        "minWidth": 165,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
        **DATE_FILTER,
    },
    {
        "headerName": "Error",
        "field": "error_message",
        "flex": 1.8,
        "minWidth": 220,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "error_message",
        **TEXT_FILTER,
    },
    {
        "headerName": "Actions",
        "field": "id",
        "flex": 0.95,
        "minWidth": 120,
        "sortable": False,
        "filter": False,
        "pinned": "right",
        "cellRenderer": "SiteUploadActions",
    },
]

USER_SITE_UPLOAD_ROW_STYLES = [
    {
        "condition": "params.data.status === 'pending'",
        "style": {"backgroundColor": "#E2E3E5", "color": "#495057"},
    },
    {
        "condition": "params.data.status === 'running'",
        "style": {"backgroundColor": "#CCE5FF", "color": "#084298"},
    },
    {
        "condition": "params.data.status === 'completed'",
        "style": {"backgroundColor": "#D1E7DD", "color": "#0F5132"},
    },
    {
        "condition": "params.data.status === 'failed'",
        "style": {"backgroundColor": "#F8D7DA", "color": "#721C24"},
    },
    {
        "condition": "params.data.status === 'cancelled'",
        "style": {"backgroundColor": "#FFF3CD", "color": "#664D03"},
    },
]

COMBINED_SITE_UPLOAD_COLUMNS = [
    {
        "headerName": "Name",
        "field": "site_set_name",
        "flex": 1.5,
        "minWidth": 160,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "site_set_name",
        **TEXT_FILTER,
    },
    {
        "headerName": "Source File",
        "field": "filename",
        "flex": 1.8,
        "minWidth": 200,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "filename",
        **TEXT_FILTER,
    },
    {
        "headerName": "Status",
        "field": "status",
        "flex": 0.9,
        "minWidth": 110,
        "cellRenderer": "StatusBadge",
        **TEXT_FILTER,
    },
    {
        "headerName": "Sites Imported",
        "field": "n_sites_imported",
        "flex": 0.9,
        "minWidth": 130,
        "type": "numericColumn",
        "filter": "agNumberColumnFilter",
    },
    {
        "headerName": "Skipped",
        "field": "ingest_stats",
        "flex": 0.7,
        "minWidth": 90,
        "type": "numericColumn",
        "filter": "agNumberColumnFilter",
        "valueGetter": {
            "function": "params.data.ingest_stats ? (params.data.ingest_stats.skipped_total || null) : null"
        },
        "valueFormatter": {"function": "params.value != null ? params.value : ''"},
        "tooltipValueGetter": {
            "function": "params.data.ingest_stats && params.data.ingest_stats.skipped_total ? 'Missing start date: ' + (params.data.ingest_stats.skipped_missing_required || 0) + ', Bad start date: ' + (params.data.ingest_stats.skipped_bad_start_date || 0) + ', Bad geometry: ' + (params.data.ingest_stats.skipped_bad_geometry || 0) : null"
        },
    },
    {
        "headerName": "Archived",
        "field": "is_archived",
        "flex": 0.7,
        "minWidth": 90,
        "valueFormatter": {"function": "params.value ? 'Yes' : ''"},
        **BOOLEAN_FILTER,
    },
    {
        "headerName": "Queued",
        "field": "created_at",
        "flex": 1.2,
        "minWidth": 165,
        "sort": "desc",
        "sortIndex": 0,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
        **DATE_FILTER,
    },
    {
        "headerName": "Completed",
        "field": "completed_at",
        "flex": 1.2,
        "minWidth": 165,
        "cellStyle": {**TRUNCATED_CELL, "fontSize": "12px"},
        "cellRenderer": "LocalDateTime",
        **DATE_FILTER,
    },
    {
        "headerName": "Error",
        "field": "error_message",
        "flex": 1.8,
        "minWidth": 220,
        "cellStyle": {**TRUNCATED_CELL},
        "tooltipField": "error_message",
        **TEXT_FILTER,
    },
    {
        "headerName": "Actions",
        "field": "id",
        "flex": 1.5,
        "minWidth": 240,
        "sortable": False,
        "filter": False,
        "pinned": "right",
        "cellRenderer": "SiteSetAndUploadActions",
    },
]


# -- AG Grid defaults (mirroring api-ui patterns) ---------------------------

DEFAULT_GRID_OPTIONS = {
    "enableCellTextSelection": True,
    "ensureDomOrder": True,
    "animateRows": False,
    "suppressMenuHide": True,
    "suppressHorizontalScroll": False,
    "alwaysShowHorizontalScroll": True,
    "rowHeight": 32,
    "headerHeight": 32,
}

DEFAULT_COL_DEF = {
    "resizable": True,
    "sortable": True,
    "filter": True,
    "minWidth": 50,
    "suppressSizeToFit": True,
    "wrapText": True,
    "autoHeight": False,
}

TASK_STATUS_ROW_STYLES = [
    {
        "condition": "params.data.status === 'failed'",
        "style": {"backgroundColor": "#F8D7DA", "color": "#721C24"},
    },
    {
        "condition": "params.data.status === 'succeeded'",
        "style": {"backgroundColor": "#D1E7DD", "color": "#0F5132"},
    },
    {
        "condition": "params.data.status === 'running'",
        "style": {"backgroundColor": "#CCE5FF", "color": "#084298"},
    },
    {
        "condition": "params.data.status === 'submitted'",
        "style": {"backgroundColor": "#FFF3CD", "color": "#664D03"},
    },
    {
        "condition": "params.data.status === 'submitting'",
        "style": {"backgroundColor": "#E2E3E5", "color": "#495057"},
    },
    {
        "condition": "params.data.status === 'pending'",
        "style": {"backgroundColor": "#E2E3E5", "color": "#495057"},
    },
]

COVARIATE_STATUS_ROW_STYLES = [
    # Greyed-out: nothing anywhere
    {
        "condition": "(!params.data.gcs_tiles || params.data.gcs_tiles === 0) && !params.data.on_s3 && !params.data.status",
        "style": {"backgroundColor": "#F5F5F5", "color": "#AAAAAA"},
    },
    # Export phase
    {
        "condition": "params.data.status === 'pending_export'",
        "style": {"backgroundColor": "#E2E3E5", "color": "#495057"},
    },
    {
        "condition": "params.data.status === 'exporting'",
        "style": {"backgroundColor": "#CCE5FF", "color": "#084298"},
    },
    {
        "condition": "params.data.status === 'exported'",
        "style": {"backgroundColor": "#FFF3CD", "color": "#664D03"},
    },
    # Merge phase
    {
        "condition": "params.data.status === 'pending_merge'",
        "style": {"backgroundColor": "#E2E3E5", "color": "#495057"},
    },
    {
        "condition": "params.data.status === 'merging'",
        "style": {"backgroundColor": "#CCE5FF", "color": "#084298"},
    },
    # Merged / on S3
    {
        "condition": "params.data.on_s3 && !params.data.ready_for_analysis && !params.data.status",
        "style": {"backgroundColor": "#FFF3CD", "color": "#664D03"},
    },
    {
        "condition": "params.data.ready_for_analysis",
        "style": {"backgroundColor": "#D1E7DD", "color": "#0F5132"},
    },
    # Failed / cancelled
    {
        "condition": "params.data.status === 'failed'",
        "style": {"backgroundColor": "#F8D7DA", "color": "#721C24"},
    },
    {
        "condition": "params.data.status === 'cancelled'",
        "style": {"backgroundColor": "#F8D7DA", "color": "#721C24"},
    },
]


def _make_ag_grid(
    table_id,
    column_defs,
    *,
    row_model="clientSide",
    height="600px",
    style_conditions=None,
    grid_options_extra=None,
    row_data=None,
):
    """Create an AG Grid component using api-ui conventions.

    Args:
        table_id: HTML id for the grid component.
        column_defs: list of AG-Grid column definitions.
        row_model: 'clientSide' or 'infinite'.
        height: CSS height string.
        style_conditions: optional row-style conditions list.
        grid_options_extra: dict merged into DEFAULT_GRID_OPTIONS.
        row_data: initial row data (clientSide mode only).
    """
    grid_opts = {**DEFAULT_GRID_OPTIONS}
    if grid_options_extra:
        grid_opts.update(grid_options_extra)

    kwargs = {
        "id": table_id,
        "columnDefs": column_defs,
        "defaultColDef": DEFAULT_COL_DEF,
        "rowModelType": row_model,
        "dashGridOptions": grid_opts,
        "style": {"height": height, "width": "100%"},
        "className": "ag-theme-alpine",
    }

    if style_conditions:
        kwargs["getRowStyle"] = {"styleConditions": style_conditions}

    if row_data is not None and row_model == "clientSide":
        kwargs["rowData"] = row_data

    return dag.AgGrid(**kwargs)


# -- Navigation bar ----------------------------------------------------------


def logout_form(label, button_class="nav-link btn btn-link"):
    """A button that signs out via a CSRF-protected POST to /auth/logout."""
    try:
        from flask_wtf.csrf import generate_csrf

        token = generate_csrf()
    except (RuntimeError, KeyError):
        # Outside a request (e.g. layout tests); the server rejects the
        # submission and shows the sign-out page instead.
        token = ""
    return html.Form(
        [
            dcc.Input(type="hidden", name="csrf_token", value=token),
            html.Button(label, type="submit", className=button_class),
        ],
        method="POST",
        action="/auth/logout",
        className="d-inline m-0",
    )


def navbar(user=None, active_page=None):
    """Top navigation bar.

    Parameters
    ----------
    active_page : str | None
        One of ``"/submit"``, ``"/"``, ``"/admin"``, ``"/settings"``, ``"/docs"``.
        The matching nav link is rendered bold to indicate the current page.
    """
    nav_items = []
    if user:
        nav_items = [
            dbc.NavItem(
                dbc.NavLink(
                    "Submit Task",
                    href="/submit",
                    active=(active_page == "/submit"),
                    className="fw-bold" if active_page == "/submit" else "",
                )
            ),
            dbc.NavItem(
                dbc.NavLink(
                    "View Tasks",
                    href="/",
                    active=(active_page == "/"),
                    className="fw-bold" if active_page == "/" else "",
                )
            ),
        ]
        nav_items.append(
            dbc.NavItem(
                dbc.NavLink(
                    "Admin",
                    href="/admin",
                    active=(active_page == "/admin"),
                    className="fw-bold" if active_page == "/admin" else "",
                )
            )
        )
        nav_items.append(
            dbc.NavItem(
                dbc.NavLink(
                    "Profile",
                    href="/settings",
                    active=(active_page == "/settings"),
                    className="fw-bold" if active_page == "/settings" else "",
                )
            )
        )

    nav_items.append(
        dbc.NavItem(
            dbc.NavLink(
                "Documentation",
                href="/docs",
                active=(active_page == "/docs"),
                className="fw-bold" if active_page == "/docs" else "",
            )
        )
    )

    right_items = []
    if user:
        right_items = [
            dbc.NavItem(dbc.NavLink(user.name, disabled=True, className="text-light")),
            dbc.NavItem(logout_form("Logout")),
        ]
    else:
        right_items = [
            dbc.NavItem(dbc.NavLink("Login", href="/login")),
        ]

    return dbc.Navbar(
        dbc.Container(
            [
                dbc.NavbarBrand(
                    [
                        html.Img(
                            src="/assets/CI_Logo.png",
                            height="36",
                            className="me-3",
                            alt="Conservation International",
                        ),
                        html.Span(
                            "Avoided Emissions",
                            style={
                                "borderLeft": "1px solid rgba(255,255,255,0.3)",
                                "paddingLeft": "0.75rem",
                            },
                        ),
                    ],
                    href="/",
                    className="fw-bold d-flex align-items-center",
                ),
                dbc.NavbarToggler(id="navbar-toggler", n_clicks=0),
                dbc.Collapse(
                    [
                        dbc.Nav(nav_items, className="me-auto", navbar=True),
                        dbc.Nav(right_items, navbar=True),
                    ],
                    id="navbar-collapse",
                    is_open=False,
                    navbar=True,
                ),
            ],
            fluid="lg",
        ),
        color="dark",
        dark=True,
        className="mb-4 ae-navbar shadow-sm",
    )


def footer():
    """Footer bar with legal links — shown on authenticated pages."""
    # Build git version display with link to GitHub commit
    git_sha = Config.GIT_REVISION
    version_display = []
    if git_sha:
        short_sha = git_sha[:7]
        github_url = (
            f"https://github.com/ConservationInternational/avoided-emissions-web"
            f"/commit/{git_sha}"
        )
        version_display = [
            html.Span("·", className="ae-footer-separator"),
            html.A(
                f"Version: {short_sha}",
                href=github_url,
                target="_blank",
                rel="noopener noreferrer",
                className="ae-footer-link",
                style={"fontFamily": "monospace"},
            ),
        ]

    return html.Footer(
        dbc.Container(
            [
                dbc.Row(
                    dbc.Col(
                        html.Div(
                            [
                                html.Span(
                                    "Powered by",
                                    className="ae-footer-powered-text",
                                ),
                                html.Img(
                                    src="/assets/trends_earth_bl_print.png",
                                    alt="Trends.Earth",
                                    className="ae-footer-powered-logo",
                                ),
                            ],
                            className="ae-footer-powered",
                        ),
                        className="text-center",
                    ),
                ),
                dbc.Row(
                    dbc.Col(
                        [
                            html.A(
                                "Privacy Policy",
                                href="https://www.conservation.org/privacy-policy",
                                target="_blank",
                                rel="noopener noreferrer",
                                className="ae-footer-link",
                            ),
                            html.Span("·", className="ae-footer-separator"),
                            html.A(
                                "Terms of Use",
                                href="https://www.conservation.org/terms-of-use",
                                target="_blank",
                                rel="noopener noreferrer",
                                className="ae-footer-link",
                            ),
                            *version_display,
                        ],
                        className="text-center",
                    ),
                ),
            ],
            fluid="lg",
        ),
        className="ae-footer",
    )


# -- Page layouts ------------------------------------------------------------

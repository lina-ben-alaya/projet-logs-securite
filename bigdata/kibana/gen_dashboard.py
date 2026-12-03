"""
Génère kibana/dashboard-soc.ndjson : visualisations Lens + tableau de bord
"SOC — Sécurité du laboratoire" (Kibana 8.15).

Import :  Stack Management > Objets enregistrés > Importer
     ou   curl -X POST "http://localhost:5601/api/saved_objects/_import?overwrite=true" \
               -H "kbn-xsrf: true" -F file=@kibana/dashboard-soc.ndjson
"""
import json
import os

EV, AL = "security-events", "security-alerts"   # id des vues de données
COUNT = {"label": "Nombre d'enregistrements", "dataType": "number", "operationType": "count",
         "isBucketed": False, "scale": "ratio", "sourceField": "___records___",
         "params": {"emptyAsNull": True}}


def terms(field, size=10, number=False, label=None):
    return {"label": label or field, "dataType": "number" if number else "string",
            "operationType": "terms", "scale": "ordinal", "sourceField": field, "isBucketed": True,
            "params": {"size": size, "orderBy": {"type": "column", "columnId": "count"},
                       "orderDirection": "desc", "otherBucket": False, "missingBucket": False,
                       "parentFormat": {"id": "terms"}, "include": [], "exclude": [],
                       "includeIsRegex": False, "excludeIsRegex": False}}


def date_hist(field):
    return {"label": field, "dataType": "date", "operationType": "date_histogram",
            "sourceField": field, "isBucketed": True, "scale": "interval",
            "params": {"interval": "auto", "includeEmptyRows": True, "dropPartials": False}}


def lens(vid, title, vis_type, columns, visualization, dv=EV, query=""):
    return {
        "type": "lens", "id": vid,
        "attributes": {
            "title": title, "description": "", "visualizationType": vis_type,
            "state": {
                "datasourceStates": {"formBased": {"layers": {"layer1": {
                    "columns": columns, "columnOrder": list(columns.keys()), "incompleteColumns": {}}}}},
                "visualization": visualization,
                "query": {"query": query, "language": "kuery"},
                "filters": [], "internalReferences": [], "adHocDataViews": {},
            },
        },
        "references": [{"type": "index-pattern", "id": dv, "name": "indexpattern-datasource-layer-layer1"}],
    }


def xy(series, x, split=None, legend=True):
    layer = {"layerId": "layer1", "accessors": ["count"], "position": "top", "seriesType": series,
             "showGridlines": False, "layerType": "data", "xAccessor": x}
    if split:
        layer["splitAccessor"] = split
    return {"legend": {"isVisible": legend, "position": "right"}, "valueLabels": "hide",
            "preferredSeriesType": series, "layers": [layer]}


def metric():
    return {"layerId": "layer1", "layerType": "data", "metricAccessor": "count"}


ECHECS = 'type_evenement : ("auth_failed" or "ssh_failed")'
objs = [
    lens("soc-v-total", "Événements collectés", "lnsMetric", {"count": COUNT}, metric()),
    lens("soc-v-echecs", "Échecs d'authentification", "lnsMetric", {"count": COUNT}, metric(), query=ECHECS),
    lens("soc-v-lock", "Comptes verrouillés", "lnsMetric", {"count": COUNT}, metric(),
         query='type_evenement : "account_lockout"'),
    lens("soc-v-nbalertes", "Alertes générées", "lnsMetric", {"count": COUNT}, metric(), dv=AL),
    lens("soc-v-volume", "Volume d'événements par machine", "lnsXY",
         {"host": terms("host", 5, label="Machine"), "date": date_hist("event_time"), "count": COUNT},
         xy("bar_stacked", "date", "host")),
    lens("soc-v-source", "Répartition par source", "lnsPie",
         {"source": terms("source", 10, label="Source"), "count": COUNT},
         {"shape": "donut", "layers": [{"layerId": "layer1", "primaryGroups": ["source"],
                                        "metrics": ["count"], "numberDisplay": "percent",
                                        "categoryDisplay": "default", "legendDisplay": "default",
                                        "nestedLegend": False, "layerType": "data"}]}),
    lens("soc-v-echecs-compte", "Échecs d'authentification par compte", "lnsXY",
         {"sys": terms("systeme", 3, label="Système"),
          "user": terms("utilisateur", 10, label="Compte"), "count": COUNT},
         xy("bar_horizontal_stacked", "user", "sys"), query=ECHECS),
    lens("soc-v-topip", "Top IP en échec d'authentification", "lnsDatatable",
         {"ip": terms("adresse_ip", 10, label="Adresse IP"), "count": COUNT},
         {"layerId": "layer1", "layerType": "data", "columns": [{"columnId": "ip"}, {"columnId": "count"}]},
         query=ECHECS),
    lens("soc-v-http", "Codes HTTP (WEB01)", "lnsXY",
         {"code": terms("http_status", 10, number=True, label="Code HTTP"), "count": COUNT},
         xy("bar", "code", legend=False), query='categorie : "web"'),
    lens("soc-v-alertes-regle", "Alertes par règle", "lnsXY",
         {"sev": terms("severite", 4, label="Sévérité"),
          "regle": terms("regle", 10, label="Règle"), "count": COUNT},
         xy("bar_horizontal_stacked", "regle", "sev"), dv=AL),
    lens("soc-v-types", "Événements par type", "lnsXY",
         {"cat": terms("categorie", 4, label="Catégorie"),
          "type": terms("type_evenement", 12, label="Type d'événement"), "count": COUNT},
         xy("bar_horizontal_stacked", "type", "cat")),
    {   # Liste des alertes (recherche enregistrée)
        "type": "search", "id": "soc-s-alertes",
        "attributes": {
            "title": "Liste des alertes (SOC)", "description": "",
            "columns": ["regle", "cle", "nb_evenements", "severite", "details"],
            "sort": [["alert_time", "desc"]], "grid": {}, "hideChart": True, "isTextBasedQuery": False,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({
                "query": {"query": "", "language": "kuery"}, "filter": [],
                "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})},
        },
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                        "type": "index-pattern", "id": AL}],
    },
]

# ---------------------------------------------------------------- disposition
# grille Kibana : 48 colonnes de large
layout = [  # (id, type, x, y, w, h)
    ("soc-v-total", "lens", 0, 0, 12, 7),
    ("soc-v-echecs", "lens", 12, 0, 12, 7),
    ("soc-v-lock", "lens", 24, 0, 12, 7),
    ("soc-v-nbalertes", "lens", 36, 0, 12, 7),
    ("soc-v-volume", "lens", 0, 7, 48, 13),
    ("soc-v-source", "lens", 0, 20, 16, 14),
    ("soc-v-echecs-compte", "lens", 16, 20, 16, 14),
    ("soc-v-topip", "lens", 32, 20, 16, 14),
    ("soc-v-http", "lens", 0, 34, 16, 13),
    ("soc-v-alertes-regle", "lens", 16, 34, 16, 13),
    ("soc-v-types", "lens", 32, 34, 16, 13),
    ("soc-s-alertes", "search", 0, 47, 48, 14),
]
panels, refs = [], []
for i, (oid, typ, x, y, w, h) in enumerate(layout, 1):
    pid = f"p{i}"
    panels.append({"type": typ, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                   "panelIndex": pid, "embeddableConfig": {"enhancements": {}},
                   "panelRefName": f"panel_{pid}"})
    refs.append({"name": f"{pid}:panel_{pid}", "type": typ, "id": oid})

controls = {}
for order, (cid, field, titre) in enumerate([("c1", "host", "Machine"), ("c2", "severite", "Sévérité"),
                                             ("c3", "type_evenement", "Type d'événement")]):
    controls[cid] = {"order": order, "width": "medium", "grow": True, "type": "optionsListControl",
                     "explicitInput": {"id": cid, "fieldName": field, "title": titre,
                                       "dataViewId": EV,
                                       "selectedOptions": [], "enhancements": {}}}
    refs.append({"name": f"controlGroup_{cid}:optionsListDataView", "type": "index-pattern", "id": EV})

objs.append({
    "type": "dashboard", "id": "soc-dashboard",
    "attributes": {
        "title": "SOC — Sécurité du laboratoire",
        "description": "Collecte et analyse des logs de sécurité WEB01 + DC01 (projet Big Data)",
        "timeRestore": True, "timeFrom": "now-7d", "timeTo": "now",
        "refreshInterval": {"pause": False, "value": 10000},
        "panelsJSON": json.dumps(panels),
        "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                   "syncTooltips": False, "hidePanelTitles": False}),
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({
            "query": {"query": "", "language": "kuery"}, "filter": []})},
        "controlGroupInput": {
            "controlStyle": "oneLine", "chainingSystem": "HIERARCHICAL", "showApplySelections": False,
            "ignoreParentSettingsJSON": json.dumps({"ignoreFilters": False, "ignoreQuery": False,
                                                    "ignoreTimerange": False, "ignoreValidations": False}),
            "panelsJSON": json.dumps(controls),
        },
    },
    "references": refs,
})

# Versions de format attendues par Kibana 8.15 (sinon il rejoue toutes les
# anciennes migrations 7.x et l'import échoue)
VERSIONS = {"lens": "8.9.0", "search": "10.4.0", "dashboard": "10.2.0"}
for o in objs:
    o["coreMigrationVersion"] = "8.8.0"
    o["typeMigrationVersion"] = VERSIONS[o["type"]]

out = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard-soc.ndjson")
with open(out, "w", encoding="utf-8") as f:
    for o in objs:
        f.write(json.dumps(o, ensure_ascii=False) + "\n")
print(f"{len(objs)} objets écrits dans {out}")

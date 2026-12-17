"""Credit lines for the data GLHE shows. One place, used by CLAY (written to
each lake's ``ATTRIBUTION.txt``) and LIME (one line on the page).

Licence summaries come from the providers' pages (December 2026); see
``docs/source/rebuild_localdata.md``. Not legal advice.
"""

CREDITS = [
    "ERA5-Land: Generated using or contains modified Copernicus Climate Change "
    "Service information (CC-BY 4.0). DOI 10.24381/cds.68d2bb30.",
    "CRU TS 4.07: Climatic Research Unit (University of East Anglia) and Met "
    "Office; Open Government Licence v3.",
    "HydroLAKES: Messager et al. (2016), Nature Communications 7: 13603; "
    "CC BY 4.0.",
    "NWM: NOAA National Water Model Retrospective 3.0 (NOAA Office of Water "
    "Prediction).",
    "DAHITI: DGFI-TUM (non-commercial use). GloFAS: Copernicus Emergency "
    "Management Service. GLEAM: gleam.eu.",
]

BASEMAP = "(c) OpenStreetMap contributors, (c) CARTO"

# One line for the LIME page.
PAGE_LINE = (
    "Data: ERA5-Land (Copernicus Climate Change Service, CC-BY 4.0), CRU TS "
    "4.07 (OGL v3), HydroLAKES (CC BY 4.0), NWM (NOAA), DAHITI, GloFAS, GLEAM "
    "where used. Basemap: " + BASEMAP + ". Credit lines and licences: "
    "ATTRIBUTION.txt in each lake's output folder."
)


def attribution_text() -> str:
    lines = ["Data sources and credit lines for this lake's results", ""]
    lines += ["- " + c for c in CREDITS]
    lines += ["", "Basemap in the LIME app: " + BASEMAP, ""]
    return "\n".join(lines)

# Rebuilding LocalData

GLHE does not serve or distribute its input data. Everything CLAY reads is built from the original sources and placed in `GLHE/CLAY/LocalData/` (on the deployed server, `~/glhe-data/LocalData`). This page is the recipe: where each input comes from, its licence and credit line, roughly how big it is, and the command that converts and places it.

GLHE is a research prototype and has not been validated. Licence statements below were collected from the data providers' pages in December 2026 and are a summary, not legal advice. Anything marked **unconfirmed** was not read from a primary source: check it before redistributing anything.

Products are registered in `GLHE/CLAY/config/data_products.json`. A product whose data or credentials are missing is logged and skipped; CLAY still runs with the rest.

| Input | Where it ends up | Approx. size | Needed for |
|---|---|---|---|
| HydroLAKES polygons | `LocalData/HydroLAKES_polys_v10.parquet` | 0.9 GB | everything (lake outline, search) |
| Lake tiles (optional) | `HydroLAKES_polys_v10.pmtiles` | 0.9 GB | the LIME globe |
| ERA5-Land monthly means | `LocalData/zarr/ERA5.zarr` | 13 GB | ERA5-Land (precipitation, evaporation, runoff) |
| CRU TS 4.07 | `LocalData/zarr/CRUTS.zarr` | 0.4 GB | CRU TS (precipitation, PET) |
| GLEAM | `LocalData/GLEAM/` | varies | GLEAM (evaporation), optional |
| NWM, DAHITI, GloFAS | read live from their services | none | runoff / water level / discharge, optional |

The converters live in `GLHE/CLAY/data_access/aws_zarr_templates/`. Despite the folder name, no AWS is needed: they write local files.

## HydroLAKES

- Source: https://www.hydrosheds.org/products/hydrolakes (version 1.0, `HydroLAKES_polys_v10` shapefile, about 1.4 million lakes).
- Licence: CC BY 4.0. Credit: Messager, M.L., Lehner, B., Grill, G., Nedeva, I., Schmitt, O. (2016): Estimating the volume and age of water stored in global lakes using a geo-statistical approach. Nature Communications 7: 13603. https://hydrosheds.org/products/hydrolakes
- Obtain: download the polygons shapefile from the HydroSHEDS site (free, needs a short form).
- Convert (streams the shapefile in chunks, low memory):

```bash
python -m GLHE.CLAY.data_access.aws_zarr_templates.hydrolakes_to_parquet \
    HydroLAKES_polys_v10.shp GLHE/CLAY/LocalData/HydroLAKES_polys_v10.parquet
```

- Lake tiles for the globe (optional, about 30 minutes, about 3 GB scratch disk; needs `tippecanoe`, see the script's docstring). It reads the parquet file above:

```bash
conda create -n glhe-tiles -c conda-forge tippecanoe geopandas pyogrio pyarrow
conda run -n glhe-tiles python GLHE/CLAY/data_access/aws_zarr_templates/hydrolakes_to_pmtiles.py ~/glhe-tiles
```

Set `GLHE_LAKE_TILES_URL` to where the file is served (see `deploy/README.md`).

## ERA5-Land monthly means

- Source: Copernicus Climate Data Store, dataset `reanalysis-era5-land-monthly-means`, product type `monthly_averaged_reanalysis`, variables `total_precipitation`, `total_evaporation`, `runoff`, years 1950 to present. https://cds.climate.copernicus.eu/datasets/reanalysis-era5-land-monthly-means
- Version/DOI: 10.24381/cds.68d2bb30
- Licence: the CDS page lists CC-BY 4.0 (ECMWF moved ERA5 to CC-BY-4.0 in July 2025). The CDS licence PDF itself was not read, so treat the redistribution terms as **unconfirmed**. Required credit: "Generated using or contains modified Copernicus Climate Change Service information", plus the DOI. Muñoz Sabater, J. (2019): ERA5-Land monthly averaged data from 1950 to present. Copernicus Climate Change Service (C3S) Climate Data Store (CDS). DOI: 10.24381/cds.68d2bb30
- Obtain: make a free CDS account, accept the dataset's licence on its page, put your token in `~/.cdsapirc` (`url: https://cds.climate.copernicus.eu/api` and `key: <token>`; no `UID:` prefix), and `pip install --upgrade cdsapi`. The legacy CDS was shut down on 26 September 2024. Request the variables above for all years (CDS splits large requests; ask per year or per few years if it refuses), as NetCDF. Size: about 13 GB once converted.
- Convert (rechunks to time 10, lat 100, lon 100, Blosc/zstd):

```bash
python GLHE/CLAY/data_access/aws_zarr_templates/netcdf_to_zarr.py \
    --input "/data/ERA5_*.nc" --output GLHE/CLAY/LocalData/zarr/ERA5.zarr
```

CLAY also has an API path (`ERA5_Land.py`) that requests the same product per lake when the zarr is absent; it needs `~/.cdsapirc` and is slow.

**Known error, September 2022 to February 2024.** ECMWF published the ERA5-Land monthly averaged data for these 18 months incorrectly for all accumulated variables (precipitation, evaporation, runoff). ECMWF states these data "will not be replaced" on the CDS or in MARS, so a fresh download is still wrong. The data are right again from March 2024. The workaround from ECMWF is to derive these months from the "monthly averaged reanalysis by hour of day" product (`product_type` `monthly_averaged_reanalysis_by_hour_of_day`) at 00:00, which holds the same quantity correctly. Details: https://confluence.ecmwf.int/display/CKB/ERA5-Land%3A+data+documentation and https://forum.ecmwf.int/t/issue-affecting-era5-land-monthly-averaged-reanalysis-for-the-period-september-2022-to-february-2024/2370 . One ECMWF reply put the start in August 2022, so treat August 2022 as suspect too. GLHE does not yet repair these months: until you do, treat ERA5-Land values in that window as wrong. (There is no file flag for the problem; the check is to compare against the by-hour-of-day product.)

## CRU TS 4.07

- Source: Climatic Research Unit (University of East Anglia) / CEDA, https://catalogue.ceda.ac.uk/uuid/5fda109ab71947b6b7724077bf7eb753 (also https://crudata.uea.ac.uk/cru/data/hrg/cru_ts_4.07/). Variables used: `pre` (precipitation) and `pet` (potential evapotranspiration), Jan 1901 to Dec 2022.
- Licence: Open Government Licence v3 (no share-alike; the share-alike wording belongs to 4.10). Credit: use the citation on the CEDA record; the UEA page suggests "Climatic Research Unit (University of East Anglia) and Met Office". The exact citation string was not retrieved, so copy it from the CEDA page (**unconfirmed**).
- Obtain: download the global `cru_ts4.07.*.pre.dat.nc` and `*.pet.dat.nc` files (gzipped NetCDF) from CEDA (free CEDA account) or the CRU page, and gunzip them.
- Convert:

```bash
python GLHE/CLAY/data_access/aws_zarr_templates/netcdf_to_zarr.py \
    --input "/data/cru_ts4.07.*.dat.nc" --output GLHE/CLAY/LocalData/zarr/CRUTS.zarr
```

Merge `pre` and `pet` into one store (open both with xarray, `xr.merge`, and give the merged file to the converter) so the store holds variables named `pre` and `pet`, which is what the `CRUTS` entry in `data_products.json` expects. About 0.4 GB.

## NWM (runoff)

- Source: NOAA National Water Model Retrospective 3.0 on the AWS Open Data registry, `s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/lakeout.zarr`, read anonymously. Covers the contiguous US only; other lakes skip this product.
- Licence: NOAA data are public. The specific credit wording was not checked (**unconfirmed**); credit NOAA Office of Water Prediction.
- Nothing to download or convert.

## DAHITI (water level, optional)

- Source: https://dahiti.dgfi.tum.de/en/ (DGFI-TUM). Free account; set `DAHITI_API_KEY` (v2) or `DAHITI_USERNAME` and `DAHITI_PASSWORD` (v1). Without credentials the product is skipped.
- Licence: for non-commercial use; read the terms on the DAHITI site and cite the DAHITI papers it asks for. Do not redistribute the series.

## GloFAS (river discharge, optional)

- Source: Copernicus Emergency Management Service GloFAS v4 reanalysis (`cems-glofas-reanalysis`). CEMS data moved to the separate Early Warning Data Store (EWDS), which needs its own account and key; the old CDS endpoint no longer serves it. The current code uses the CDS client, so this product may fail until it is updated. Needs `cfgrib`.
- Licence and credit line: **unconfirmed** (not read).

## GLEAM (evaporation, optional)

- Source: https://www.gleam.eu (free registration, SFTP access).
- Licence: the site says the data are freely available and that commercial use needs approval. No licence is named and redistribution is not addressed (**unconfirmed**; ask info@gleam.eu). Keep GLEAM files in `LocalData/GLEAM/` only, never in a folder you serve.
- Obtain: download the `Ew_*` or `Ea_*` NetCDF files and place them in `GLHE/CLAY/LocalData/GLEAM/`.

## Checking the result

```bash
python -c "import xarray as xr; print(xr.open_zarr('GLHE/CLAY/LocalData/zarr/ERA5.zarr'))"
python -c "import xarray as xr; print(xr.open_zarr('GLHE/CLAY/LocalData/zarr/CRUTS.zarr'))"
```

Then run a small lake (see `example_small_lake.py`) and check the output folder's `ATTRIBUTION.txt`, which lists the credit lines for the data that went into that lake's results.

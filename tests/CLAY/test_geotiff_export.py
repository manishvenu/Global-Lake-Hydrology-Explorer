"""The gridded GeoTIFFs CLAY exports (and LIME draws on the globe) are
georeferenced: every pixel centre is a grid coordinate, north is up, the
pixel size is the grid spacing and longitudes are -180..180 (all offline)."""

import zipfile

import numpy as np
import pandas as pd
import pytest
import rasterio
import xarray as xr

import GLHE.CLAY.globals
from GLHE.CLAY import combined_data_functions
from GLHE.CLAY.helpers import MVSeries


@pytest.fixture(autouse=True)
def isolate_output(tmp_path, monkeypatch):
    """CLAY writes the tifs to .temp/ in the working folder, then zips them."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".temp").mkdir()
    directories = GLHE.CLAY.globals.config["DIRECTORIES"]
    monkeypatch.setitem(directories, "OUTPUT_DIRECTORY", str(tmp_path))
    monkeypatch.setitem(GLHE.CLAY.globals.config, "LAKE_NAME", "TestLake")


def grid(lat, lon):
    """Two months of a grid in which every cell has a different value."""
    lat, lon = np.asarray(lat, float), np.asarray(lon, float)
    shape = (2, lat.size, lon.size)
    values = np.arange(np.prod(shape), dtype="float32").reshape(shape)
    time = pd.date_range("2000-01-01", periods=2, freq="MS")
    return xr.DataArray(
        values,
        dims=("time", "lat", "lon"),
        coords={"time": time, "lat": lat, "lon": lon},
    )


def export(da, tmp_path):
    """Export da's first month as CLAY does; read it back as (values, transform)."""
    mvs = MVSeries(pd.Series(dtype=float), None, "p", "Test", "precip", da)
    combined_data_functions.present_mv_series_as_geospatial_at_date_time(
        pd.Timestamp("2000-01-01"), mvs
    )
    (zip_path,) = tmp_path.glob("*.zip")
    with zipfile.ZipFile(zip_path) as zf:
        (member,) = zf.namelist()
        zf.extract(member, tmp_path)
    with rasterio.open(tmp_path / member) as src:
        return src.read(1), src.transform


@pytest.mark.parametrize(
    "lat, lon, res, west, north",
    [
        # ERA5-Land: latitude descending, longitudes -180..180
        (
            np.linspace(41.8, 40.6, 13),
            np.linspace(-113.2, -112, 13),
            0.1,
            -113.25,
            41.85,
        ),
        # CRU TS: latitude ascending; here also with ERA5's 0..360 longitudes
        (
            np.linspace(40.25, 42.25, 5),
            np.linspace(246.75, 248.25, 4),
            0.5,
            -113.5,
            42.5,
        ),
        # a 0..360 subset across Greenwich, in the order the subset returns it
        ([51.6, 51.5, 51.4], [0, 0.1, 0.2, 359.8, 359.9], 0.1, -0.25, 51.65),
        # a -180..180 subset across the antimeridian stays contiguous (179..181)
        ([-17.25, -16.75], [-179.75, -179.25, 179.25, 179.75], 0.5, 179, -16.5),
    ],
)
def test_geotiff_pixels_sit_on_the_grid_cells(tmp_path, lat, lon, res, west, north):
    first = grid(lat, lon).isel(time=0)
    data, t = export(grid(lat, lon), tmp_path)

    assert t.e < 0  # north-up: row 0 is the northern row
    assert (t.a, -t.e) == (pytest.approx(res), pytest.approx(res))
    assert (t.c, t.f) == (pytest.approx(west), pytest.approx(north))
    assert data.shape == first.shape
    for r in range(data.shape[0]):
        for c in range(data.shape[1]):
            x, y = t.c + (c + 0.5) * t.a, t.f + (r + 0.5) * t.e  # pixel centre
            # the one grid cell centred there (longitudes compared modulo 360)
            dlon = (first.lon.values - x + 180) % 360 - 180
            (i,) = np.flatnonzero(np.abs(first.lat.values - y) < 1e-6)
            (j,) = np.flatnonzero(np.abs(dlon) < 1e-6)
            assert data[r, c] == first.values[i, j]  # not flipped or shifted

"""Gridded data is averaged over the lake polygon, each cell weighted by the lake
area inside it, not over the padded bounding box (review item 4, bug B3)."""

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from shapely.geometry import box

from GLHE.CLAY import lake_extraction, xarray_helpers

TIMES = pd.date_range("2000-01-01", periods=3, freq="MS")


def value(lat, lon):
    """The synthetic field: different in every cell."""
    return 1000 * lat + lon


def grid(lons, lats):
    """A grid with value(lat, lon) of each cell centre, the same every month."""
    lon2d, lat2d = np.meshgrid(lons, lats)
    data = np.repeat(value(lat2d, lon2d)[None], len(TIMES), axis=0)
    ds = xr.Dataset(
        {"precip": (("time", "lat", "lon"), data, {"units": "mm/month"})},
        coords={"time": TIMES, "lat": lats, "lon": lons},
    )
    ds.attrs["product_name"] = "Test"
    return ds


def average(ds, lake):
    """subset_box, then the polygon average, as the products do."""
    subset = lake_extraction.subset_box(ds, lake, 1)
    (series,) = xarray_helpers.spatially_average_xarray_dataset_and_convert(
        subset, lake, "precip"
    )
    return series


def west():
    """1-degree cells centred on the half degree, western US, [-180,180]."""
    return grid(np.arange(-119.5, -110), np.arange(30.5, 40))


def test_lake_smaller_than_a_cell_gets_that_cell():
    lake = box(-115.9, 35.1, -115.6, 35.3)  # inside the cell centred -115.5, 35.5
    series = average(west(), lake)
    assert series.dataset.to_numpy() == pytest.approx([value(35.5, -115.5)] * 3)
    assert series.spatial_average["cells"] == 1
    assert series.spatial_average["lake_fraction"] == pytest.approx(1)


def test_cells_weighted_by_lake_area_inside_them():
    # all of the cell centred -115.5 and half of the one centred -114.5
    lake = box(-116.0, 35.0, -114.5, 36.0)
    series = average(west(), lake)
    expected = (value(35.5, -115.5) + 0.5 * value(35.5, -114.5)) / 1.5
    assert series.dataset.iloc[0] == pytest.approx(expected)
    assert series.spatial_average["cells"] == 2
    assert series.spatial_average["lake_fraction"] == pytest.approx(1)
    # the plain mean over the subset box (what CLAY did before) is off
    box_mean = float(lake_extraction.subset_box(west(), lake, 1).precip[0].mean())
    assert abs(box_mean - expected) > 0.1


def test_weights_scale_with_cos_latitude():
    lake = box(-116.0, 60.0, -115.0, 62.0)  # two whole cells, one above the other
    series = average(grid(np.arange(-119.5, -110), np.arange(55.5, 65)), lake)
    w1, w2 = np.cos(np.radians(60.5)), np.cos(np.radians(61.5))
    expected = (w1 * value(60.5, -115.5) + w2 * value(61.5, -115.5)) / (w1 + w2)
    assert series.dataset.iloc[0] == pytest.approx(expected)


def test_cells_without_data_are_skipped_and_weights_renormalised():
    lake = box(-116.0, 35.0, -114.5, 36.0)
    ds = west()
    ds["precip"].loc[dict(lat=35.5, lon=-114.5)] = np.nan  # e.g. sea in ERA5-Land
    series = average(ds, lake)
    assert series.dataset.iloc[0] == pytest.approx(value(35.5, -115.5))
    assert series.spatial_average["cells"] == 1
    assert series.spatial_average["lake_fraction"] == pytest.approx(1 / 1.5, rel=1e-3)


@pytest.mark.parametrize(
    "lake, expected",
    [
        # western lake: one whole cell and half of the next
        (
            box(-116.0, 10.0, -114.5, 11.0),
            (value(10.5, 244.5) + 0.5 * value(10.5, 245.5)) / 1.5,
        ),
        # a lake across 0 degrees, half in each cell
        (box(-0.5, 10.0, 0.5, 11.0), (value(10.5, 359.5) + value(10.5, 0.5)) / 2),
        # eastern lake smaller than a cell
        (box(30.2, 12.1, 30.4, 12.3), value(12.5, 30.5)),
    ],
)
def test_both_longitude_conventions_give_the_same_answer(lake, expected):
    """ERA5-Land is [0,360] with descending latitude; other grids are [-180,180]."""
    lats = np.arange(19.5, 0, -1)  # descending, like ERA5-Land
    grid_360 = grid(np.arange(0.5, 360), lats)  # value() uses the [0,360] longitude
    grid_180 = grid_360.assign_coords(lon=(grid_360.lon + 180) % 360 - 180)
    grid_180 = grid_180.sortby("lon")
    assert average(grid_360, lake).dataset.iloc[0] == pytest.approx(expected)
    assert average(grid_180, lake).dataset.iloc[0] == pytest.approx(expected)


def test_lake_in_a_cell_that_straddles_180_degrees():
    # 0.5-degree [0,360] grid with a cell centred on 180 (179.75 to 180.25)
    ds = grid(np.arange(0, 360, 0.5), np.arange(-9.75, -5, 0.5))
    series = average(ds, box(179.8, -7.9, 179.9, -7.7))
    assert series.dataset.iloc[0] == pytest.approx(value(-7.75, 180.0))
    assert series.spatial_average["cells"] == 1


def test_lake_outside_the_grid_raises():
    with pytest.raises(ValueError, match="does not overlap"):
        lake_extraction.subset_box(west(), box(10, 10, 11, 11), 1)

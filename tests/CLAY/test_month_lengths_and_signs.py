"""Unit conversion uses each month's real length, not pint's 30.4375-day
month, and ERA5 evaporation is negated (E = -e) rather than abs() (offline,
synthetic data)."""

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from GLHE.CLAY import ureg, xarray_helpers


def monthly(values, units, start="2000-01-01", time_name="time"):
    """A one-cell dataset with one variable 'v', one value per month."""
    time = pd.date_range(start, periods=len(values), freq="MS")
    data = np.asarray(values, dtype=float).reshape(-1, 1, 1)
    return xr.Dataset(
        {"v": ((time_name, "lat", "lon"), data, {"units": units})},
        coords={time_name: time, "lat": [40.0], "lon": [-112.0]},
        attrs={"product_name": "Test"},
    )


def values(ds, var="v"):
    return ds[var].values.ravel()


def test_per_day_rate_uses_real_days_in_month():
    ds = monthly([1.0, 1.0, 1.0], "mm/day")  # Jan, Feb, Mar 2000 (leap year)
    ds = xarray_helpers.convert_xarray_dataset_units(ds, "mm/month", "v")
    assert values(ds) == pytest.approx([31.0, 29.0, 31.0])
    assert ureg.parse_units(ds["v"].attrs["units"]) == ureg.parse_units("mm/month")


def test_era5_valid_time_in_metres_per_day():
    ds = monthly([0.001, 0.001], "m/day", start="2001-01-01", time_name="valid_time")
    ds = xarray_helpers.convert_xarray_dataset_units(ds, "mm/month", "v")
    assert values(ds) == pytest.approx([31.0, 28.0])


def test_monthly_totals_are_not_rescaled():
    ds = monthly([0.05, 0.05], "m/month", start="2000-02-01")
    ds = xarray_helpers.convert_xarray_dataset_units(ds, "mm/month", "v")
    assert values(ds) == pytest.approx([50.0, 50.0])


def test_nwm_hourly_flow_to_monthly_volume():
    """1 m3/s all the time is 86400 m3 per day, whatever the month."""
    time = pd.date_range("2001-01-01", "2001-02-28 23:00", freq="h")
    ds = xr.Dataset(
        {"inflow": ("time", np.ones(len(time)))},
        coords={"time": time, "lat": 40.0, "lon": -105.0},
        attrs={"product_name": "NWM"},
    )
    ds = xarray_helpers.group_xarray_dataset_by_month(ds)
    ds = xarray_helpers.rename_xarray_units(ds, "m3/s", "inflow")
    ds = xarray_helpers.convert_xarray_dataset_units(ds, "m3/month", "inflow")
    assert values(ds, "inflow") == pytest.approx([31 * 86400, 28 * 86400])


def test_era5_evaporation_sign_keeps_condensation_negative():
    """ERA5 e < 0 is evaporation, e > 0 condensation: E = -e, not abs(e)."""
    ds = monthly([-2.0, 0.5], "mm/month")
    ds = xarray_helpers.flip_sign_of_xarray_dataset_variables(ds, "v")
    assert values(ds) == pytest.approx([2.0, -0.5])
    assert ds["v"].attrs["units"] == "mm/month"

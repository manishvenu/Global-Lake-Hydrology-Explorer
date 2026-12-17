import logging

import xarray as xr
import pint_xarray
from shapely.geometry import Polygon
from GLHE.CLAY import lake_extraction
from GLHE.CLAY.globals import SLC_MAPPING
from GLHE.CLAY.helpers import MVSeries
from . import ureg

logger = logging.getLogger(__name__)


def flip_sign_of_xarray_dataset_variables(
    dataset: xr.Dataset, *vars: str
) -> xr.Dataset:
    """
    Returns the variables with their sign flipped (x -> -x), for fluxes whose
    sign convention is the opposite of GLHE's.

    ERA5 and ERA5-Land evaporation ``e`` is negative when water leaves the
    surface (evaporation) and positive when it is deposited (condensation,
    dew, frost). GLHE reports evaporation as positive, so E = -e. Condensation
    is kept, as negative evaporation, not clipped at 0: it is water the surface
    gains, so P - E stays a true balance. (Taking abs() would count it as
    evaporation.)
    Parameters
    ----------
    dataset: xr.Dataset
        the dataset in question
    vars: str
        the names of the variables to flip
    Returns
    -------
    xr.Dataset
        the dataset with those variables negated
    """
    for variable_name in vars:
        logger.info(
            "Flipping the sign of {} {} (E = -e)".format(
                dataset.attrs["product_name"], variable_name
            )
        )
        dataset[variable_name].values = -dataset[variable_name].values
    return dataset


def convert_xarray_dataset_to_mvseries(
    dataset: xr.Dataset, *vars: str
) -> list[MVSeries]:
    """Convert Xarray Dataset

    Parameters
    ----------
    dataset : xr.Dataset
        The daily xarray dataset to group
    vars: str
        The variable names to average over
    Returns
    -------
    tuple of MVSeries
        MVSeries with time & variables
    """
    logger.info(
        "Converted the dataset {} to MVSeries".format(dataset.attrs["product_name"])
    )
    series_list = []
    for var in vars:
        pandas_dataset = dataset.get(var).to_series()
        metadata_series = MVSeries(
            pandas_dataset,
            ureg.parse_expression(dataset.variables[var].attrs["units"]).units,
            SLC_MAPPING.get(var),
            dataset.attrs["product_name"],
            var,
            dataset[var],
        )
        series_list.append(metadata_series)
    return series_list


def spatially_average_xarray_dataset_and_convert(
    dataset: xr.Dataset, polygon: Polygon, *vars: str
) -> tuple[MVSeries]:
    """Spatially average xarray data over the lake polygon, one value per time step

    Each grid cell is weighted by the area of the lake inside it
    (lake_extraction.cell_overlap_weights): cells outside the lake count for
    nothing, shore cells for their share, and a lake smaller than one cell gets
    the cell(s) it overlaps. Cells without data (NaN, e.g. sea in ERA5-Land) are
    skipped and the other weights renormalised. Each MVSeries' spatial_average
    records how many cells were used and the share of the lake's area they cover.

    Parameters
    ----------
    dataset : xr.Dataset
        The gridded dataset, subset around the lake
    polygon : Polygon
        The lake polygon
    vars: str
        The variable names to average over
    Returns
    -------
    tuple of MVSeries
        MVSeries with time & variables
    """
    lat_name = "lat"
    lon_name = "lon"
    weights = lake_extraction.cell_overlap_weights(dataset, polygon)
    lake_area = weights.attrs["lake_area_km2"]
    series_list = []
    for var in vars:
        data = dataset[var].compute()
        pandas_dataset = data.weighted(weights).mean(dim=[lat_name, lon_name])
        pandas_dataset = pandas_dataset.to_series()
        other_dims = [d for d in data.dims if d not in (lat_name, lon_name)]
        has_data = data.notnull().any(other_dims) if other_dims else data.notnull()
        used = weights.where(has_data, 0)
        spatial_average = {
            "cells": int((used > 0).sum()),
            "lake_fraction": round(float(used.sum()) / lake_area, 4),
        }
        logger.log(
            logging.INFO if spatial_average["cells"] else logging.WARNING,
            "Averaged {} {} over the lake: {} cells with data, {:.1%} of it".format(
                dataset.attrs["product_name"],
                var,
                spatial_average["cells"],
                spatial_average["lake_fraction"],
            ),
        )
        metadata_series = MVSeries(
            pandas_dataset,
            ureg.parse_expression(dataset.variables[var].attrs["units"]).units,
            SLC_MAPPING.get(var),
            dataset.attrs["product_name"],
            var,
            dataset[var],
        )
        metadata_series.spatial_average = spatial_average
        series_list.append(metadata_series)
    return tuple(series_list)


def fix_lat_long_names_in_xarray_dataset(dataset: xr.Dataset) -> xr.Dataset:
    """
    This function fixes the lat/lon names in the dataset, written by ChatGPT
    Parameters
    ----------
    dataset
        the dataset in question
    Returns
    -------
    dataset
        the dataset with the fixed lat/lon names
    """
    coord_names = list(dataset.coords.keys())

    # Common variations of latitude and longitude names
    lat_variations = ["lat", "latitude"]
    lon_variations = ["lon", "longitude"]

    # Find latitude variable name
    lat_name = next((var for var in coord_names if var in lat_variations), None)

    # Find longitude variable name
    lon_name = next((var for var in coord_names if var in lon_variations), None)

    # Check if latitude and longitude variable names are found
    if lat_name is None or lon_name is None:
        print("Latitude or longitude variable name not found.")
    if lat_name != "lat" or lon_name != "lon":
        dataset = dataset.rename({lat_name: "lat", lon_name: "lon"})
    logger.info(
        "Renamed the dataset {} to lat, long standard names".format(
            dataset.attrs["product_name"]
        )
    )

    return dataset


def rename_xarray_units(
    dataset: xr.Dataset, new_unit: str, *variables: str
) -> xr.Dataset:
    """
    This function renames the units of the dataset, specifically for the pint converter. DONT USE THIS UNLESS YOU REALLY REALLY NEED TO.
    """

    logger.warn("Dont use this unless you understand the function!!")
    for var in variables:
        dataset[var].attrs["units"] = new_unit
    return dataset


def group_xarray_dataset_by_month(dataset: xr.Dataset) -> xr.Dataset:
    """Groups a rate series (e.g. NWM's hourly m3/s) to monthly MEAN rates.

    Rates must be averaged, not summed: summing hourly m3/s and then converting
    "m3/s" to m3/month overstated NWM volumes by the number of steps per month
    (about 730x for hourly data).

    Parameters
    ----------
    dataset : xr.Dataset
        The sub-monthly xarray dataset of rates to group
    Returns
    -------
    xarray Dataset
        monthly mean rates, indexed by month end
    """
    logger.info(
        "Grouped the dataset {} to monthly values".format(dataset.attrs["product_name"])
    )

    return dataset.resample(time="ME").mean()


def label_xarray_dataset_with_product_name(
    dataset: xr.Dataset, name: str
) -> xr.Dataset:
    """Adds a label to the dataset describing the product called product_name,
    accessed by dataset.attrs["name"]"""
    logger.info("Adding/Changing Product Name to Dataset to {}".format(name))
    dataset.attrs["product_name"] = name
    return dataset


def fix_weird_units_descriptors_in_xarray_datasets(
    dataset: xr.Dataset, var: str, correct_unit: str
) -> xr.Dataset:
    """
    This function fixes the weird units descriptors in the dataset, like ERA5's 'm of water equivalent' to just 'm'
    Parameters
    ----------
    dataset:xr.Dataset
        the dataset in question
    var:str
        the variable in question
    correct_unit:str
        the correct unit to replace the weird one
    Returns
    -------
    dataset:xr.Dataset
        the dataset with the fixed units
    """
    logger.info(
        "Fixed the weird units descriptors in the dataset {} for variable {} from {} to {}".format(
            dataset.attrs["product_name"],
            var,
            dataset[var].attrs["units"],
            correct_unit,
        )
    )
    dataset[var].attrs["units"] = correct_unit
    return dataset


def add_descriptive_time_component_to_units_in_xarray_dataset(
    dataset: xr.Dataset, time_denominator: str
) -> xr.Dataset:
    """
    This one is a little harder to explain, but for pint_xarray, some of these netcdf files
    don't like do m/month, they just say, m, so this function just adds the /month or /day part.
    Parameters
    ----------
    dataset: xr.Dataset
        the dataset in question
    time_denominator: str
        the time denominator, either month or day
    Returns
    -------
    dataset: xr.Dataset
        the dataset with the time component added to the units
    """
    logger.info(
        "Added the time component ({}) to the units of the dataset {}".format(
            time_denominator, dataset.attrs["product_name"]
        )
    )
    for var in dataset.keys():
        if "units" in dataset[var].attrs and "/" not in dataset[var].attrs["units"]:
            dataset[var].attrs["units"] += f"/{time_denominator}"
    return dataset


def convert_xarray_dataset_units(
    dataset: xr.Dataset, output_unit: str, *variable: str
) -> xr.Dataset:
    """
    Converts the units of the dataset to output_unit, mostly to mm/month or cubic meters/month.

    The time steps must be months. A rate per day or per second (ERA5 m/day,
    CRU TS mm/day, NWM m3/s) becomes a total per calendar month using each
    month's real number of days (from the "time" or "valid_time" coordinate),
    not pint's fixed 30.4375-day month, which overstates February by about 9%.
    Parameters
    ----------
    dataset: xr.Dataset
        The input dataset to convert units
    variable: str
        The variable to convert units
    output_unit: str
        The output unit of the dataset
    Returns
    -------
    xr.Dataset
        The dataset with the units converted
    """
    logger.info(
        "Converting the dataset {}, variable {}, to units {}".format(
            dataset.attrs["product_name"], variable, output_unit
        )
    )

    dataset = dataset.pint.quantify(
        {"lat": None, "lon": None, "time": None}, unit_registry=ureg
    )
    output = ureg.parse_units(output_unit)
    for var in variable:
        units = dataset[var].pint.units
        if units == output:
            continue
        if "month" in str(output) and "month" not in str(units):
            time = "time" if "time" in dataset.coords else "valid_time"
            days = dataset[time].dt.days_in_month
            # rate per day (or second) x days in this month = total per month
            dataset[var] = dataset[var] * days.pint.quantify(
                "day/month", unit_registry=ureg
            )
        dataset = dataset.pint.to({var: output_unit})
    dataset = dataset.pint.dequantify()
    return dataset

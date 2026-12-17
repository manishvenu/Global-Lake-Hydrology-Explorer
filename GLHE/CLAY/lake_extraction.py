import logging
import os
from json import loads

import xarray as xr
from shapely.geometry import shape, Polygon
import GLHE.CLAY.globals
from GLHE.CLAY import hydrolakes
from pathlib import Path
import os

os.environ["AWS_NO_SIGN_REQUEST"] = "YES"
logger = logging.getLogger(__name__)


class LakeExtraction:
    """Lake extraction class, mainly to hold the geojson file."""

    logger: logging.Logger
    lake_information: str  # As a GeoJSON
    polygon: Polygon
    lake_name: str

    def __init__(self):
        """Initializes the data access class"""
        self.create_logger()
        if not self.verify_inputs():
            raise ValueError("Invalid inputs")

    def verify_inputs(self) -> bool:
        """Not Implemented Yet"""
        return True

    def create_logger(self) -> None:
        """Creates a logger"""
        self.logger = logging.getLogger(self.__class__.__name__)
        log_dir = os.path.join(
            GLHE.CLAY.globals.config["DIRECTORIES"]["TEMP_DIRECTORY"], "logging"
        )
        os.makedirs(log_dir, exist_ok=True)  # a fresh checkout has no .temp/
        fh = logging.FileHandler(
            os.path.join(log_dir, self.__class__.__name__ + "_driver.log")
        )
        fh.setLevel(logging.INFO)
        formatter = logging.Formatter(
            "%(asctime)s.%(msecs)03d %(levelname)s: %(module)s.%(funcName)s: %(message)s"
        )
        fh.setFormatter(formatter)
        self.logger.addHandler(fh)

    def extract_lake_information(self, hylak_id: int) -> None:
        """Read one lake (polygon, name and attributes) from HydroLAKES.

        Parameters
        ----------
        hylak_id : int
            HydroLAKES ID of the lake (Mono Lake is 798).

        Reads ``hydrolakes.source()``: a local GeoParquet copy if present,
        otherwise the file on S3 (only the matching row group is fetched).
        """
        self.logger.info("Reading HYLAK_ID %s from %s", hylak_id, hydrolakes.source())
        lake = hydrolakes.get_lake(hylak_id)
        if lake is None:
            raise ValueError(f"HYLAK_ID {hylak_id} is not in HydroLAKES")

        self.lake_information = loads(lake.to_json())["features"][0]
        ln = self.lake_information["properties"]["Lake_name"]
        if ln is None:
            ln = str(hylak_id)
        self.lake_name = ln.replace(" ", "_")
        logger.info("Extracted Lake: {}".format(self.lake_name))
        self.polygon = shape(self.lake_information["geometry"])
        self.logger.info("Extracted Polygon")

    def get_lake_polygon(self) -> Polygon:
        """Reads in the geojson and gets the lake polygon"""
        # Read it again as a shapely polygon (I think because it is simple from a GeoJSON)
        if self.lake_information is None:
            raise ValueError(
                "Lake information not extracted, call extract_lake_information() first"
            )

        return self.polygon

    def get_lake_name(self) -> str:
        """Extracts the lake name"""
        if self.lake_information is None:
            raise ValueError(
                "Lake information not extracted, call extract_lake_information() first"
            )

        return self.lake_name


def extract_watershed_of_lake(polygon: Polygon) -> Polygon:
    """
    Extract lake watershed polygon using HydroSheds dataset
    Parameters
    ----------
    polygon : Polygon
        Polygon of the lake
    Returns
    -------
    Polygon
        Polygon of the watershed
    """
    raise Exception("Not implemented yet")
    return None


def subset_box(da: xr.Dataset, poly: Polygon, pad=1) -> xr.Dataset:
    """FROM ONLINE SOURCE!!!!! Subset an xarray object to the smallest box including the polygon.
    Assuming the polygon is defined as lon/lat and that those are variables in da.
    A mask if first constructed for all grid centers falling within the bounds of the polygon,
    then a padding of {pad} cells is added around it to be sure all points are included.

    The polygon is in [-180,180]. The grid may be in [-180,180] or [0,360]; the polygon
    bounds are converted to the grid's convention, including boxes that cross 0 on a
    [0,360] grid (or 180 on a [-180,180] grid).

    Parameters
    ----------
    da : xr.Dataset
        The dataset to subset
    poly : Polygon
        The polygon to use for subsetting
    pad : int
        The number of cells to add around the polygon
    Returns
    -------
    xr.Dataset
        The subsetted dataset
    """
    dims = da.lon.dims
    if len(dims) == 1:
        dims = ["lon", "lat"]

    if hasattr(poly, "total_bounds"):
        min_lon, min_lat, max_lon, max_lat = poly.total_bounds
    else:
        min_lon, min_lat, max_lon, max_lat = poly.bounds

    ## Put the polygon bounds in the grid's longitude convention ##
    if float(da.lon.max()) > 180:  # [0,360] grid
        min_lon, max_lon = min_lon % 360, max_lon % 360
    else:  # [-180,180] grid
        min_lon, max_lon = (min_lon + 180) % 360 - 180, (max_lon + 180) % 360 - 180

    if min_lon <= max_lon:
        lon_mask = (da.lon >= min_lon) & (da.lon <= max_lon)
    else:  # the box crosses the grid's longitude seam
        lon_mask = (da.lon >= min_lon) | (da.lon <= max_lon)
    mask = lon_mask & (da.lat >= min_lat) & (da.lat <= max_lat)

    if mask.sum() == 0:
        raise ValueError(
            (
                "The returned mask is empty. Either the polygons do not overlap with "
                "the grid or they are too small. In the latter case, try adding a "
                "buffer: subset_box(da, poly.buffer(0.5))."
            )
        )

    for dim in dims:
        mask = mask.rolling(**{dim: 2 * pad + 1}, min_periods=1, center=True).max()
    logger.info(
        "Subsetted the dataset {} to lake area".format(da.attrs["product_name"])
    )
    return da.where(mask.astype(int), drop=True)


if __name__ == "__main__":
    print("This is the lake extraction module")
    print("It is not meant to be run directly")

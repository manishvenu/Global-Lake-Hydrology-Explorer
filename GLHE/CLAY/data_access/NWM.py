import os
import fsspec
import geopandas as gpd
import numpy as np
import shapely
import xarray as xr
from shapely.geometry import Polygon, Point
import GLHE
import GLHE.CLAY.globals
from GLHE.CALCITE import events, pubsub
from GLHE.CLAY import helpers, xarray_helpers
from GLHE.CLAY.data_access import data_access_parent_class
from GLHE.CLAY.helpers import MVSeries

#: How far (degrees, about 100 m) an NWM lake point may lie outside the lake
#: polygon and still count as that lake; shorelines are digitised differently.
POINT_TOLERANCE_DEG = 0.001


def lake_point_index(
    polygon: Polygon, lons, lats, tolerance: float = POINT_TOLERANCE_DEG
) -> int | None:
    """Index of the NWM lake point that lies inside ``polygon`` (the one
    nearest the centroid if several do), or None if none does.

    Only a point inside the lake counts: the nearest point to the centroid
    can be another water body (e.g. a neighbouring pond), whose flows would
    then be shown as this lake's.
    """
    lons, lats = np.asarray(lons), np.asarray(lats)
    inside = np.flatnonzero(shapely.contains_xy(polygon.buffer(tolerance), lons, lats))
    if inside.size == 0:
        return None
    c = polygon.centroid
    return int(inside[np.argmin(np.hypot(lons[inside] - c.x, lats[inside] - c.y))])


class NWM(data_access_parent_class.DataAccess):
    xarray_dataset: xr.Dataset
    BUCKET_URL = "s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/lakeout.zarr"
    verification_lat_long = {"lat": 0, "lon": 0}

    def __init__(self):
        self.README_default_information = (
            "Validate this data with the point file labeled 'NWM' in the output folder"
        )
        super().__init__()

    def verify_inputs(self) -> bool:
        """See parent class for description"""
        self.logger.info("Verifying inputs: " + self.__class__.__name__)
        return True

    def attach_geodata(self) -> str:
        self.logger.info("Attaching Geo Data inputs: " + self.__class__.__name__)
        self.logger.warning("Unverified Output")
        lat = self.verification_lat_long["lat"]
        lon = self.verification_lat_long["lon"]

        # Create a GeoDataFrame with a single point feature. The point is the
        # store's latitude/longitude in degrees, not in its "proj4" (Lambert) CRS.
        data = {"geometry": [Point(lon, lat)]}
        gdf = gpd.GeoDataFrame(data, geometry="geometry", crs="EPSG:4326")
        output_file = os.path.join(
            GLHE.CLAY.globals.config["DIRECTORIES"]["OUTPUT_DIRECTORY"],
            GLHE.CLAY.globals.config["LAKE_NAME"] + "_NWM_lake_point.shp",
        )
        gdf.to_file(output_file)
        pubsub.EventBus.Publish(
            pubsub.EventBus,
            events.OutputFileEvent(
                output_file,
                output_file,
                ".shp",
                "A shapefile of the center point of the lake that the program chose.",
                events.TypeOfFileLIME.NWM_LAKE_POINT_SHAPEFILENAME,
            ),
        )

        return "complete"

    def find_lake_id(self, polygon: Polygon) -> int:
        """Return the feature_id of the NWM lake whose point lies inside the lake.

        Searches the v3 zarr lakeout store's latitude/longitude coordinates
        (see lake_point_index). Raises if no NWM lake point is inside the lake
        polygon (lake outside CONUS, or not an NWM lake), so CLAY logs it and
        writes no NWM series rather than another water body's flows.
        """
        self.logger.info("Starting Lake ID Searcher")
        ds = xr.open_zarr(
            fsspec.get_mapper(self.BUCKET_URL, anon=True), consolidated=True
        )
        lats = ds.latitude.values
        lons = ds.longitude.values

        idx = lake_point_index(polygon, lons, lats)
        if idx is None:
            c = polygon.centroid
            self.logger.warning(
                "No NWM lake point inside this lake (the nearest is %.4f degrees "
                "from its centroid); no NWM series for this lake",
                np.hypot(lons - c.x, lats - c.y).min(),
            )
            raise Exception("No NWM lake point inside this lake's polygon")
        closest_lat = float(lats[idx])
        closest_lon = float(lons[idx])
        feature_id = int(ds.feature_id.values[idx])
        self.verification_lat_long["lat"] = closest_lat
        self.verification_lat_long["lon"] = closest_lon

        self.logger.info(
            "Found Lake ID: %d at (%.4f, %.4f), inside the lake",
            feature_id,
            closest_lat,
            closest_lon,
        )
        return feature_id

    def product_driver(self, polygon, debug=False, run_cleanly=False) -> list[MVSeries]:
        """
        Gets the runoff data for a given polygon

        Parameters
        ----------
        polygon : shapely.geometry.Polygon
            The polygon of the lake
        Returns
        --------
        MVSeries
            The monthly runoff data
        """
        self.logger.info("NWM Driver Started: Inflow & Outflow")
        if not run_cleanly and not debug:
            try:
                self.logger.info("Attempting to find and read saved NWM Land data")
                self.xarray_dataset = helpers.unpickle_var("NWM")
            except FileNotFoundError:
                self.logger.info(
                    "No saved NWM Land data found, calling access functions"
                )
                self.xarray_dataset = self.call_NWM_s3_access_and_process(polygon)
        else:
            self.xarray_dataset = self.call_NWM_s3_access_and_process(polygon)
        self.verification_lat_long["lat"] = self.xarray_dataset.lat.values.item()
        self.verification_lat_long["lon"] = self.xarray_dataset.lon.values.item()
        list_of_MVSeries = xarray_helpers.convert_xarray_dataset_to_mvseries(
            self.xarray_dataset, "inflow", "outflow"
        )
        list_of_MVSeries = helpers.move_date_index_to_first_of_the_month(
            *list_of_MVSeries
        )
        self.send_data_product_event(
            events.DataProductRunEvent("NWM", self.README_default_information)
        )
        self.logger.info("NWM Driver Finished")
        return list_of_MVSeries

    def call_NWM_s3_access_and_process(self, polygon) -> xr.Dataset:
        """Just moving some product driver functions here"""
        feature_id = self.find_lake_id(polygon)
        self.xarray_dataset = self.zarr_lakeout_process(feature_id)
        self.xarray_dataset = xarray_helpers.label_xarray_dataset_with_product_name(
            self.xarray_dataset, "NWM"
        )
        self.xarray_dataset = xarray_helpers.fix_lat_long_names_in_xarray_dataset(
            self.xarray_dataset
        )
        self.xarray_dataset = xarray_helpers.group_xarray_dataset_by_month(
            self.xarray_dataset
        )
        self.xarray_dataset = xarray_helpers.rename_xarray_units(
            self.xarray_dataset, "m3/s", "inflow", "outflow"
        )
        self.xarray_dataset = xarray_helpers.convert_xarray_dataset_units(
            self.xarray_dataset, "m3/month", "inflow", "outflow"
        )
        helpers.pickle_var(self.xarray_dataset, "NWM")
        return self.xarray_dataset

    def zarr_lakeout_process(self, feature_id: int) -> xr.Dataset:
        """Select the timeseries for a single NWM lake from the v3 zarr lakeout store."""
        self.logger.info("Accessing NWM Retrospective Data")
        ds = xr.open_zarr(fsspec.get_mapper(self.BUCKET_URL, anon=True), consolidated=True)
        dataset = ds.sel(feature_id=feature_id)
        drop = [v for v in ["crs", "water_sfc_elev"] if v in dataset]
        if drop:
            dataset = dataset.drop_vars(drop)

        self.logger.info("Finished loading NWM Retrospective Data")
        return dataset

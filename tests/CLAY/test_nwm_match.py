"""The NWM lake for a HydroLAKES lake is an NWM lake point inside its polygon,
never just the nearest point (offline: synthetic points and polygons; the NWM
store is never opened)."""

import pytest
import xarray as xr
from shapely.geometry import Polygon, box

from GLHE.CLAY import helpers
from GLHE.CLAY.data_access import NWM as nwm_mod

POND = box(-105.21, 40.03, -105.20, 40.04)  # about 1 km across


def test_point_inside_the_lake_is_matched():
    lons = [-105.30, -105.205, -105.10]
    lats = [40.00, 40.035, 40.10]
    assert nwm_mod.lake_point_index(POND, lons, lats) == 1


def test_nearby_water_body_is_not_matched():
    """A neighbouring pond's point ~2 km away used to be taken (nearest
    within 0.5 degrees); now there is no match."""
    assert nwm_mod.lake_point_index(POND, [-105.18], [40.035]) is None


def test_point_just_off_the_shoreline_is_within_tolerance():
    assert nwm_mod.lake_point_index(POND, [-105.2105], [40.035]) == 0


def test_several_points_inside_takes_the_one_nearest_the_centroid():
    lake = box(-113.0, 40.7, -112.0, 41.7)  # centroid (-112.5, 41.2)
    lons = [-112.9, -112.45, -111.0]
    lats = [41.6, 41.25, 41.2]
    assert nwm_mod.lake_point_index(lake, lons, lats) == 1


def test_point_at_the_centroid_of_a_u_shaped_lake_is_on_land():
    u_lake = Polygon([(0, 0), (3, 0), (3, 3), (2, 3), (2, 1), (1, 1), (1, 3), (0, 3)])
    lons = [1.5, 0.5]  # the centroid (1.5, 1.36) is in the notch, i.e. land
    lats = [1.4, 2.5]
    assert nwm_mod.lake_point_index(u_lake, lons, lats) == 1


@pytest.fixture
def nwm_points(monkeypatch, tmp_path):
    """Patch the NWM store with three synthetic lake points."""
    helpers.setup_logging_directory(str(tmp_path))
    points = xr.Dataset(
        coords={
            "feature_id": ("feature_id", [11, 22, 33]),
            "latitude": ("feature_id", [40.035, 40.035, 41.0]),
            "longitude": ("feature_id", [-105.18, -105.205, -112.5]),
        }
    )
    monkeypatch.setattr(nwm_mod.fsspec, "get_mapper", lambda *a, **k: None)
    monkeypatch.setattr(nwm_mod.xr, "open_zarr", lambda *a, **k: points)
    return nwm_mod.NWM()


def test_find_lake_id_takes_the_point_inside(nwm_points):
    assert nwm_points.find_lake_id(POND) == 22
    assert nwm_points.verification_lat_long == {"lat": 40.035, "lon": -105.205}


def test_find_lake_id_raises_without_a_point_inside(nwm_points):
    other_pond = box(-105.17, 40.03, -105.16, 40.04)  # 0.01 degrees from feature 11
    with pytest.raises(Exception, match="No NWM lake point inside"):
        nwm_points.find_lake_id(other_pond)


def test_lake_point_shapefile_is_in_degrees(nwm_points, tmp_path, monkeypatch):
    """The point file used to carry the store's Lambert CRS, so read back as
    EPSG:4326 every lake's point landed near (-97, 40)."""
    import geopandas as gpd
    import GLHE.CLAY.globals

    config = GLHE.CLAY.globals.config
    monkeypatch.setitem(config["DIRECTORIES"], "OUTPUT_DIRECTORY", str(tmp_path))
    monkeypatch.setitem(config, "LAKE_NAME", "Pond")
    nwm_points.find_lake_id(POND)
    nwm_points.attach_geodata()
    shp = gpd.read_file(tmp_path / "Pond_NWM_lake_point.shp").to_crs(4326)
    point = shp.geometry.iloc[0]
    assert (point.x, point.y) == pytest.approx((-105.205, 40.035))

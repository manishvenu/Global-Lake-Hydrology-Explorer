import importlib
import json
import logging
import os
import sys

import pandas as pd
import GLHE.CLAY.globals
from GLHE.CLAY import combined_data_functions, lake_extraction, helpers
from GLHE.CLAY.data_access import data_check
from GLHE.CALCITE import pubsub, events
from pathlib import Path


class CLAY_driver:
    """
    This is the driver class.
    """

    datasets_index: dict
    pandas_dataset: pd.DataFrame
    root_logger: logging.Logger
    data_products: dict
    read_me_information: dict
    output_file_config: dict
    lake_polygon: object

    def __init__(self):
        """
        This is the constructor for the driver class.
        """
        self.datasets_index = {"all": [], "grid": [], "slc": {}}
        for key in GLHE.CLAY.globals.SLC_MAPPING_REVERSE_NAMES:
            self.datasets_index["slc"][key] = []
        self.pandas_dataset = None
        self.root_logger = None
        self.data_products = {}
        self.read_me_information = {"Data_Product": {}, "Output_File": {}}
        self.output_file_config = {}
        self.lake_polygon = None
        pubsub.EventBus.Subscribe(
            pubsub.EventBus, "OutputFileEvent", self.output_file_listener
        )
        pubsub.EventBus.Subscribe(
            pubsub.EventBus,
            "DataProductRunEvent",
            self.read_me_data_product_run_listener,
        )

    def index_datasets(self, *datasets: helpers.MVSeries):
        """
        This function indexes the datasets by their SLCs.
        """
        for key in GLHE.CLAY.globals.SLC_MAPPING_REVERSE_NAMES:
            self.datasets_index["slc"][key] = []
        for ds in self.datasets_index["all"]:
            # By Slc
            self.datasets_index["slc"][ds.single_letter_code].append(ds)

    def set_up_logging(self) -> None:
        helpers.setup_logging_directory(".temp")
        logging.basicConfig(
            encoding="utf-8",
            level=os.environ.get("LOGLEVEL", "INFO"),
            format="%(asctime)s.%(msecs)03d %(levelname)s: %(module)s.%(funcName)s: %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        fh = logging.FileHandler(
            os.path.join(
                GLHE.CLAY.globals.config["DIRECTORIES"]["LOGGING_DIRECTORY"],
                "GLHE_root.log",
            )
        )
        fh.setLevel(logging.INFO)
        formatter = logging.Formatter(
            "%(asctime)s.%(msecs)03d %(levelname)s: %(module)s.%(funcName)s: %(message)s"
        )
        fh.setFormatter(formatter)
        self.root_logger = logging.getLogger()
        self.root_logger.addHandler(fh)
        # self.root_logger.addHandler(logging.StreamHandler(sys.stdout))

    def read_me_data_product_run_listener(
        self, message: events.DataProductRunEvent
    ) -> None:
        """
        This function is a listener for the data product run event.
        """
        # print("Data Product Message: " + str(message))
        self.read_me_information["Data_Product"][
            message.product_name
        ] = message.product_description

    def output_file_listener(self, message: events.OutputFileEvent) -> None:
        """
        This function is a listener for the output file event.
        """
        # print("Output File Message: " + str(message))
        self.read_me_information["Output_File"][
            message.file_name
        ] = message.file_description
        self.output_file_config[message.LIME_file_type] = message.file_path

    def main(self, HYLAK_ID: int) -> str:
        """
        This is the driver function.
        Here, we'll run all the code.
        Returns path to output directory!
        """

        # Set up logging #
        self.set_up_logging()
        self.root_logger.info(
            "***********************Initializing Driver Function*************************"
        )

        if GLHE.CLAY.globals.config["DEBUG"]:
            self.root_logger.info("Debug Mode is On")

        # Verify access to data #
        data_check.check_data_and_download_missing_data_or_files()
        # Access lake information#
        lake_extraction_object = lake_extraction.LakeExtraction()
        lake_extraction_object.extract_lake_information(HYLAK_ID)
        self.hylak_id = int(HYLAK_ID)
        GLHE.CLAY.globals.config["LAKE_NAME"] = lake_extraction_object.get_lake_name()

        # The folder (and the pickle caches inside it) is keyed by HYLAK_ID, so
        # two lakes with the same name never share one.
        helpers.setup_output_directory(
            f"{self.hylak_id}_{GLHE.CLAY.globals.config['LAKE_NAME']}"
        )

        # Transition to new logging directory
        helpers.setup_logging_directory(
            GLHE.CLAY.globals.config["DIRECTORIES"]["OUTPUT_DIRECTORY"]
        )

        # Get lake polygon #
        self.lake_polygon = lake_extraction_object.get_lake_polygon()

        # Collect the data #
        self.data_products = self.load_data_product_list()

        for key in self.data_products:
            if self.data_products[key]["object"] is None:
                continue  # could not be set up; already logged
            if self.data_products[key]["run_on_start"]:
                self.data_products[key]["loaded"] = True
                try:
                    self.data_products[key]["output_datasets"] = self.data_products[
                        key
                    ]["object"].product_driver(
                        self.lake_polygon,
                        GLHE.CLAY.globals.config["DEBUG"],
                        GLHE.CLAY.globals.config["RUN_CLEANLY"],
                    )
                    for ds in self.data_products[key]["output_datasets"]:
                        self.root_logger.info(ds)
                    self.datasets_index["all"].extend(
                        self.data_products[key]["output_datasets"]
                    )
                except Exception as e:
                    self.data_products[key]["loaded"] = False
                    self.root_logger.error(
                        "Data Product: {} not available for this lake with Exception: {}".format(
                            key, e
                        )
                    )

        # Attach Geodata
        for key in self.data_products:
            if self.data_products[key]["loaded"]:
                try:
                    self._attach_geodata_for_product(key)
                except Exception as e:
                    self.root_logger.error(
                        "Geodata for Data Product: {} not available for this lake with Exception: {}".format(
                            key, e
                        )
                    )

        self._run_output_pipeline()
        logging.info(
            '"***********************Finished Driver Function*************************"'
        )
        return GLHE.CLAY.globals.config["DIRECTORIES"]["OUTPUT_DIRECTORY"]

    def _attach_geodata_for_product(self, key: str) -> None:
        response = self.data_products[key]["object"].attach_geodata()
        if response == "grid":
            self.datasets_index["grid"].extend(
                self.data_products[key]["output_datasets"]
            )
        elif response == "complete":
            pass
        else:
            raise ValueError(
                "Response from attach_geodata() must be either 'grid' or 'complete'"
            )

    def _run_output_pipeline(self) -> None:
        if self.datasets_index["grid"]:
            first_grid = self.datasets_index["grid"][0].xarray_dataarray
            try:
                first_ts = pd.Timestamp(first_grid.time.values[0])
            except AttributeError:
                first_ts = pd.Timestamp(first_grid.valid_time.values[0])
            combined_data_functions.present_mv_series_as_geospatial_at_date_time(
                first_ts, *self.datasets_index["grid"]
            )

        self.index_datasets()
        self.pandas_dataset = (
            combined_data_functions.merge_mv_series_into_pandas_dataframe(
                self.datasets_index["slc"]
            )
        )
        combined_data_functions.output_plot_of_all_data(self.pandas_dataset)
        combined_data_functions.output_all_compiled_data_to_csv(
            GLHE.CLAY.globals.config["LAKE_NAME"] + "_Data.csv", self.pandas_dataset
        )
        combined_data_functions.compute_trend_statistics(self.pandas_dataset)
        combined_data_functions.compute_water_balance(self.pandas_dataset)
        combined_data_functions.write_caveats(self.lake_polygon, self.pandas_dataset)
        self.export_data_product_config()
        combined_data_functions.write_and_output_README(self.read_me_information)
        combined_data_functions.write_lake_polygon(self.lake_polygon)
        combined_data_functions.write_and_output_LIME_CONFIG(
            self.output_file_config, self.hylak_id
        )

    def export_data_product_config(self) -> None:
        # Copy each entry so blanking the objects here doesn't touch the live ones
        data_products_temp = {
            key: {**value, "object": None, "output_datasets": None}
            for key, value in self.data_products.items()
        }
        output_file_name = (
            GLHE.CLAY.globals.config["DIRECTORIES"]["OUTPUT_DIRECTORY"]
            + "/"
            + GLHE.CLAY.globals.config["LAKE_NAME"]
            + "_data_products.json"
        )
        with open(output_file_name, "w") as f:
            json.dump(data_products_temp, f, indent=4)
        pubsub.EventBus.Publish(
            pubsub.EventBus,
            events.OutputFileEvent(
                output_file_name,
                output_file_name,
                ".json",
                "The products considered by GLHE",
                events.TypeOfFileLIME.DATA_PRODUCTS_CONFIG,
            ),
        )

    def run_product(self, key: str) -> None:
        """
        This function runs the specified product from self.data_products
        """
        logging.info(
            '"***********************Start Product Run*************************"'
        )
        if key is None:
            return
        self.data_products[key]["object"] = self._make_product(
            key, self.data_products[key]
        )
        self.data_products[key]["output_datasets"] = []
        if self.data_products[key]["object"] is None:
            self.data_products[key]["loaded"] = False
            return
        try:
            self.data_products[key]["loaded"] = True
            self.data_products[key]["output_datasets"] = self.data_products[key][
                "object"
            ].product_driver(
                self.lake_polygon,
                GLHE.CLAY.globals.config["DEBUG"],
                GLHE.CLAY.globals.config["RUN_CLEANLY"],
            )
            for ds in self.data_products[key]["output_datasets"]:
                self.root_logger.info(ds)
            self.datasets_index["all"].extend(
                self.data_products[key]["output_datasets"]
            )
        except Exception as e:
            self.data_products[key]["loaded"] = False
            self.root_logger.error(
                "Data Product: {} not available for this lake with Exception: {}".format(
                    key, e
                )
            )

        self._attach_geodata_for_product(key)
        self._run_output_pipeline()
        logging.info(
            '"***********************Finished Product Run*************************"'
        )

    def _make_product(self, key: str, entry: dict):
        """
        Build one data product object from its data_products.json entry:
        ``GLHE.CLAY.data_access.<module_name>.<class_name>``, called with the
        entry's ``"spec"`` dict if it has one (see gridded_product.py).

        Returns None (and logs why) if the product cannot be set up, e.g. a
        missing module or credentials, so one broken product never stops the
        others.
        """
        try:
            module = importlib.import_module(
                "GLHE.CLAY.data_access." + entry["module_name"]
            )
            product_class = getattr(module, entry["class_name"])
            if "spec" in entry:
                return product_class(entry["spec"])
            return product_class()
        except Exception as e:
            (self.root_logger or logging.getLogger(__name__)).error(
                "Data Product: {} could not be set up and will be skipped: {}".format(
                    key, e
                )
            )
            return None

    def load_data_product_list(self, products: dict | None = None) -> dict:
        """
        Load the data products (``config/data_products.json`` unless
        ``products`` is given) and build an object for each one. A product
        that cannot be set up gets ``"object": None`` and is skipped.
        """
        if products is None:
            with open(
                os.path.join(Path(__file__).parent, "config", "data_products.json"),
                "r",
            ) as f:
                products = json.load(f)
        self.data_products = products
        for key in self.data_products:
            self.data_products[key]["object"] = self._make_product(
                key, self.data_products[key]
            )
            self.data_products[key]["loaded"] = False
            self.data_products[key]["output_datasets"] = []

        return self.data_products


if __name__ == "__main__":
    CLAY_driver_obj = CLAY_driver()
    HYLAK_ID = 67
    CLAY_driver_obj.main(HYLAK_ID)

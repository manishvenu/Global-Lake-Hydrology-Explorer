import json
import logging
from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.config import Config
from botocore.exceptions import ClientError

from GLHE.CLAY import data_sources

logger = logging.getLogger(__name__)

_LOCAL_DATA_DIR = Path(__file__).parents[1] / "LocalData"
_BUCKET = "glhe"


def check_data_and_download_missing_data_or_files() -> None:
    """Check which data products are reachable (locally cached or on S3).

    Never stops the run: a product whose data is missing is only logged here,
    and its own driver then fails and is skipped by CLAY_driver.
    """
    _LOCAL_DATA_DIR.mkdir(exist_ok=True)

    for product in _load_products():
        name = product["name"]
        code = product["access_code"]

        if code == "local":
            local_path = _LOCAL_DATA_DIR / product["local_path"]
            if local_path.exists():
                logger.info(f"Found {name} locally")
                continue
            cloud_path = product.get("cloud")
            if cloud_path is None:
                # Local-only product (e.g. GLEAM): optional, its driver skips it.
                logger.warning(
                    f"{name} not found at {local_path} and has no cloud copy; "
                    "it will be skipped"
                )
                continue
            if data_sources.on_server(cloud_path):
                logger.info(
                    f"Found {name} on the GLHE data server "
                    f"({data_sources.server_url(cloud_path)})"
                )
                continue
            try:
                on_s3 = s3_object_or_folder_exists(_BUCKET, cloud_path)
            except Exception as exc:  # offline, DNS, S3 outage...
                logger.warning(f"Could not check S3 for {name}: {exc}")
                on_s3 = False
            if on_s3:
                logger.info(f"Found {name} in S3")
            else:
                logger.warning(
                    f"{name} not found locally ({local_path}), on the data "
                    f"server or in S3 (s3://{_BUCKET}/{cloud_path}); "
                    "it will be skipped"
                )

        elif code == "api":
            script = product["api_access_script"]
            script_path = Path(__file__).parent / (script + ".py")
            if script_path.exists():
                logger.info(f"Found {name} api access script")
            else:
                logger.warning(
                    f"Missing api access script for {name}: {script_path}; "
                    "it will be skipped"
                )

    logger.info("Finished checking and/or downloading required data & files")


def download_for_offline() -> None:
    """No longer supported: the S3 bucket is empty.

    Input data now lives on the GLHE data server and in ``LocalData/``. To set up
    a local copy, follow docs/source/rebuild_localdata.md.
    """
    raise RuntimeError(
        "download_for_offline() no longer works: the s3://glhe bucket is empty. "
        "Build LocalData/ yourself by following docs/source/rebuild_localdata.md "
        "(CLAY otherwise reads from the GLHE data server)."
    )


def _load_products() -> list:
    config_path = Path(__file__).parent / "data_access_config" / "input_data.json"
    with open(config_path) as f:
        return json.load(f)["data_products"]


def s3_object_or_folder_exists(bucket_name: str, s3_path: str) -> bool:
    s3 = boto3.client("s3", config=Config(signature_version=UNSIGNED))

    try:
        s3.head_object(Bucket=bucket_name, Key=s3_path)
        return True
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code not in ("404", "403", "NoSuchKey"):
            raise

    if s3_path.endswith(".zarr"):
        try:
            s3.head_object(Bucket=bucket_name, Key=s3_path + "/.zmetadata")
            return True
        except ClientError:
            pass

    try:
        result = s3.list_objects_v2(Bucket=bucket_name, Prefix=s3_path, Delimiter="/")
        return "Contents" in result or "CommonPrefixes" in result
    except ClientError as e:
        if e.response["Error"]["Code"] == "AccessDenied":
            logger.warning(
                "s3:ListBucket denied for %s/%s — assuming it exists",
                bucket_name,
                s3_path,
            )
            return True
        raise

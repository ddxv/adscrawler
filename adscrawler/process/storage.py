import datetime
import io
import os
import pathlib
import shutil
import subprocess
import time
from collections.abc import Iterable

import boto3
import boto3.s3.transfer
import duckdb
import pandas as pd
from botocore.exceptions import ClientError
from sqlalchemy import text

from adscrawler.config import (
    APKS_INCOMING_DIR,
    CONFIG,
    CREATIVE_RAW_DIR,
    IPAS_INCOMING_DIR,
    MITM_DIR,
    SCREENCAP_DIR,
    TMP_DIR,
    XAPKS_INCOMING_DIR,
    get_logger,
)
from adscrawler.dbcon.connection import PostgresEngine, start_ssh_tunnel
from adscrawler.dbcon.queries import (
    query_latest_api_scan_by_store_id,
    upsert_df,
)
from adscrawler.packages.utils import (
    get_local_file_path,
    move_downloaded_app_to_main_dir,
)
from adscrawler.process import RAW_DATA_APP_RANKINGS

logger = get_logger(__name__)


def get_s3_endpoint(key_name: str) -> str:
    host = CONFIG[key_name]["host"]
    port = None
    if CONFIG[key_name].get("use_ssh_tunnel", False):
        # Use SSH tunnel for remote self hosted S3
        port = start_ssh_tunnel(key_name)
        host = "http://127.0.0.1"
    elif CONFIG[key_name].get("remote_port"):
        # Self hosted S3 on same network
        port = CONFIG[key_name]["remote_port"]
        # NOTE: Current self hosted S3 uses HTTP
        host = f"http://{host}"
    if port:
        endpoint = f"{host}:{port}"
    else:
        # External hosted S3 like DigitalOcean Spaces
        if host.startswith("https"):
            endpoint = host
        else:
            endpoint = f"https://{host}"
    return endpoint


def get_s3_client(key_name: str = "s3") -> boto3.client:
    """Create and return an S3 client.

    This supports both self hosted and regular cloud S3. For the self hosted it also supports SSH port forwarding if the S3 is not public.

    """
    global S3_CLIENTS  # noqa: PLW0602

    if key_name in S3_CLIENTS:
        return S3_CLIENTS[key_name]

    endpoint_url = get_s3_endpoint(key_name)
    session = boto3.session.Session()
    client = session.client(
        "s3",
        region_name=CONFIG[key_name]["region_name"],
        endpoint_url=endpoint_url,
        aws_access_key_id=CONFIG[key_name]["access_key_id"],
        aws_secret_access_key=CONFIG[key_name]["secret_key"],
    )
    S3_CLIENTS[key_name] = client
    return client


def rankings_parquet_exists_in_s3(
    store: int, crawled_date: str, country: str, key_name: str = "s3"
) -> bool:
    """Return True if a rankings.parquet already exists in S3 for the given store/date/country."""
    s3 = get_s3_client(key_name)
    bucket = CONFIG[key_name]["bucket"]
    s3_key = f"{RAW_DATA_APP_RANKINGS}/store={store}/crawled_date={crawled_date}/country={country.upper()}/rankings.parquet"
    try:
        s3.head_object(Bucket=bucket, Key=s3_key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise


def delete_s3_objects_by_prefix(bucket: str, prefix: str, key_name: str = "s3") -> None:
    """Delete all S3 objects with the given prefix.

    Paginates matching objects and deletes in batches of 500. Raises if S3
    reports per-object deletion errors.
    """
    s3 = get_s3_client(key_name)
    paginator = s3.get_paginator("list_objects_v2")
    keys_to_delete = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys_to_delete.append({"Key": obj["Key"]})
    if not keys_to_delete:
        logger.info(f"No objects to delete at prefix {prefix}")
        return
    logger.info(f"Deleting {len(keys_to_delete)} objects with prefix {prefix}")
    chunk_size = 500
    key_len = len(keys_to_delete)
    for i in range(0, key_len, chunk_size):
        logger.info(f"Deleting {key_len} objects in batch {i} / {key_len}")
        chunk = keys_to_delete[i : i + chunk_size]
        response = s3.delete_objects(Bucket=bucket, Delete={"Objects": chunk})
        if response.get("Errors"):
            raise RuntimeError(
                f"Failed to delete {len(response['Errors'])} objects at prefix {prefix}"
            )
        if i + chunk_size < len(keys_to_delete):
            time.sleep(0.1)


def delete_s3_objects_by_keys(
    bucket: str, s3_paths: list[str], key_name: str = "s3"
) -> None:
    """Delete specific S3 objects by their ``s3://bucket/...`` paths.

    Deletes in batches of 500 with a small sleep between batches.
    Extracts the S3 key from each ``s3://bucket/key`` path automatically.

    Args:
        bucket: S3 bucket name.
        s3_paths: List of ``s3://bucket/key`` paths to delete.
        key_name: S3 config key (default ``"s3"``).
    """
    s3 = get_s3_client(key_name)
    bucket_prefix = f"s3://{bucket}/"
    keys_to_delete = []
    for path in s3_paths:
        if path.startswith(bucket_prefix):
            keys_to_delete.append({"Key": path[len(bucket_prefix) :]})
        else:
            keys_to_delete.append({"Key": path})

    batch_size = 1000
    log_info = f"delete_s3_objects_by_keys {bucket=} keys={len(keys_to_delete)}"
    if len(keys_to_delete) > 1000:
        log_info += " in batches..."
    logger.info(log_info)
    for i in range(0, len(keys_to_delete), batch_size):
        batch = keys_to_delete[i : i + batch_size]
        s3.delete_objects(
            Bucket=bucket,
            Delete={"Objects": batch},
        )
        if i + batch_size < len(keys_to_delete):
            time.sleep(0.1)


def delete_s3_objects_by_date_range(
    bucket: str,
    start_date_mon: datetime.date,
    end_date: datetime.date,
    prefix: str,
    key_name: str = "s3",
) -> None:
    """
    Delete only the week_start partitions within [start_date_mon, end_date]
    """
    s3 = get_s3_client(key_name)

    # Build one prefix per weekly Monday in range
    weekly_prefixes = [
        f"{prefix}/week_start={ddt.strftime('%Y-%m-%d')}/"
        for ddt in pd.date_range(start_date_mon, end_date, freq="W-MON")
    ]

    # Collect all keys across all prefixes (one list call each, but no delete yet)
    keys_to_delete = []
    for pprefix in weekly_prefixes:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=pprefix):
            for obj in page.get("Contents", []):
                keys_to_delete.append({"Key": obj["Key"]})

    if not keys_to_delete:
        logger.info("No objects to delete in date range.")
        return

    # Batch delete in chunks of 1000 (S3 API limit) — one sleep per chunk
    chunk_size = 1000
    for i in range(0, len(keys_to_delete), chunk_size):
        chunk = keys_to_delete[i : i + chunk_size]
        logger.info(f"Deleting {len(chunk)} objects (batch {i // chunk_size + 1})")
        s3.delete_objects(Bucket=bucket, Delete={"Objects": chunk})
        if i + chunk_size < len(keys_to_delete):
            time.sleep(0.3)  # only sleep between chunks, not after the last one


def upload_mitm_log_to_s3(
    store: int,
    store_id: str,
    version_str: str,
    run_id: int,
) -> None:
    """Upload apk to s3."""
    file_path = pathlib.Path(MITM_DIR, f"traffic_{store_id}.log")
    if not file_path.exists():
        logger.error(f"mitm log file not found at {file_path}")
        raise FileNotFoundError
    app_prefix = f"{store_id}/{version_str}/{run_id}.log"
    if store == 1:
        s3_key = f"mitm/android/{app_prefix}"
    elif store == 2:
        s3_key = f"mitm/ios/{app_prefix}"
    else:
        raise ValueError(f"Invalid store: {store}")
    metadata = {
        "store_id": store_id,
        "version_code": version_str,
        "run_id": str(run_id),
    }
    s3_client = get_s3_client()
    response = s3_client.put_object(
        Bucket=CONFIG["s3"]["bucket"],
        Key=s3_key,
        Body=file_path.read_bytes(),
        Metadata=metadata,
    )
    if response["ResponseMetadata"]["HTTPStatusCode"] == 200:
        logger.info(f"Uploaded {store_id} mitm log to S3")
    else:
        logger.error(f"Failed to upload {store_id} mitm log to S3")
    move_to_processed(store_id, run_id)


def upload_screencaps_to_s3(
    store: int,
    store_id: str,
    version_str: str,
    run_id: int,
) -> None:
    """Upload any local screencaps for this app run to s3 and remove them."""
    if store == 1:
        prefix = f"screencaps/android/{store_id}/{version_str}/{run_id}"
    elif store == 2:
        prefix = f"screencaps/ios/{store_id}/{version_str}/{run_id}"
    else:
        raise ValueError(f"Invalid store: {store}")
    screencap_files = sorted(SCREENCAP_DIR.glob(f"screencap_{store_id}_*.png"))
    if not screencap_files:
        logger.info(f"No screencaps found for {store_id=} {run_id=}")
        return
    s3_client = get_s3_client()
    for file_path in screencap_files:
        phase = file_path.stem.replace(f"screencap_{store_id}_", "")
        s3_key = f"{prefix}/{phase}.png"
        metadata = {
            "store_id": store_id,
            "version_code": version_str,
            "run_id": str(run_id),
            "phase": phase,
        }
        try:
            response = s3_client.put_object(
                Bucket=CONFIG["s3"]["bucket"],
                Key=s3_key,
                Body=file_path.read_bytes(),
                Metadata=metadata,
            )
        except Exception:
            logger.exception(f"Failed to upload screencap {s3_key}")
            continue
        if response["ResponseMetadata"]["HTTPStatusCode"] == 200:
            logger.info(f"Uploaded screencap {s3_key}")
            file_path.unlink(missing_ok=True)
        else:
            logger.error(f"Failed to upload screencap {s3_key}")


def move_to_processed(store_id: str, run_id: int) -> None:
    flows_file = f"traffic_{store_id}.log"
    final_flows_file = f"{store_id}_{run_id}.log"
    mitmlog_file = pathlib.Path(MITM_DIR, flows_file)
    destination_path = pathlib.Path(MITM_DIR, final_flows_file)
    if not mitmlog_file.exists():
        logger.error(f"mitm log file not found at {mitmlog_file}")
        raise FileNotFoundError
    shutil.move(mitmlog_file, destination_path)


def upload_ad_creative_to_s3(
    md5_hash: str,
    extension: str,
) -> None:
    """Upload apk to s3."""
    # app_prefix = f"{adv_store_id}/{md5_hash}.{extension}"
    creative_hash_prefix = md5_hash[0:3]
    file_path = pathlib.Path(CREATIVE_RAW_DIR, f"{md5_hash}.{extension}")
    prefix = f"creatives/raw/{creative_hash_prefix}/{md5_hash}.{extension}"
    metadata = {
        "md5": md5_hash,
    }
    s3_client = get_s3_client()
    response = s3_client.put_object(
        Bucket=CONFIG["s3"]["bucket"],
        Key=prefix,
        Body=file_path.read_bytes(),
        Metadata=metadata,
    )
    if response["ResponseMetadata"]["HTTPStatusCode"] == 200:
        logger.info("S3 creative uploaded")
    else:
        logger.error("S3 creative failed to upload")


def upload_apk_to_s3(
    store: int,
    store_id: str,
    extension: str,
    md5_hash: str,
    version_str: str,
    file_path: pathlib.Path,
) -> None:
    """Upload apk to s3."""
    s3_config_key = "s3"
    app_prefix = f"{store_id}/{version_str}/{store_id}_{md5_hash}.{extension}"
    bucket = CONFIG[s3_config_key]["bucket"]
    if store == 1:
        prefix = f"apks/android/{app_prefix}"
    elif store == 2:
        prefix = f"apks/ios/{app_prefix}"
    else:
        raise ValueError(f"Invalid store: {store}")

    metadata = {
        "store_id": store_id,
        "version_code": version_str,
        "md5": md5_hash,
    }

    s3_client = get_s3_client(s3_config_key)

    transfer_config = boto3.s3.transfer.TransferConfig(
        multipart_threshold=8 * 1024 * 1024,  # 8MB
        multipart_chunksize=8 * 1024 * 1024,
        max_concurrency=10,
        use_threads=True,
    )

    try:
        s3_client.upload_file(
            Filename=str(file_path),
            Bucket=bucket,
            Key=prefix,
            ExtraArgs={"Metadata": metadata},
            Config=transfer_config,
        )
        logger.info(f"S3 uploaded apk={store_id} prefix={prefix}")
    except Exception:
        logger.exception(f"S3 upload failed apk={store_id} prefix={prefix}")
        raise

    return f"s3://{bucket}/{prefix}"


def get_downloaded_mitm_files(pgdb: PostgresEngine) -> pd.DataFrame:
    """Get all downloaded files of a given extension."""

    main_dir = pathlib.Path("/home/adscrawler/adscrawler/mitmlogs/")

    store_ids = []
    for file in pathlib.Path(main_dir).glob("traffic_*.log"):
        file_name = file.stem
        store_id = file_name[8:]
        store_ids.append(store_id)

    missing_files = []
    df = query_latest_api_scan_by_store_id(store_ids, pgdb)
    missing_files = [x for x in store_ids if x not in df["store_id"].to_list()]

    logger.info(f"S3 Uploadable: {df.shape[0]:,} missing: {len(missing_files)}")
    return df


def move_local_mitm_files_to_s3(pgdb: PostgresEngine) -> None:
    """Upload all local mitm files to s3.

    This is for occasional MANUAL PROCESSING.
    """

    df = get_downloaded_mitm_files(pgdb)

    df = df.rename(columns={"version_code": "version_str"})

    s3_client = get_s3_client()
    for _, row in df.iterrows():
        logger.info(f"{_}/{df.shape[0]:,}")
        store_id = row.store_id
        run_id = row.run_id
        version_str = row.version_str
        file_path = pathlib.Path(MITM_DIR, f"traffic_{store_id}.log")
        s3_key = f"mitm/android/{store_id}/{version_str}/{run_id}.log"
        metadata = {
            "store_id": store_id,
            "version_code": version_str,
            "run_id": str(run_id),
        }
        response = s3_client.put_object(
            Bucket=CONFIG["s3"]["bucket"],
            Key=s3_key,
            Body=file_path.read_bytes(),
            Metadata=metadata,
        )
        if response["ResponseMetadata"]["HTTPStatusCode"] == 200:
            pass
        else:
            logger.error(f"S3 upload failed for mitm logs {store_id}")
        os.system(f"mv {file_path} /home/adscrawler/completed-mitm-logs/{store_id}.log")


def get_store_id_mitm_s3_keys(store_id: str) -> pd.DataFrame:
    store = 1
    if store == 1:
        prefix = f"mitm/android/{store_id}/"
    elif store == 2:
        prefix = f"mitm/ios/{store_id}/"
    else:
        raise ValueError(f"Invalid store: {store}")
    logger.info(f"S3 download mitm logs {store_id=}")
    s3_client = get_s3_client()
    response = s3_client.list_objects_v2(Bucket=CONFIG["s3"]["bucket"], Prefix=prefix)
    objects_data = []
    if response["KeyCount"] == 0:
        msg = f"S3 no mitm logs found for {store_id=}"
        logger.error(msg)
        raise FileNotFoundError(msg)
    for obj in response["Contents"]:
        key = obj["Key"]
        key_parts = key.split("/")
        if len(key_parts) >= 4:
            version_code = key_parts[3]
        else:
            version_code = "unknown"
        run_id = key.split("/")[-1].replace(".log", "")
        run_id = int(run_id) if run_id.isdigit() else -1
        objects_data.append(
            {
                "key": key,
                "store_id": store_id,
                "run_id": run_id,
                "version_code": version_code,
                "size": obj["Size"],
                "last_modified": obj["LastModified"],
            }
        )
    df = pd.DataFrame(objects_data)
    logger.debug(f"S3 found mitm logs: {store_id=} {df.shape[0]:,}")
    return df


def get_store_id_vc_apk_s3_keys(
    store: int, store_id: str, version_str: str, s3_config_key: str
) -> pd.DataFrame:
    if store == 1:
        prefix = f"apks/android/{store_id}/{version_str}"
        if s3_config_key == "s3thirdgate":
            prefix = f"android/{store_id}/{version_str}"
    elif store == 2:
        prefix = f"apks/ios/{store_id}/{version_str}"
        if s3_config_key == "s3thirdgate":
            prefix = f"ios/{store_id}/{version_str}"
    else:
        raise ValueError(f"Invalid store: {store}")
    logger.debug(f"S3 getting apk keys start {store_id=}")
    s3_client = get_s3_client(s3_config_key)
    response = s3_client.list_objects_v2(
        Bucket=CONFIG[s3_config_key]["bucket"], Prefix=prefix
    )
    objects_data = []
    if response["KeyCount"] == 0:
        log_msg = f"S3 no apk found for {s3_config_key=} {store_id=} {version_str=}"
        logger.error(log_msg)
        raise FileNotFoundError(log_msg)
    for obj in response["Contents"]:
        objects_data.append(
            {
                "key": obj["Key"],
                "store_id": store_id,
                "size": obj["Size"],
                "last_modified": obj["LastModified"],
            }
        )
    df = pd.DataFrame(objects_data)
    logger.info(f"S3 keys found {store_id=} {df.shape[0]:,}")
    return df


def get_store_id_apk_s3_keys(store: int, store_id: str) -> pd.DataFrame:
    if store == 1:
        prefix = f"apks/android/{store_id}/"
    elif store == 2:
        prefix = f"apks/ios/{store_id}/"
    else:
        raise ValueError(f"Invalid store: {store}")
    logger.debug(f"S3 getting apk keys start {store_id=}")
    s3_client = get_s3_client()
    response = s3_client.list_objects_v2(Bucket=CONFIG["s3"]["bucket"], Prefix=prefix)
    objects_data = []
    if response["KeyCount"] == 0:
        err_msg = f"S3 no apk found for {store_id=} any version_code"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)
    for obj in response["Contents"]:
        key_parts = obj["Key"].split("/")
        if len(key_parts) >= 4:
            version_code = key_parts[3]
        else:
            version_code = "unknown"

        objects_data.append(
            {
                "key": obj["Key"],
                "store_id": store_id,
                "version_code": version_code,
                "size": obj["Size"],
                "last_modified": obj["LastModified"],
            }
        )
    df = pd.DataFrame(objects_data)
    logger.info(f"S3 keys found {store_id=} {df.shape[0]:,}")
    return df


def download_mitm_log_by_key(key: str, filename: str) -> pathlib.Path:
    downloaded_file_path = pathlib.Path(MITM_DIR, filename)
    s3_client = get_s3_client()
    with open(downloaded_file_path, "wb") as f:
        s3_client.download_fileobj(
            Bucket=CONFIG["s3"]["bucket"],
            Key=key,
            Fileobj=f,
        )
    if not downloaded_file_path.exists():
        raise FileNotFoundError(f"{downloaded_file_path=} after download not found")
    return downloaded_file_path


def download_app_by_vc(
    store: int, store_id: str, version_str: str, s3_config_key: str
) -> tuple[pathlib.Path, str]:
    func_info = f"S3 download_app_by_vc {store_id=} {version_str=}"
    df = get_store_id_vc_apk_s3_keys(store, store_id, version_str, s3_config_key)
    if df.empty:
        err_msg = f"S3 no apk df returned {s3_config_key=} {store_id=} {version_str=}"
        logger.error(err_msg)
        raise FileNotFoundError(err_msg)
    try:
        key = df["key"].to_numpy()[0]
    except IndexError:
        logger.error(f"S3 no apk found for {store_id=} with version_code={version_str}")
        raise FileNotFoundError(
            f"S3 no apk found for {store_id=} with version_code={version_str}"
        )
    filename = key.split("/")[-1]
    extension = filename.split(".")[-1]
    if extension == "apk":
        downloaded_file_path = pathlib.Path(APKS_INCOMING_DIR, filename)
    elif extension == "xapk":
        downloaded_file_path = pathlib.Path(XAPKS_INCOMING_DIR, filename)
    elif extension == "ipa":
        downloaded_file_path = pathlib.Path(IPAS_INCOMING_DIR, filename)
    else:
        raise ValueError(f"Invalid extension: {extension}")
    logger.info(f"{func_info} {key=} to local start")
    s3_client = get_s3_client(s3_config_key)
    with open(downloaded_file_path, "wb") as f:
        s3_client.download_fileobj(
            Bucket=CONFIG[s3_config_key]["bucket"],
            Key=key,
            Fileobj=f,
        )
    if not downloaded_file_path.exists():
        raise FileNotFoundError(f"{downloaded_file_path=} after download not found")
    final_path = move_downloaded_app_to_main_dir(downloaded_file_path)
    logger.info(f"{func_info} end")
    return final_path


def download_app_by_store_id(
    store: int, store_id: str, version_str: str | None = None
) -> tuple[pathlib.Path, str]:
    func_info = f"S3 download_app_by_store_id {store_id=} {version_str=}"
    df = get_store_id_apk_s3_keys(store, store_id)
    if df.empty:
        logger.error(f"S3 no apks found for {store_id=}")
        raise FileNotFoundError(f"S3 no apks found for {store_id=}")
    df = df[~(df["version_code"] == "failed")]
    if df.empty:
        logger.error(f"S3 only has failed apk for {store_id=}, no version_code")
    final_version_str: str
    if version_str and version_str != "-1":
        df = df[df["version_code"] == version_str]
        final_version_str = version_str
        try:
            key = df["key"].to_numpy()[0]
        except IndexError:
            logger.error(
                f"S3 no apk found for {store_id=} with version_code={version_str}"
            )
            raise FileNotFoundError(
                f"S3 no apk found for {store_id=} with version_code={version_str}"
            )
    else:
        df = df.sort_values(by="version_code", ascending=False)
        final_version_str = str(df["version_code"].to_numpy()[0])
        key = df["key"].to_numpy()[0]
    filename = key.split("/")[-1]
    extension = filename.split(".")[-1]
    if extension == "apk":
        downloaded_file_path = pathlib.Path(APKS_INCOMING_DIR, filename)
    elif extension == "xapk":
        downloaded_file_path = pathlib.Path(XAPKS_INCOMING_DIR, filename)
    elif extension == "ipa":
        downloaded_file_path = pathlib.Path(IPAS_INCOMING_DIR, filename)
    else:
        raise ValueError(f"Invalid extension: {extension}")
    logger.info(f"{func_info} {key=} to local start")
    s3_client = get_s3_client()
    with open(downloaded_file_path, "wb") as f:
        s3_client.download_fileobj(
            Bucket=CONFIG["s3"]["bucket"],
            Key=key,
            Fileobj=f,
        )
    if not downloaded_file_path.exists():
        raise FileNotFoundError(f"{downloaded_file_path=} after download not found")
    final_path = move_downloaded_app_to_main_dir(downloaded_file_path)
    logger.info(f"{func_info} end")
    return final_path, final_version_str


def download_s3_app_by_key(
    s3_key: str,
) -> pathlib.Path:
    func_info = "S3 download_s3_file_by_key "
    filename = s3_key.rsplit("/", maxsplit=1)[-1]
    extension = filename.split(".")[-1]
    if extension == "apk":
        local_path = pathlib.Path(APKS_INCOMING_DIR, filename)
    elif extension == "xapk":
        local_path = pathlib.Path(XAPKS_INCOMING_DIR, filename)
    elif extension == "ipa":
        local_path = pathlib.Path(IPAS_INCOMING_DIR, filename)
    else:
        raise ValueError(f"Invalid extension: {extension}")
    logger.info(f"{func_info} {s3_key=} to local start")
    s3_client = get_s3_client()
    with open(local_path, "wb") as f:
        s3_client.download_fileobj(
            Bucket=CONFIG["s3"]["bucket"],
            Key=s3_key,
            Fileobj=f,
        )
    if extension in ["apk", "xapk", "ipa"]:
        final_path = move_downloaded_app_to_main_dir(local_path)
    else:
        final_path = local_path
    logger.info(f"{func_info} end")
    return final_path


def get_s3_dirs_by_prefix(bucket: str, prefix: str) -> list[str]:
    """Return a list of S3 directories (prefixes) under the given prefix."""
    s3 = get_s3_client()
    continuation_token = None
    all_dirs = []
    while True:
        params = {
            "Bucket": bucket,
            "Prefix": prefix,
            "Delimiter": "/",
        }
        if continuation_token:
            params["ContinuationToken"] = continuation_token
        response = s3.list_objects_v2(**params)
        for cp in response.get("CommonPrefixes", []):
            all_dirs.append(cp["Prefix"])
        if response.get("IsTruncated"):
            continuation_token = response.get("NextContinuationToken")
        else:
            break
    return all_dirs


def list_s3_objects_with_metadata(
    bucket: str, prefix: str, s3_client: str = "s3"
) -> list[dict]:
    """Return all S3 objects under prefix with their Key, Size and LastModified."""
    s3 = get_s3_client(s3_client)
    paginator = s3.get_paginator("list_objects_v2")
    objects = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects.extend(page.get("Contents", []))
    return objects


def get_parquet_paths_by_prefix(bucket: str, prefix: str) -> list[str]:

    s3 = get_s3_client()
    continuation_token = None
    all_parquet_paths = []
    while True:
        params = {
            "Bucket": bucket,
            "Prefix": prefix,
            "MaxKeys": 1000,
        }
        if continuation_token:
            params["ContinuationToken"] = continuation_token
        response = s3.list_objects_v2(**params)
        # Extract parquet paths from this page
        if "Contents" in response:
            parquet_paths = [
                f"s3://{bucket}/{obj['Key']}"
                for obj in response["Contents"]
                if obj["Key"].endswith(".parquet")
            ]
            all_parquet_paths += parquet_paths
        if "NextContinuationToken" in response:
            continuation_token = response["NextContinuationToken"]
        else:
            break
    return all_parquet_paths


def get_s3_objects_metadata(
    bucket: str, s3_paths: list[str], key_name: str = "s3"
) -> dict[str, dict]:
    """Return metadata (etag, size) for the given list of `s3://{bucket}/key` paths.

    Returns a mapping from the full s3:// path to a dict with keys `etag` and `size`.
    """
    s3 = get_s3_client(key_name)
    prefix = f"s3://{bucket}/"
    metas: dict[str, dict] = {}
    for path in s3_paths:
        if path.startswith(prefix):
            key = path[len(prefix) :]
        elif path.startswith("s3://"):
            # Different bucket or absolute path — strip scheme
            key = path.split("/", 3)[-1]
        else:
            key = path
        try:
            head = s3.head_object(Bucket=bucket, Key=key)
            metas[path] = {
                "etag": head.get("ETag"),
                "size": head.get("ContentLength"),
            }
        except ClientError:
            metas[path] = {"etag": None, "size": None}
    return metas


def filter_unprocessed_s3_files(
    parquet_paths: list[str], pipeline_name: str, pgdb: PostgresEngine
) -> list[str]:
    """Return paths that have NOT been successfully completed for the pipeline.

    Uses the `s3_processed_files` table to filter out already-completed files.
    """
    if not parquet_paths:
        return []

    sql = text("""
        SELECT file_path 
        FROM s3_processed_files 
        WHERE pipeline_name = :pipeline_name 
          AND file_path = ANY(:parquet_paths) 
          AND status = 'completed'
        """)

    with pgdb.engine.begin() as conn:
        res = conn.execute(
            sql, {"pipeline_name": pipeline_name, "parquet_paths": list(parquet_paths)}
        )
        completed_set = {row[0] for row in res.fetchall()}

    return [path for path in parquet_paths if path not in completed_set]


def record_s3_file_status(
    pipeline_name: str,
    file_path: str | list[str],
    status: str,
    pgdb: PostgresEngine,
    row_count: int | None = None,
    error_message: str | None = None,
    e_tag: str | None = None,
    file_size_bytes: int | None = None,
) -> None:
    """Insert or update a row in `s3_processed_files` recording processing outcome.

    Uses `upsert_df` to perform an idempotent upsert for the given pipeline/file.
    """
    cols = {
        "pipeline_name": pipeline_name,
        "file_path": file_path,
        "status": status,
        "row_count": row_count,
        "error_message": error_message,
        "e_tag": e_tag,
        "file_size_bytes": file_size_bytes,
    }
    if type(file_path) is list:
        df = pd.DataFrame(cols)
    else:
        df = pd.DataFrame([cols])
    insert_cols = [c for c in df.columns]
    upsert_df(
        df=df,
        table_name="s3_processed_files",
        pgdb=pgdb,
        key_columns=["pipeline_name", "file_path"],
        insert_columns=insert_cols,
        on_conflict_update=True,
    )
    logger.info(f"Recorded s3 status {pipeline_name=} {status=}")


def ensure_wt0_rule_at_top(iptables_cmd: str) -> None:
    """
    Ensure '-o wt0 -j ACCEPT' is the first rule in the OUTPUT chain.

    Does nothing if the exact rule is already at position 1.
    """
    check_cmd = [
        "sudo",
        iptables_cmd,
        "-C",
        "OUTPUT",
        "1",
        "-o",
        "wt0",
        "-j",
        "ACCEPT",
    ]

    insert_cmd = [
        "sudo",
        iptables_cmd,
        "-I",
        "OUTPUT",
        "1",
        "-o",
        "wt0",
        "-j",
        "ACCEPT",
    ]

    result = subprocess.run(
        check_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    if result.returncode == 0:
        logger.info("%s: wt0 ACCEPT rule is already at position 1.", iptables_cmd)
        return

    subprocess.run(
        insert_cmd,
        check=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    logger.info("%s: inserted wt0 ACCEPT rule at position 1.", iptables_cmd)


def set_iptables_rule_for_wt0() -> None:
    ensure_wt0_rule_at_top("iptables-legacy")
    ensure_wt0_rule_at_top("iptables")


def download_app_to_local(
    store: int,
    store_id: str,
    version_str: str | None = None,
) -> tuple[pathlib.Path, str | None]:
    """Return a local app package path, downloading from S3 when needed.

    If the app already exists locally, that path is returned immediately.
    Otherwise, the app is downloaded for the requested store/store_id and moved
    into the main local package directory.

    Returns:
        A tuple of (local_file_path, resolved_version_str). The version may be
        None when an existing local file is reused and no version was provided.
    """
    if version_str:
        s3_config_keys = ["s3", "s3thirdgate"]
        myregion = CONFIG["s3"].get("use_region", "loki")
        if "thirdgate" in myregion:
            s3_config_keys = s3_config_keys[::-1]
        for s3_config_key in s3_config_keys:
            try:
                file_path = download_app_by_vc(
                    store, store_id, version_str, s3_config_key
                )
            except FileNotFoundError:
                logger.warning(
                    f"Not found: {s3_config_key=} {store_id=} {version_str=}"
                )
                file_path = None
                pass
            if file_path:
                logger.info(
                    f"Downloaded {store_id=} {version_str=} from {s3_config_key=}"
                )
                return file_path, version_str
    else:
        file_path = get_local_file_path(store, store_id)
        if file_path:
            logger.info(f"{store_id=} app already downloaded")
            return file_path, version_str
        file_path, version_str = download_app_by_store_id(
            store=store, store_id=store_id, version_str=version_str
        )
    if file_path is None:
        raise FileNotFoundError(f"{store_id=} no file found")
    return file_path, version_str


def creative_exists_in_s3(md5_hash: str, extension: str) -> bool:
    """Check if a creative already exists in S3 (fast)."""

    hash_prefix = md5_hash[0:3]
    s3_key = f"creatives/raw/{hash_prefix}/{md5_hash}.{extension}"
    s3_client = get_s3_client()
    try:
        s3_client.head_object(Bucket=CONFIG["s3"]["bucket"], Key=s3_key)
        return True
    except ClientError as e:
        # Check if it's a 404 (not found) error
        if e.response["Error"]["Code"] == "404":
            return False
        # Re-raise other errors (permissions, etc.)
        raise


def get_duckdb_connection(s3_config_key: str) -> duckdb.DuckDBPyConnection:
    s3_region = CONFIG[s3_config_key]["region_name"]
    # DuckDB uses S3 endpoint url
    endpoint = get_s3_endpoint(s3_config_key)
    duckdb_con = duckdb.connect()
    if "http://" in endpoint:
        duckdb_con.execute("SET s3_use_ssl=false;")
        endpoint = endpoint.replace("http://", "")
    elif "https://" in endpoint:
        endpoint = endpoint.replace("https://", "")
    duckdb_con.execute("INSTALL httpfs; LOAD httpfs;")
    duckdb_con.execute(f"SET s3_region='{s3_region}';")
    duckdb_con.execute(f"SET s3_endpoint='{endpoint}';")
    duckdb_con.execute("SET s3_url_style='path';")
    # S3 curl compatibility mode controls the glob expansions
    duckdb_con.execute("SET s3_url_compatibility_mode=false;")
    duckdb_con.execute("SET threads = 4;")
    duckdb_con.execute("SET memory_limit='9GB'")
    duckdb_con.execute(
        f"SET s3_access_key_id='{CONFIG[s3_config_key]['access_key_id']}';"
    )
    duckdb_con.execute(
        f"SET s3_secret_access_key='{CONFIG[s3_config_key]['secret_key']}';"
    )
    duckdb_con.execute(f"SET temp_directory = '{TMP_DIR}';")
    duckdb_con.execute("SET preserve_insertion_order = false;")
    return duckdb_con


def pg_db_uri():
    """Return a DuckDB Postgres connection URI string for the configured database."""
    db_config = CONFIG["madrone"]
    user = db_config["db_user"]
    password = db_config["db_password"]
    host = db_config["host"]
    database = db_config["db"]
    return f"dbname={database} host={host} user={user} password={password}"


def stream_duckdb_tsv(query: str, setup_sql: str | None = None) -> Iterable[str]:
    """Executes a DuckDB query and streams TSV string chunks for Postgres COPY.

    ``setup_sql`` may contain extra statements (e.g. ``ATTACH``-ing Postgres)
    that must run on the same connection before ``query``.
    """
    import pyarrow.csv as pa_csv

    with get_duckdb_connection("s3") as duckdb_con:
        if setup_sql:
            for stmt in (s.strip() for s in setup_sql.split(";") if s.strip()):
                duckdb_con.execute(stmt)
        relation = duckdb_con.sql(query)
        record_batch_reader = relation.fetch_arrow_reader(batch_size=100_000)

        write_options = pa_csv.WriteOptions(
            include_header=False,
            delimiter="\t",
        )

        for batch in record_batch_reader:
            out_stream = io.BytesIO()
            pa_csv.write_csv(batch, out_stream, write_options=write_options)

            chunk_str = out_stream.getvalue().decode("utf-8")

            lines = chunk_str.split("\n")
            fixed_lines = []
            for line in lines:
                if not line:
                    continue
                fields = line.split("\t")
                fields = [f if f != "" else "\\N" for f in fields]
                fixed_lines.append("\t".join(fields))
            chunk_str = "\n".join(fixed_lines) + ("\n" if fixed_lines else "")
            yield chunk_str


S3_CLIENTS: dict = {}

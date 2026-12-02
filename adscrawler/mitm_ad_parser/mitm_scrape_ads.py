import datetime
import subprocess
import time
import urllib
from concurrent.futures import ProcessPoolExecutor
from typing import Any

import numpy as np
import pandas as pd

from adscrawler.config import CREATIVE_THUMBS_DIR, get_logger
from adscrawler.dbcon.connection import PostgresEngine, get_db_connection
from adscrawler.dbcon.queries import (
    get_failed_mitm_logs,
    log_creative_scan_results,
    query_all_domains,
    query_api_calls_for_mitm_uuids,
    query_api_calls_to_creative_scan,
    query_creative_records,
    upsert_df,
)
from adscrawler.mitm_ad_parser.creative_processor import (
    get_phash,
    store_creative_and_thumb_to_local,
)
from adscrawler.mitm_ad_parser.mitm_logs import get_mitm_df
from adscrawler.mitm_ad_parser.network_parsers import (
    parse_creative_request,
    parse_sent_video_df,
)
from adscrawler.mitm_ad_parser.utils import log_messages_to_df
from adscrawler.process.storage import (
    creative_exists_in_s3,
    get_store_id_mitm_s3_keys,
    upload_ad_creative_to_s3,
)

logger = get_logger(__name__, "mitm_scrape_ads")

# Global variable to store the worker's database connection
_worker_db_connection = None

IGNORE_CREATIVE_IDS = ["privacy", "google_play_icon_grey_2022", "favicon"]
IGNORE_CREATIVE_HOST_TLDS = ["digitaloceanspaces.com"]


class _WorkerContext:
    db_connection = None


def find_sent_video_df(
    df: pd.DataFrame, row: pd.Series, video_id: str
) -> pd.DataFrame | None:
    """Retrieves DataFrame rows containing the specified video ID from the given DataFrame."""
    sent_video_df = df[
        (df["response_text"].astype(str).str.contains(video_id, regex=False))
        & (df["called_at"] <= row.called_at)
    ].copy()
    if sent_video_df.empty:
        sent_video_df = df[
            (df["response_text"].astype(str).str.contains(video_id, regex=False))
        ].copy()
    if sent_video_df.empty:
        return None
    if sent_video_df.shape[0] > 1:
        logger.debug(f"Multiple responses for {video_id=}")
    return sent_video_df


def get_video_id(row: pd.Series) -> str:
    """Extracts video ID from URL based on the ad network domain."""
    if not row["tld_url"] or not isinstance(row["tld_url"], str):
        # Likely IP address or other non-URL
        return ""
    if "2mdn" in row["tld_url"]:
        if "/id/" in row["url"]:
            url_parts = urllib.parse.urlparse(row["url"])
            video_id = url_parts.path.split("/id/")[1].split("/")[0]
        elif "simgad" in row["url"]:
            video_id = row["url"].split("/")[-1]
        else:
            url_parts = urllib.parse.urlparse(row["url"])
            video_id = url_parts.path.split("/")[-1]
    elif "googlevideo" in row["tld_url"]:
        url_parts = urllib.parse.urlparse(row["url"])
        query_params = urllib.parse.parse_qs(url_parts.query)
        video_id = query_params["ei"][0]
    elif row["tld_url"] == "unity3dusercontent.com":
        # this isn't the video name, but the id of the content as the name is the quality
        video_id = row["url"].split("/")[-2]
    elif row["tld_url"] == "adcolony.com":
        video_id = row["url"].split("/")[-2]
        if len(video_id) < 10:
            video_id = row["url"].split("/")[-1]
    elif "bigabidserv.com" in row["tld_url"]:
        video_id = row["url"].split("/")[-1]
        if "." in video_id:
            video_id = video_id.split(".")[0]
    elif "yandex.net" in row["tld_url"]:
        # /id123/orig
        video_id = row["url"].split("/")[-2]
    else:
        url_parts = urllib.parse.urlparse(row["url"])
        video_id = url_parts.path.split("/")[-1]
    return video_id


def attribute_creatives(
    df: pd.DataFrame,
    pub_store_id: str,
    run_id: int,
    pgdb: PostgresEngine,
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Attributes creative content to advertisers by analyzing ad network responses."""
    log_info = f"{pub_store_id=} {run_id=} attribute_creatives"
    error_messages = []
    adv_creatives = []
    creatives = df[(df["is_creative"]) & (df["tld_url"].notna())].copy()
    creatives["video_id"] = creatives.apply(get_video_id, axis=1)
    creatives = creatives.drop_duplicates(subset=["video_id", "response_size_bytes"])
    row_count = creatives.shape[0]
    sent_video_cache = {}
    parse_results_cache = {}
    i = 0
    for _i, row in creatives.iterrows():
        i += 1
        if not row["tld_url"]:
            error_msg = "Host tld_url is empty"
            row["error_msg"] = error_msg
            error_messages.append(row)
            continue
        host_ad_network_tld = row["tld_url"]
        video_id = row["video_id"]
        if len(video_id) < 4:
            error_msg = "Bad creative parsing video ID is too short"
            logger.info(f"{log_info} {error_msg} for {row['tld_url']} {video_id=}")
            row["error_msg"] = error_msg
            error_messages.append(row)
        file_extension = row["file_extension"]
        if (
            video_id in IGNORE_CREATIVE_IDS
            or host_ad_network_tld in IGNORE_CREATIVE_HOST_TLDS
        ):
            logger.info(
                f"{log_info} Ignoring {host_ad_network_tld} {video_id[0:16]}..."
            )
            continue
        if video_id in sent_video_cache:
            sent_video_df = sent_video_cache[video_id]
            found_ad_infos, found_error_messages = parse_results_cache[video_id]
            logger.debug(f"{log_info} Cache hit for {video_id}")
        else:
            if len(video_id) < 5:
                # Too short video ids cause false positives and slow downs
                sent_video_df = None
            else:
                logger.info(
                    f"{log_info} Processing {i}/{row_count} {host_ad_network_tld} {video_id=}"
                )
                sent_video_df = find_sent_video_df(df, row, video_id)
            if sent_video_df is None or sent_video_df.empty:
                error_msg = (
                    f"No requests found as source for {row['tld_url']} {video_id=}"
                )
                row["error_msg"] = error_msg
                error_messages.append(row)
                # Send the row itself to check for advertiser there
                ad_info, error_msg = parse_creative_request(row, pgdb)
                found_ad_infos = [ad_info]
                if error_msg:
                    row_copy = row.copy()
                    row_copy["error_msg"] = error_msg
                    found_error_messages = [row_copy]
                else:
                    found_error_messages = []
            else:
                sent_video_df["pub_store_id"] = pub_store_id
                found_ad_infos, found_error_messages = parse_sent_video_df(
                    row, pub_store_id, sent_video_df, pgdb, video_id
                )
            sent_video_cache[video_id] = sent_video_df
            parse_results_cache[video_id] = (found_ad_infos, found_error_messages)
        for found_error_message in found_error_messages:
            row_copy = row.copy()
            row_copy["error_msg"] = found_error_message["error_msg"]
            error_messages.append(row_copy)
        found_ad_infos = [
            x
            for x in found_ad_infos
            if x["adv_store_id"] is not None
            or x["advertiser_store_app_ids"] is not None
            or (x["init_tld"] is not None and x["init_tld"] != host_ad_network_tld)
        ]
        found_advs = list(
            set(
                [
                    x["adv_store_id"]
                    for x in found_ad_infos
                    if x["adv_store_id"] is not None
                ]
            )
        )
        # Collect all resolved DB IDs from advertiser_store_app_ids across ad_infos
        all_multi_adv_db_ids = []
        for x in found_ad_infos:
            if x["advertiser_store_app_ids"]:
                all_multi_adv_db_ids.extend(x["advertiser_store_app_ids"])
        all_multi_adv_db_ids = (
            list(set(all_multi_adv_db_ids)) if all_multi_adv_db_ids else None
        )
        mmp_tlds = [
            x["mmp_tld"] for x in found_ad_infos if x["found_mmp_urls"] is not None
        ]
        mmp_tlds = list(set([x for x in mmp_tlds if x is not None]))
        mmp_tld = None
        if len(mmp_tlds) > 0:
            mmp_tld = mmp_tlds[0]
            if len(mmp_tlds) > 1:
                error_msg = "Multiple mmp_urls"
                logger.error(f"{log_info} {error_msg} for {row['tld_url']} {video_id}")
                row["error_msg"] = error_msg
                error_messages.append(row)
        if len(found_advs) > 1 or (len(found_advs) >= 1 and all_multi_adv_db_ids):
            # Multiple confident advs, or mix of confident + uncertain.
            # Merge all resolved DB IDs into a single list for weak attribution.
            confident_db_ids = []
            for x in found_ad_infos:
                if x["adv_store_app_id"]:
                    confident_db_ids.append(x["adv_store_app_id"])
            merged_ids = list(set(confident_db_ids + (all_multi_adv_db_ids or [])))
            error_msg = "Found potential app! Multiple adv_store_id"
            logger.error(f"{log_info} {error_msg} for {row['tld_url']} {video_id}")
            row["error_msg"] = error_msg
            error_messages.append(row)
            adv_store_id = None
            adv_store_app_id = None
            adv_store_app_ids = merged_ids if merged_ids else None
        elif len(found_advs) == 1:
            adv_store_id = found_advs[0]
            adv_store_app_ids_for_single = [
                x["adv_store_app_id"]
                for x in found_ad_infos
                if x["adv_store_app_id"] is not None
            ]
            adv_store_app_id = (
                adv_store_app_ids_for_single[0]
                if adv_store_app_ids_for_single
                else None
            )
            adv_store_app_ids = None
        elif all_multi_adv_db_ids:
            # No confident single adv, only multi-adv entries
            error_msg = "Found potential app! Multiple adv_store_id"
            logger.error(f"{log_info} {error_msg} for {row['tld_url']} {video_id}")
            row["error_msg"] = error_msg
            error_messages.append(row)
            adv_store_id = None
            adv_store_app_id = None
            adv_store_app_ids = all_multi_adv_db_ids
        else:
            error_msg = f"No adv_store_id found for {row['tld_url']} {video_id=}"
            row["error_msg"] = error_msg
            error_messages.append(row)
            adv_store_id = None
            adv_store_app_id = None
            adv_store_app_ids = None
        found_mmp_urls = [
            x["found_mmp_urls"]
            for x in found_ad_infos
            if x["found_mmp_urls"] is not None
        ]
        found_mmp_urls = list(
            set([item for sublist in found_mmp_urls for item in sublist])
        )
        found_ad_network_tlds = [
            x["found_ad_network_tlds"]
            for x in found_ad_infos
            if x["found_ad_network_tlds"] is not None
        ]
        found_ad_network_tlds = list(
            set([item for sublist in found_ad_network_tlds for item in sublist])
        )
        click_url_ids = [
            x["click_url_ids"] for x in found_ad_infos if x["click_url_ids"] is not None
        ]
        click_url_ids = list(
            set([item for sublist in click_url_ids for item in sublist])
        )
        try:
            logger.info(f"{log_info} store creatives")
            md5_hash = store_creative_and_thumb_to_local(
                row,
                file_extension=file_extension,
            )
        except Exception:
            error_msg = "Found potential creative but failed to store!"
            logger.error(f"{log_info} {error_msg}")
            row["error_msg"] = error_msg
            error_messages.append(row)
            continue
        try:
            phash = get_phash(
                md5_hash=md5_hash,
                file_extension=file_extension,
                pgdb=pgdb,
            )
        except Exception:
            error_msg = "Found potential creative but failed to compute phash"
            logger.error(f"{log_info} {error_msg} for {row['tld_url']} {video_id}")
            row["error_msg"] = error_msg
            error_messages.append(row)
            continue
        if phash is None:
            error_msg = "Found potential creative but failed to compute phash"
            logger.error(f"{log_info} {error_msg} for {row['tld_url']} {video_id}")
            row["error_msg"] = error_msg
            error_messages.append(row)
            continue
        init_tlds = list(set([x["init_tld"] for x in found_ad_infos]))
        if len(init_tlds) == 0:
            init_tld = None
            error_msg = "No initial domain found"
            row["error_msg"] = error_msg
            error_messages.append(row)
        elif len(init_tlds) > 1:
            error_msg = "Multiple initial domains found, perhaps log both?"
            logger.error(f"{log_info} {error_msg} for {row['tld_url']} {video_id}")
            row["error_msg"] = error_msg
            error_messages.append(row)
            continue
        else:
            init_tld = init_tlds[0]
        advertiser_domain_tlds = {
            tld
            for x in found_ad_infos
            if x["advertiser_domain_tlds"] is not None
            for tld in x["advertiser_domain_tlds"]
        }
        excluded_advertiser_tlds = set(found_ad_network_tlds)
        excluded_advertiser_tlds.update(
            tld for tld in (host_ad_network_tld, init_tld) if tld is not None
        )
        advertiser_domain_tlds.difference_update(excluded_advertiser_tlds)
        advertiser_domain_tld = (
            next(iter(advertiser_domain_tlds))
            if len(advertiser_domain_tlds) == 1
            else None
        )
        adv_creatives.append(
            {
                "mitm_uuid": row["mitm_uuid"],
                "pub_store_id": pub_store_id,
                "md5_hash": md5_hash,
                "host_ad_network_tld": host_ad_network_tld,
                "creative_initial_domain_tld": init_tld,
                "advertiser_domain_tld": advertiser_domain_tld,
                "click_url_ids": click_url_ids,
                "adv_store_id": adv_store_id,
                "advertiser_store_app_id": adv_store_app_id,
                "advertiser_store_app_ids": adv_store_app_ids,
                "mmp_urls": found_mmp_urls,
                "found_ad_network_tlds": found_ad_network_tlds,
                "mmp_tld": mmp_tld,
                "phash": phash,
                "file_extension": file_extension,
            }
        )
        logger.debug(
            f"{log_info} {i}/{row_count}: {host_ad_network_tld} adv={adv_store_id} init_tld={init_tld}"
        )
    adv_creatives_df = pd.DataFrame(adv_creatives)
    if adv_creatives_df.empty:
        msg = (
            f"No matched for creatives {pub_store_id}, {len(error_messages)} unmatched"
        )
        logger.warning(f"{log_info} {msg}")
    return adv_creatives_df, error_messages


def upload_creatives_to_s3(adv_creatives_df: pd.DataFrame) -> None:
    """Uploads creative files to S3, checking for existing files to avoid duplicates."""
    for _i, row in adv_creatives_df.iterrows():
        md5_hash = row["md5_hash"]
        extension = row["file_extension"]
        if creative_exists_in_s3(md5_hash, extension):
            logger.debug(f"Creative {row['md5_hash']} already in S3")
            continue
        upload_ad_creative_to_s3(
            md5_hash=row["md5_hash"],
            extension=row["file_extension"],
        )
        logger.info(f"Uploaded {row['md5_hash']} to S3")


def get_domains(
    creative_records_df: pd.DataFrame,
    pgdb: PostgresEngine,
) -> pd.DataFrame:
    """Gets ad domains and then adds missing ad domains to the database and returns updated domain DataFrame."""
    domains_df = query_all_domains(pgdb=pgdb).rename(columns={"id": "domain_id"})
    # For mapping we only want the mapped domains
    domains_df = domains_df[~domains_df["domain_id"].isna()].copy()
    domains_df["domain_id"] = domains_df["domain_id"].astype(int)
    check_cols = [
        "creative_initial_domain_tld",
        "host_ad_network_tld",
        "advertiser_domain_tld",
    ]
    for col in check_cols:
        missing_ad_domains = creative_records_df[
            (~creative_records_df[col].isin(domains_df["domain_name"]))
            & (creative_records_df[col].notna())
        ]
        if not missing_ad_domains.empty:
            new_ad_domains = (
                missing_ad_domains[[col]]
                .drop_duplicates()
                .rename(columns={col: "domain_name"})
            )
            new_ad_domains = upsert_df(
                table_name="domains",
                df=new_ad_domains,
                insert_columns=["domain_name"],
                key_columns=["domain_name"],
                pgdb=pgdb,
                return_rows=True,
            )
            domains_df = pd.concat(
                [
                    new_ad_domains[["id", "domain_name"]].rename(
                        columns={"id": "domain_id"}
                    ),
                    domains_df,
                ]
            )
    return domains_df


def add_additional_domain_id_column(
    creative_records_df: pd.DataFrame, ad_domains_df: pd.DataFrame
) -> pd.DataFrame:
    """Adds additional ad domain IDs column by exploding and merging domain lists."""
    cr = creative_records_df.copy()
    # Ensure missing values in the list column become empty lists
    cr["found_ad_network_tlds"] = cr["found_ad_network_tlds"].apply(
        lambda x: x if isinstance(x, list) else []
    )
    # Explode and keep the original row index in a column
    exploded = (
        cr.explode("found_ad_network_tlds")
        .reset_index()
        .rename(columns={"index": "orig_idx"})
    )
    # Merge on the exploded domain value
    merged = exploded.merge(
        ad_domains_df[["domain_name", "domain_id"]],
        left_on="found_ad_network_tlds",
        right_on="domain_name",
        how="left",
    )
    # Group back the matching ids by the original row index
    grouped = merged.groupby("orig_idx")["domain_id"].apply(
        lambda ids: [int(i) for i in ids.dropna().unique()]
    )
    # Ensure every original row has an entry (empty list if no matches)
    grouped = grouped.reindex(cr.index, fill_value=[])
    # Assign back (aligned by index)
    cr["additional_ad_domain_ids"] = grouped.to_numpy()
    return cr


def make_creative_records_df(
    adv_creatives_df: pd.DataFrame,
    assets_df: pd.DataFrame,
    pgdb: PostgresEngine,
) -> pd.DataFrame:
    """Creates creative records DataFrame with domain IDs and asset relationships."""
    creative_records_df = adv_creatives_df.merge(
        assets_df[["md5_hash", "creative_asset_id"]],
        on="md5_hash",
        how="left",
        validate="m:1",
    )
    api_calls_df = query_api_calls_for_mitm_uuids(
        pgdb=pgdb,
        mitm_uuids=adv_creatives_df["mitm_uuid"].astype(str).tolist(),
    )
    creative_records_df = creative_records_df.merge(
        api_calls_df[["api_call_id", "mitm_uuid"]],
        on=["mitm_uuid"],
        how="left",
        validate="1:1",
    )
    domains_df = get_domains(creative_records_df, pgdb)
    creative_records_df = add_additional_domain_id_column(
        creative_records_df, domains_df
    )
    domain_id_map = domains_df.set_index("domain_name")["domain_id"]
    creative_records_df["creative_host_domain_id"] = creative_records_df[
        "host_ad_network_tld"
    ].map(domain_id_map)
    creative_records_df["creative_initial_domain_id"] = creative_records_df[
        "creative_initial_domain_tld"
    ].map(domain_id_map)
    creative_records_df["mmp_domain_id"] = creative_records_df["mmp_tld"].map(
        domain_id_map
    )
    creative_records_df["advertiser_domain_id"] = creative_records_df[
        "advertiser_domain_tld"
    ].map(domain_id_map)
    creative_records_df = creative_records_df[
        [
            "api_call_id",
            "creative_asset_id",
            "creative_host_domain_id",
            "creative_initial_domain_id",
            "advertiser_store_app_id",
            "advertiser_domain_id",
            "mmp_domain_id",
            "mmp_urls",
            "additional_ad_domain_ids",
            "click_url_ids",
            "advertiser_store_app_ids",
        ]
    ]
    # Nullable IDs, watch out for Int64
    check_cols = [
        "creative_initial_domain_id",
        "mmp_domain_id",
        "advertiser_store_app_id",
        "advertiser_domain_id",
        "mmp_domain_id",
    ]
    for col in check_cols:
        creative_records_df[col] = np.where(
            creative_records_df[col].isna(), None, creative_records_df[col]
        )
    # Handle nullable array column: convert empty lists or NaN to None
    creative_records_df["advertiser_store_app_ids"] = creative_records_df[
        "advertiser_store_app_ids"
    ].apply(lambda x: x if isinstance(x, list) and len(x) > 0 else None)
    return creative_records_df


def parse_store_id_mitm_log(
    pub_store_id: str,
    run_id: int,
    pgdb: PostgresEngine,
) -> list[dict[str, Any]]:
    """Parses MITM log for a specific store ID and processes creative content."""
    log_info = f"{pub_store_id=} {run_id=} parse mitm"
    started_at = time.perf_counter()
    logger.info(f"{log_info} start")
    df, error_message = get_mitm_df(pub_store_id, run_id, pgdb)
    elapsed_log = f"elapsed={time.perf_counter() - started_at:.2f}s"
    if error_message:
        logger.error(error_message)
        elapsed_log = f"elapsed={time.perf_counter() - started_at:.2f}s"
        logger.info(f"{log_info} end {elapsed_log} status=get_mitm_df_error")
        error_message_info = {
            "run_id": run_id,
            "pub_store_id": pub_store_id,
            "error_msg": error_message,
        }
        return [error_message_info]
    elapsed_log = f"elapsed={time.perf_counter() - started_at:.2f}s"
    logger.info(f"{log_info} {elapsed_log} mitm api_calls={df.shape[0]}")
    adv_creatives_df, error_messages = attribute_creatives(
        df, pub_store_id, run_id, pgdb
    )
    elapsed_log = f"elapsed={time.perf_counter() - started_at:.2f}s"
    logger.info(f"{log_info} {elapsed_log} attributed={adv_creatives_df.shape[0]}")
    if adv_creatives_df.empty:
        if len(error_messages) == 0:
            error_msg = "No creatives or errors"
        else:
            error_msg = "No creatives found"
        elapsed_log = f"elapsed={time.perf_counter() - started_at:.2f}s"
        logger.info(f"{log_info} end {elapsed_log} status={error_msg}")
        row = {
            "run_id": run_id,
            "pub_store_id": pub_store_id,
            "error_msg": error_msg,
        }
        error_messages.append(row)
        return error_messages
    else:
        msg = "Success found creatives!"
        row = {
            "run_id": run_id,
            "pub_store_id": pub_store_id,
            "error_msg": msg,
        }
        error_messages.append(row)
    assets_df = adv_creatives_df[
        ["md5_hash", "file_extension", "phash"]
    ].drop_duplicates()
    logger.info(f"{log_info} storing {assets_df.shape[0]} creative assets")
    assets_df = upsert_df(
        assets_df,
        table_name="creative_assets",
        pgdb=pgdb,
        key_columns=["md5_hash"],
        insert_columns=["md5_hash", "file_extension", "phash"],
        return_rows=True,
    )
    assets_df = assets_df.rename(columns={"id": "creative_asset_id"})
    creative_records_df = make_creative_records_df(adv_creatives_df, assets_df, pgdb)
    key_columns = ["api_call_id"]
    creative_records_df["updated_at"] = datetime.datetime.now(tz=datetime.UTC)
    logger.info(f"{log_info} storing {creative_records_df.shape[0]} creative records")
    upsert_df(
        creative_records_df,
        table_name="creative_records",
        pgdb=pgdb,
        key_columns=key_columns,
        insert_columns=key_columns
        + [
            "creative_asset_id",
            "creative_initial_domain_id",
            "creative_host_domain_id",
            "advertiser_store_app_id",
            "advertiser_domain_id",
            "mmp_domain_id",
            "click_url_ids",
            "additional_ad_domain_ids",
            "mmp_urls",
            "advertiser_store_app_ids",
            "updated_at",
        ],
    )
    elapsed_log = f"elapsed={time.perf_counter() - started_at:.2f}s"
    final_log = (
        f"creative_records={creative_records_df.shape[0]:,} "
        f"assets={assets_df.shape[0]:,} errors={len(error_messages)}"
    )
    logger.info(f"{log_info} end {elapsed_log} {final_log}")
    upload_creatives_to_s3(assets_df)
    return error_messages


def parse_all_runs_for_store_id(pub_store_id: str, pgdb: PostgresEngine) -> None:
    """Parses all MITM runs for a store ID and logs results to database."""
    mitms = get_store_id_mitm_s3_keys(store_id=pub_store_id)
    for _i, mitm in mitms.iterrows():
        run_id = mitm["run_id"]
        try:
            error_messages = parse_store_id_mitm_log(pub_store_id, run_id, pgdb)
        except Exception:
            error_msg = "CRITICAL uncaught error"
            logger.exception(f"{error_msg}")
            row = {
                "run_id": run_id,
                "pub_store_id": pub_store_id,
                "error_msg": error_msg,
            }
            error_messages = [row]
        if len(error_messages) == 0:
            continue
        d = [x for x in error_messages if type(x) is dict]
        s = [x for x in error_messages if type(x) is pd.Series]
        error_msg_df = pd.concat([pd.DataFrame(d), pd.DataFrame(s)], ignore_index=True)
        mycols = [
            x
            for x in error_msg_df.columns
            if x
            in [
                "url",
                "tld_url",
                "path",
                "content_type",
                "run_id",
                "pub_store_id",
                "file_extension",
                "creative_size",
                "error_msg",
            ]
        ]
        error_msg_df = error_msg_df[mycols]
        log_creative_scan_results(error_msg_df, pgdb)


def _init_worker():
    """Initialize worker process with a database connection that will be reused."""
    _WorkerContext.db_connection = get_db_connection()
    logger.info("Worker initialized with database connection")


def _process_single_mitm_log(row: pd.Series) -> dict:
    """Worker function to process a single MITM log in parallel."""
    pub_store_id = row["store_id"]
    run_id = row["run_id"]

    try:
        error_messages = parse_store_id_mitm_log(
            pub_store_id, run_id, _WorkerContext.db_connection
        )
        return {
            "run_id": run_id,
            "pub_store_id": pub_store_id,
            "error_messages": error_messages,
            "success": True,
        }
    except Exception:
        error_msg = "CRITICAL uncaught error"
        logger.exception(f"{error_msg}")
        return {
            "run_id": run_id,
            "pub_store_id": pub_store_id,
            "error_messages": [
                {
                    "run_id": run_id,
                    "pub_store_id": pub_store_id,
                    "error_msg": error_msg,
                }
            ],
            "success": False,
        }


def scan_all_apps(
    pgdb: PostgresEngine,
    only_new_apps: bool = False,
    recent_months: bool = False,
    max_workers: int = 1,
    retry_failed: bool = False,
    retry_lookback_days: int = 60,
) -> None:
    """Scans all apps for creative content and uploads thumbnails to S3.

    Args:
        pgdb: Database connection.
        only_new_apps: If True, only scan apps not yet processed.
        recent_months: If True, only scan recent MITM logs.
        max_workers: Number of parallel worker processes.
        retry_failed: If True, scan only previously failed MITM logs.
        retry_lookback_days: Lookback days for failed logs (used when retry_failed=True).
    """
    if retry_failed:
        df = get_failed_mitm_logs(pgdb, lookback_days=retry_lookback_days)
        mitm_runs_to_scan = df.sort_values(
            by="last_parse_attempted_at", ascending=True
        ).reset_index(drop=True)
        # Normalize column name: get_failed_mitm_logs returns pub_store_id,
        # while the worker function expects store_id
        mitm_runs_to_scan = mitm_runs_to_scan.rename(
            columns={"pub_store_id": "store_id"}
        )
        logger.info(f"Failed MITM logs to retry: {mitm_runs_to_scan.shape[0]:,}")
    else:
        mitm_runs_to_scan = query_api_calls_to_creative_scan(
            pgdb=pgdb, recent_months=recent_months
        )
        logger.info(f"MITM logs to scan: {mitm_runs_to_scan.shape[0]:,}")

        if only_new_apps:
            creative_records = query_creative_records(pgdb=pgdb)
            mitm_runs_to_scan = mitm_runs_to_scan[
                ~mitm_runs_to_scan["run_id"]
                .astype(str)
                .isin(creative_records["run_id"].astype(str))
            ]
            logger.info(
                f"Apps to scan (limited to new apps): {mitm_runs_to_scan.shape[0]:,}"
            )

    mitms_count = mitm_runs_to_scan.shape[0]
    logger.info(f"Starting parallel processing with {max_workers} workers")

    completed = 0

    with ProcessPoolExecutor(
        max_workers=max_workers, initializer=_init_worker
    ) as executor:
        for result in executor.map(
            _process_single_mitm_log, [row for _, row in mitm_runs_to_scan.iterrows()]
        ):
            completed += 1
            run_id = result["run_id"]
            pub_store_id = result["pub_store_id"]
            log_messages = result["error_messages"]

            log_msg_df = log_messages_to_df(log_messages, run_id, pub_store_id)
            log_creative_scan_results(log_msg_df, pgdb)
            logger.info(
                f"{completed}/{mitms_count}: {pub_store_id=} {run_id=} completed"
            )

    logger.info("All MITM logs processed, syncing thumbs to S3...")
    subprocess.run(
        [
            "s3cmd",
            "sync",
            str(CREATIVE_THUMBS_DIR) + "/",
            "s3://appgoblin-data/creatives/thumbs/",
            "--acl-public",
        ],
        check=False,
    )

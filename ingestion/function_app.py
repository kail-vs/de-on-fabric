import os
import io
import json
import time
import random
import logging
import datetime
import requests

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

import azure.functions as func
from azure.storage.blob import BlobServiceClient, ContentSettings


app = func.FunctionApp()

CG_PER_PAGE = int(os.getenv("CG_PER_PAGE", "250"))
CG_PAGE = int(os.getenv("CG_PAGE", "1"))
RAW_CONTAINER = os.getenv("RAW_CONTAINER", "bronze")

COINGECKO_URL = "https://api.coingecko.com/api/v3/coins/markets"

def fetch_coingecko(per_page=250, page=1, max_attempts=3):
    params = {
        "vs_currency": "usd",
        "order": "market_cap_desc",
        "per_page": int(per_page),
        "page": int(page),
        "sparkline": "false",
        "price_change_percentage": "1h,24h,7d"
    }
    headers = {"User-Agent": "crypto-pipeline-ingest/1.0"}

    for attempt in range(1, max_attempts + 1):
        try:
            resp = requests.get(
                COINGECKO_URL,
                params=params,
                headers=headers,
                timeout=15
            )

            if resp.status_code == 429 or 500 <= resp.status_code < 600:
                raise RuntimeError(f"Transient HTTP {resp.status_code}")

            resp.raise_for_status()
            data = resp.json()

            if not isinstance(data, list):
                raise RuntimeError("Unexpected response format from CoinGecko")

            return data

        except Exception as e:
            logging.warning(f"Attempt {attempt} failed: {e}")
            if attempt == max_attempts:
                logging.exception("Max retries reached fetching CoinGecko")
                raise
            time.sleep((2 ** attempt) + random.random())

    raise RuntimeError("Unreachable fetching logic")

def create_parquet_snappy(records, ingested_at_iso):
    """
    Convert API JSON records to Parquet with Snappy compression.
    Minimal transformation to keep compute cost low.
    """
    enriched = []
    for rec in records:
        r = dict(rec)
        r["_ingested_at_utc"] = ingested_at_iso
        enriched.append(r)

    df = pd.DataFrame(enriched)

    table = pa.Table.from_pandas(
        df,
        preserve_index=False
    )

    buf = io.BytesIO()
    pq.write_table(
        table,
        buf,
        compression="snappy",
        use_dictionary=True,
        write_statistics=True
    )

    buf.seek(0)
    return buf

def upload_to_blob(container_name: str, blob_path: str, stream: io.BytesIO):
    conn_str = os.getenv("AzureWebJobsStorage")
    if not conn_str:
        raise RuntimeError("AzureWebJobsStorage not set in environment")

    blob_service = BlobServiceClient.from_connection_string(conn_str)
    blob_client = blob_service.get_blob_client(
        container=container_name,
        blob=blob_path
    )

    content_settings = ContentSettings(
        content_type="application/octet-stream"
    )

    blob_client.upload_blob(
        stream,
        overwrite=True,
        content_settings=content_settings
    )

def write_to_deadletter(error_msg: str, context: dict):
    conn_str = os.getenv("AzureWebJobsStorage")
    if not conn_str:
        logging.error("AzureWebJobsStorage not set; cannot write to deadletter")
        return

    blob_service = BlobServiceClient.from_connection_string(conn_str)
    blob_client = blob_service.get_blob_client(
        container="deadletter",
        blob=(
            "failed_ingest/"
            f"{datetime.datetime.utcnow().strftime('%Y/%m/%d/%H')}/"
            f"error_{int(time.time())}.json"
        )
    )

    payload = {
        "error": error_msg,
        "context": context,
        "timestamp_utc": datetime.datetime.utcnow().isoformat() + "Z"
    }

    try:
        blob_client.upload_blob(
            json.dumps(payload),
            overwrite=True,
            content_settings=ContentSettings(
                content_type="application/json"
            )
        )
        logging.info("Wrote failure to deadletter container")
    except Exception as e:
        logging.exception(f"Failed to write to deadletter: {e}")

@app.function_name(name="cg_ingest_timer")
@app.schedule(
    schedule="0 */5 * * * *",
    arg_name="mytimer",
    run_on_startup=False,
    use_monitor=True
)
def cg_ingest_timer(mytimer: func.TimerRequest) -> None:
    logging.info("cg_ingest_timer triggered")

    now = datetime.datetime.utcnow().replace(microsecond=0)
    ts_iso = now.isoformat() + "Z"

    y = now.strftime("%Y")
    m = now.strftime("%m")
    d = now.strftime("%d")
    H = now.strftime("%H")

    try:
        data = fetch_coingecko(
            per_page=CG_PER_PAGE,
            page=CG_PAGE
        )
    except Exception as e:
        logging.error(f"Failed to fetch data: {e}")
        write_to_deadletter(
            str(e),
            {"stage": "fetch", "page": CG_PAGE}
        )
        return

    try:
        parquet_stream = create_parquet_snappy(data, ts_iso)

        blob_name = (
            "coins_markets/"
            f"year={y}/month={m}/day={d}/hour={H}/"
            f"coins_markets_p{CG_PAGE}_"
            f"{now.strftime('%Y%m%dT%H%M%SZ')}.parquet"
        )

        upload_to_blob(
            RAW_CONTAINER,
            blob_name,
            parquet_stream
        )

        logging.info(
            f"Uploaded {len(data)} records to "
            f"{RAW_CONTAINER}/{blob_name}"
        )

    except Exception as e:
        logging.exception(f"Upload failed: {e}")
        write_to_deadletter(
            str(e),
            {
                "stage": "upload",
                "blob_name": blob_name,
                "count": len(data)
            }
        )

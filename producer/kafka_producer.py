
import os
import json
import time
import hashlib
import logging
import requests
import threading
from datetime import datetime, timezone
import tempfile
from kafka import KafkaProducer
from kafka.errors import KafkaError
from requests.exceptions import RequestException, HTTPError

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

from logging.handlers import RotatingFileHandler

class RateLimitError(HTTPError):
    """OpenSky API rate-limit response."""
    pass

# ==========================================
# CONFIGURATION
# ==========================================
CLIENT_ID = os.getenv("OPENSKY_CLIENT_ID")
CLIENT_SECRET = os.getenv("OPENSKY_CLIENT_SECRET")

TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/"
    "opensky-network/protocol/openid-connect/token"
)

API_URL = "https://opensky-network.org/api/states/all"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")


AVRO_SCHEMA = {
    "type": "record",
    "name": "OpenSkyFlight",
    "namespace": "com.opensky",
    "fields": [
        {"name": "icao24", "type": "string"},
        {"name": "callsign", "type": ["null", "string"], "default": None},
        {"name": "origin_country", "type": "string"},
        {"name": "time_position", "type": ["null", "string"], "default": None},
        {"name": "last_contact", "type": "string"},
        {"name": "longitude", "type": ["null", "string"], "default": None},
        {"name": "latitude", "type": ["null", "string"], "default": None},
        {"name": "baro_altitude", "type": ["null", "string"], "default": None},
        {"name": "on_ground", "type": "string"},
        {"name": "velocity", "type": ["null", "string"], "default": None},
        {"name": "true_track", "type": ["null", "string"], "default": None},
        {"name": "vertical_rate", "type": ["null", "string"], "default": None},
        {"name": "geo_altitude", "type": ["null", "string"], "default": None},
        {"name": "squawk", "type": ["null", "string"], "default": None},
        {"name": "spi", "type": "string"},
        {"name": "position_source", "type": "string"},
        {"name": "delivery_id", "type": "string"},
        {"name": "requested_snapshot_time", "type": "string"}
    ]
}

AVRO_SCHEMA_STR = json.dumps(AVRO_SCHEMA)



AVRO_TOPIC = os.getenv(
    "AVRO_TOPIC",
    "sales_topic_avro"
)

SCHEMA_REGISTRY_URL = os.getenv(
    "SCHEMA_REGISTRY_URL",
    "http://schema-registry:8081"
)

DLQ_RETENTION_DAYS = 7

POLL_INTERVAL = 120

RATE_LIMIT_WAIT = 300
rate_limit_wait = RATE_LIMIT_WAIT
last_failure_status = "ok"


STATE_FILE = "/data/opensky_producer_state.json"
SPOOL_DIR = "/data/opensky_spool"

WORKER_STATUS = {
    "live": {
        "status": "starting",
        "message": "Live worker starting"
    },
    "historical": {
        "status": "starting",
        "message": "Historical worker starting"
    }
}

WORKER_STATUS_LOCK = threading.Lock()

# Shared with Airflow through ./Etl
API_STATUS_FILE = "/app/api_status.json"

MAX_SAVED_CHECKPOINTS = 2000
MAX_SENT_IDS = 100000
# Separate producer heartbeat from OpenSky API status
PRODUCER_HEARTBEAT_FILE = "/app/producer_heartbeat.json"
# ==========================================
# THREAD-SAFETY LOCKS
# ==========================================

# Protect shared producer state.
STATE_LOCK = threading.RLock()

# Protect API status file writes.
API_STATUS_LOCK = threading.Lock()

# Protect snapshot ownership.

HEARTBEAT_INTERVAL = 30

producer_activity = "starting"
producer_progress_at = time.time()

heartbeat_stop_event = threading.Event()
heartbeat_thread = None

activity_lock = threading.Lock()
SNAPSHOT_LOCKS_GUARD = threading.Lock()
ACTIVE_SNAPSHOTS = set()
# ==========================================
# LOGGING
# ==========================================

# Shared directory between Kafka Producer and Airflow
PRODUCER_LOG_FILE = "/app/producer.log"

os.makedirs("/app", exist_ok=True)

file_handler = RotatingFileHandler(
    PRODUCER_LOG_FILE,
    maxBytes=10 * 1024 * 1024,
    backupCount=5,
    encoding="utf-8"
)

console_handler = logging.StreamHandler()

formatter = logging.Formatter(
    "%(asctime)s [%(levelname)s] %(threadName)s - %(message)s"
)

file_handler.setFormatter(formatter)
console_handler.setFormatter(formatter)

logging.basicConfig(
    level=logging.INFO,
    handlers=[
        console_handler,
        file_handler
    ],
    force=True
)

log = logging.getLogger("opensky-producer")

session = requests.Session()

def claim_snapshot(timestamp):

    timestamp = int(timestamp)

    with SNAPSHOT_LOCKS_GUARD:

        if timestamp in ACTIVE_SNAPSHOTS:
            return False

        ACTIVE_SNAPSHOTS.add(timestamp)

        return True


def release_snapshot(timestamp):

    timestamp = int(timestamp)

    with SNAPSHOT_LOCKS_GUARD:

        ACTIVE_SNAPSHOTS.discard(timestamp)
# ==========================================
# API STATUS REPORTING
# ==========================================

def set_producer_activity(activity):

    global producer_activity
    global producer_progress_at

    with activity_lock:

        producer_activity = activity
        producer_progress_at = time.time()


def write_producer_heartbeat():

    try:

        directory = os.path.dirname(
            PRODUCER_HEARTBEAT_FILE
        )

        if directory:
            os.makedirs(directory, exist_ok=True)

        with activity_lock:

            activity = producer_activity
            progress_at = producer_progress_at

        now = time.time()

        data = {
            "status": "running",
            "activity": activity,
            "pid": os.getpid(),

            # Updated every heartbeat interval.
            "heartbeat_timestamp": now,

            "heartbeat_at": datetime.now(
                timezone.utc
            ).isoformat(),

            # Updated when the producer changes activities.
            "last_progress_timestamp": progress_at,

            "last_progress_at": datetime.fromtimestamp(
                progress_at,
                timezone.utc
            ).isoformat(),
        }

        temp_file = PRODUCER_HEARTBEAT_FILE + ".tmp"

        with open(temp_file, "w", encoding="utf-8") as f:

            json.dump(data, f, separators=(",", ":"))

            f.flush()
            os.fsync(f.fileno())

        os.replace(
            temp_file,
            PRODUCER_HEARTBEAT_FILE
        )

    except Exception:

        log.exception(
            "Could not write producer heartbeat"
        )


def heartbeat_worker():

    log.info(
        "Producer heartbeat started. Interval=%s seconds",
        HEARTBEAT_INTERVAL
    )

    while not heartbeat_stop_event.is_set():

        write_producer_heartbeat()

        refresh_aggregated_api_status()

        heartbeat_stop_event.wait(
            HEARTBEAT_INTERVAL
        )


def start_producer_heartbeat():

    global heartbeat_thread

    set_producer_activity("starting")

    heartbeat_thread = threading.Thread(
        target=heartbeat_worker,
        name="producer-heartbeat",
        daemon=True
    )

    heartbeat_thread.start()


def stop_producer_heartbeat():

    heartbeat_stop_event.set()

    if heartbeat_thread is not None:

        heartbeat_thread.join(timeout=5)

    set_producer_activity("stopped")

    write_producer_heartbeat()



def update_worker_status(worker, status, message=""):

    with WORKER_STATUS_LOCK:

        WORKER_STATUS[worker] = {
            "status": status,
            "message": message,
            "updated_at": datetime.now(
                timezone.utc
            ).isoformat()
        }

        statuses = [
            item["status"]
            for item in WORKER_STATUS.values()
        ]

        if "error" in statuses:
            overall = "error"

        elif "rate_limited" in statuses:
            overall = "rate_limited"

        elif "retrying" in statuses:
            overall = "retrying"

        elif "blocked" in statuses:
            overall = "blocked"

        elif "starting" in statuses:
            overall = "starting"

        else:
            overall = "ok"

    write_api_status(
        status=overall,
        message="Aggregated worker status",
        component="producer",
    )


def write_api_status(
    status,
    message="",
    http_status=None,
    error_type=None,
    component="opensky_api",
    phase=None,
    snapshot_timestamp=None,
):
    try:
        directory = os.path.dirname(API_STATUS_FILE)

        if directory:
            os.makedirs(directory, exist_ok=True)

        with WORKER_STATUS_LOCK:
            workers = json.loads(
                json.dumps(WORKER_STATUS)
            )

        data = {
            "status": status,
            "message": str(message),
            "http_status": http_status,
            "error_type": error_type,
            "component": component,
            "phase": phase,
            "snapshot_timestamp": snapshot_timestamp,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "workers": workers
        }

        with API_STATUS_LOCK:

            temp_file = API_STATUS_FILE + ".tmp"

            with open(temp_file, "w", encoding="utf-8") as f:

                json.dump(data, f, indent=2)

                f.flush()
                os.fsync(f.fileno())

            os.replace(temp_file, API_STATUS_FILE)

        log.info(
            "API STATUS UPDATED: %s - %s",
            status.upper(),
            message,
        )

    except Exception:
        log.exception("Could not write API status file")


def report_api_error(error, phase="api_request", snapshot_timestamp=None):

    response = getattr(error, "response", None)

    http_status = (
        response.status_code
        if response is not None
        else None
    )

    message = str(error)

    if http_status is not None:
        message = f"HTTP {http_status}: {message}"

    write_api_status(
        status="error",
        message=message,
        http_status=http_status,
        error_type=type(error).__name__,
        component="opensky_api",
        phase=phase,
        snapshot_timestamp=snapshot_timestamp,
    )

    log.error("OPENSKY API ERROR: %s", message)

def wait_with_heartbeat(seconds, status, message):

    remaining = int(seconds)

    log.warning(
        "%s. Waiting %s seconds.",
        message,
        remaining
    )

    while remaining > 0:

        write_api_status(status, message)

        sleep_time = min(30, remaining)

        time.sleep(sleep_time)

        remaining -= sleep_time

    log.info("Waiting period completed.")


def get_delivery_identity(record, snapshot_timestamp):

    timestamp = int(snapshot_timestamp)

    if isinstance(record, dict):

        try:
            timestamp = int(
                record.get("requested_snapshot_time", timestamp)
            )

        except (TypeError, ValueError):
            timestamp = int(snapshot_timestamp)

        existing_id = record.get("delivery_id")

        if existing_id:
            return f"{timestamp}:{existing_id}"

    identity = json.dumps(
        record,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )

    digest = hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()

    return f"{timestamp}:{digest}"


def schedule_missing_snapshots(current_slot):

    current_slot = int(current_slot)

    with STATE_LOCK:

        last_slot = state.get("last_scheduled_slot")

        # First startup: live worker owns the current snapshot.
        if last_slot is None:

            state["last_scheduled_slot"] = current_slot

            save_state()

            log.info(
                "INITIAL LIVE SNAPSHOT SCHEDULED: %s",
                current_slot
            )

            return

        last_slot = int(last_slot)

        if current_slot <= last_slot:
            return

        # Exclude current_slot.
        # The live worker processes that timestamp.
        missing_slots = range(
            last_slot + POLL_INTERVAL,
            current_slot,
            POLL_INTERVAL
        )

        missing_count = 0

        for timestamp in missing_slots:

            key = str(timestamp)

            if key not in state["checkpoints"]:

                state["checkpoints"][key] = {
                    "status": "PENDING",
                    "created_at": int(time.time()),
                    "last_error": None,
                    "recovery_type": "HISTORICAL_GAP",
                }

                missing_count += 1

                log.warning(
                    "HISTORICAL SNAPSHOT QUEUED: timestamp=%s",
                    timestamp
                )

        if missing_count:

            log.warning(
                "HISTORICAL GAP DETECTED: "
                "previous=%s current=%s missing=%s",
                last_slot,
                current_slot,
                missing_count
            )

        state["last_scheduled_slot"] = current_slot

        save_state()

def load_state():

    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            saved = json.load(f)

        if "checkpoints" not in saved:

            checkpoints = {
                str(ts): {"status": "PENDING"}
                for ts in saved.get("pending_times", [])
            }

            saved = {"checkpoints": checkpoints}

        saved.setdefault("checkpoints", {})
        saved.setdefault("sent_ids", [])
        saved.setdefault("dlq_ids", [])
        saved.setdefault("avro_sent_ids", [])
        saved.setdefault("dlq_attempts", {})
        saved.setdefault("last_scheduled_slot", None)

        return saved

    except FileNotFoundError:
        return {
            "checkpoints": {},
            "sent_ids": [],
            "avro_sent_ids": [],
            "dlq_ids": [],
            "dlq_attempts": {},
            "last_scheduled_slot": None,
        }

    except (json.JSONDecodeError, OSError):

        log.exception("Could not read checkpoint file")
        raise


state = load_state()

def save_state():
    """
    Thread-safe atomic state persistence.
    Allows Airflow (group root) to read the checkpoint.
    """

    with STATE_LOCK:

        directory = os.path.dirname(STATE_FILE)

        if directory:
            os.makedirs(directory, exist_ok=True)

        if len(state["sent_ids"]) > MAX_SENT_IDS:
            state["sent_ids"] = state["sent_ids"][-MAX_SENT_IDS:]

        if len(state["avro_sent_ids"]) > MAX_SENT_IDS:
            state["avro_sent_ids"] = state["avro_sent_ids"][-MAX_SENT_IDS:]

        temp_file = None

        try:
            fd, temp_file = tempfile.mkstemp(
                prefix="opensky_state_",
                suffix=".tmp",
                dir=directory or "."
            )

            # Set permissions before writing.
            os.fchmod(fd, 0o640)

            with os.fdopen(fd, "w", encoding="utf-8") as f:

                json.dump(
                    state,
                    f,
                    separators=(",", ":"),
                    ensure_ascii=False
                )

                f.flush()
                os.fsync(f.fileno())

            os.replace(temp_file, STATE_FILE)
            temp_file = None

            # Ensure final checkpoint permissions.
            os.chmod(STATE_FILE, 0o640)

        except Exception:

            log.exception("Failed to save producer state")
            raise

        finally:

            if temp_file and os.path.exists(temp_file):

                try:
                    os.remove(temp_file)

                except OSError:
                    log.exception(
                        "Could not remove temporary state file"
                    )


def add_pending_checkpoint(timestamp):

    key = str(int(timestamp))

    with STATE_LOCK:

        if key not in state["checkpoints"]:

            state["checkpoints"][key] = {
                "status": "PENDING",
                "created_at": int(time.time()),
                "last_error": None,
            }

            save_state()

    return key



def mark_checkpoint_success(
    timestamp,
    total_records,
    sent_records,
    dlq_records=0,
    avro_sent_records=0,
):

    key = str(int(timestamp))

    with STATE_LOCK:

        state["checkpoints"][key] = {
            "status": "SUCCESS",
            "total_records": total_records,
            "sent_records": sent_records,
            "dlq_records": dlq_records,
            "avro_sent_records": avro_sent_records,
            "completed_at": int(time.time()),
        }

        successful = [
            ts
            for ts, item in state["checkpoints"].items()
            if item.get("status") == "SUCCESS"
        ]

        successful.sort(key=int)

        while len(successful) > MAX_SAVED_CHECKPOINTS:

            old_timestamp = successful.pop(0)

            state["checkpoints"].pop(old_timestamp, None)

        save_state()




def mark_checkpoint_expired(timestamp):

    key = str(int(timestamp))

    with STATE_LOCK:

        state["checkpoints"][key] = {
            "status": "EXPIRED",
            "expired_at": int(time.time()),
        }

        save_state()



def mark_checkpoint_blocked(timestamp, error):

    key = str(int(timestamp))

    with STATE_LOCK:

        item = state["checkpoints"].setdefault(key, {})

        item.update({
            "status": "BLOCKED",
            "blocked_at": int(time.time()),
            "last_error": str(error),
            "reason": "OPENSKY_HISTORICAL_ACCESS_RESTRICTED",
        })

        save_state()

    log.error(
        "CHECKPOINT BLOCKED: timestamp=%s reason=%s",
        timestamp,
        error
    )



def keep_checkpoint_pending(timestamp, error):

    key = str(int(timestamp))

    with STATE_LOCK:

        item = state["checkpoints"].setdefault(key, {})

        item["status"] = "PENDING"
        item["attempt_status"] = "WAITING_RETRY"
        item["last_error"] = str(error)
        item["last_attempt"] = int(time.time())

        save_state()

def mark_checkpoint_attempt(timestamp):

    key = str(int(timestamp))

    with STATE_LOCK:

        item = state["checkpoints"].setdefault(
            key,
            {"status": "PENDING"}
        )

        is_retry = bool(item.get("last_error"))

        item["status"] = "PENDING"

        item["attempt_status"] = (
            "RETRYING" if is_retry else "PROCESSING"
        )

        item["attempts"] = item.get("attempts", 0) + 1
        item["last_attempt"] = int(time.time())

        save_state()

def get_pending_timestamps():

    with STATE_LOCK:

        pending = [
            int(ts)
            for ts, item in state["checkpoints"].items()
            if item.get("status") == "PENDING"
        ]

        return sorted(pending)


# ==========================================
# AUTHENTICATION
# ==========================================

def get_access_token():

    if not CLIENT_ID or not CLIENT_SECRET:

        error = RuntimeError(
            "Set OPENSKY_CLIENT_ID and OPENSKY_CLIENT_SECRET "
            "environment variables"
        )

        report_api_error(error)
        raise error

    try:

        response = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": CLIENT_ID,
                "client_secret": CLIENT_SECRET,
            },
            timeout=30
        )

        response.raise_for_status()

        token = response.json()["access_token"]

        log.info("OpenSky authentication successful")

        return token

    except Exception as exc:

        report_api_error(exc)
        raise


# ==========================================
# API REQUEST
# ==========================================


def get_flights(token, timestamp):

    headers = {
        "Authorization": f"Bearer {token}"
    }

    try:
        response = session.get(
            API_URL,
            headers=headers,
            params={"time": int(timestamp)},
            timeout=30,
        )

        if response.status_code == 403:
            log.error(
                "OPENSKY HTTP 403 FORBIDDEN"
            )

            log.error(
                "REQUESTED SNAPSHOT: %s",
                timestamp
            )

            log.error(
                "RESPONSE BODY: %s",
                response.text[:2000]
            )

            log.error(
                "RESPONSE HEADERS: %s",
                dict(response.headers)
            )



        if response.status_code == 401:
            raise PermissionError(
                "OpenSky access token expired"
            )

        if response.status_code == 429:

            global rate_limit_wait

            retry_after = (
                response.headers.get(
                    "X-Rate-Limit-Retry-After-Seconds"
                )
                or response.headers.get("Retry-After")
            )

            try:
                rate_limit_wait = max(
                    60, int(retry_after)
                ) if retry_after else RATE_LIMIT_WAIT

            except (ValueError, TypeError):
                rate_limit_wait = RATE_LIMIT_WAIT

            message = (
                f"OpenSky rate limit reached (HTTP 429). "
                f"Waiting {rate_limit_wait} seconds."
            )

            write_api_status(
                status="rate_limited",
                message=message,
                http_status=429,
                error_type="RateLimitError",
                component="opensky_api",
                phase="states_request",
                snapshot_timestamp=int(timestamp),
            )

            raise RateLimitError(
                message,
                response=response,
            )

        response.raise_for_status()

        data = response.json()
        states = data.get("states") or []

        records = []

        for s in states:

            record = {
                "icao24": s[0],
                "callsign": s[1],
                "origin_country": s[2],
                "time_position": s[3],
                "last_contact": s[4],
                "longitude": s[5],
                "latitude": s[6],
                "baro_altitude": s[7],
                "on_ground": s[8],
                "velocity": s[9],
                "true_track": s[10],
                "vertical_rate": s[11],
                "geo_altitude": s[13],
                "squawk": s[14],
                "spi": s[15],
                "position_source": s[16],
            }

            identity = json.dumps(
                record,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            )

            record["delivery_id"] = hashlib.sha256(
                identity.encode("utf-8")
            ).hexdigest()

            record["requested_snapshot_time"] = int(timestamp)

            records.append(record)

        return records

    except RateLimitError:
        raise

    except PermissionError:
        raise

    except (RequestException, ValueError, KeyError) as exc:
        report_api_error(
            exc,
            phase="states_request",
            snapshot_timestamp=int(timestamp),
        )
        raise

def request_snapshot(timestamp, token):

    try:

        return get_flights(token, timestamp), token

    except PermissionError:

        log.warning("Refreshing expired OpenSky token")

        token = get_access_token()

        records = get_flights(
            timestamp=timestamp,
            token=token
        )

        return records, token


# ==========================================
# AVRO KAFKA PRODUCER
# ==========================================

schema_registry_client = SchemaRegistryClient({
    "url": SCHEMA_REGISTRY_URL
})

avro_serializer = AvroSerializer(
    schema_registry_client,
    AVRO_SCHEMA_STR
)

AVRO_SERIALIZER_LOCK = threading.Lock()


def serialize_avro_value(value):

    with AVRO_SERIALIZER_LOCK:

        return avro_serializer(
            value,
            SerializationContext(
                AVRO_TOPIC,
                MessageField.VALUE
            )
        )


avro_producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,

    value_serializer=serialize_avro_value,

    key_serializer=lambda value: value.encode("utf-8"),

    acks="all",

    retries=5,

    enable_idempotence=True,
)

def send_records_avro(records, snapshot_timestamp):

    BATCH_SIZE = 100

    with STATE_LOCK:
        avro_sent_set = set(
            state.get("avro_sent_ids", [])
        )

    snapshot_seen = set()

    main_count = 0
    skipped_count = 0

    total = len(records)
    batch = []


    log.info(
        "Preparing batched Avro delivery: total=%s batch_size=%s",
        total,
        BATCH_SIZE
    )

    def flush_batch():

        nonlocal main_count, batch

        if not batch:
            return

        acknowledged = []
        first_error = None

        for delivery_id, future in batch:

            try:
                future.get(timeout=60)
                acknowledged.append(delivery_id)

            except Exception as exc:

                log.error(
                    "Avro Kafka delivery failed: delivery_id=%s error=%s",
                    delivery_id,
                    exc
                )

                if first_error is None:
                    first_error = exc

        if acknowledged:

            with STATE_LOCK:

                existing = set(
                    state.get("avro_sent_ids", [])
                )

                for delivery_id in acknowledged:

                    if delivery_id not in existing:

                        state["avro_sent_ids"].append(
                            delivery_id
                        )

                        existing.add(delivery_id)

                    avro_sent_set.add(delivery_id)

                save_state()

            main_count += len(acknowledged)

        batch = []

        log.info(
            "Avro batch completed: acknowledged=%s total_avro=%s",
            len(acknowledged),
            main_count
        )

        if first_error is not None:
            raise first_error

    for index, record in enumerate(records, start=1):

        if not isinstance(record, dict):

            flush_batch()

            raise TypeError(
                "Avro record must be a dictionary"
            )

        delivery_id = get_delivery_identity(
            record,
            snapshot_timestamp
        )

        if delivery_id in snapshot_seen:

            skipped_count += 1
            continue

        snapshot_seen.add(delivery_id)

        if delivery_id in avro_sent_set:

            main_count += 1
            skipped_count += 1
            continue

        # Copy the original record.
        # Do not modify the local spool record.
        avro_record = dict(record)

        # Convert all non-null fields into strings.
        # Preserve None as Avro null.
        for field, value in avro_record.items():

            if value is not None:
                avro_record[field] = str(value)

        # Validate required string fields.
        for field in [
            "icao24",
            "origin_country",
            "delivery_id",
            "last_contact",
            "position_source",
            "requested_snapshot_time",
            "on_ground",
            "spi",
        ]:

            if not isinstance(avro_record.get(field), str):

                flush_batch()

                raise ValueError(
                    f"Invalid Avro required string field: {field}"
                )

        try:

            future = avro_producer.send(
                AVRO_TOPIC,
                key=delivery_id,
                value=avro_record
            )

            batch.append((delivery_id, future))

        except Exception:

            # Preserve acknowledgements from earlier messages.
            flush_batch()
            raise

        set_producer_activity(
            f"avro_delivery:{index}/{total}"
        )

        if len(batch) >= BATCH_SIZE:
            flush_batch()

        if index % 250 == 0 or index == total:

            log.info(
                "Avro submission progress: %s/%s",
                index,
                total
            )

    flush_batch()

    log.info(
        "Avro snapshot delivery completed: "
        "main=%s skipped=%s total=%s",
        main_count,
        skipped_count,
        total
    )

    return {
        "main": main_count,
        "skipped": skipped_count
    }


def refresh_aggregated_api_status():

    with WORKER_STATUS_LOCK:

        statuses = [
            item["status"]
            for item in WORKER_STATUS.values()
        ]

        if "error" in statuses:
            overall = "error"

        elif "rate_limited" in statuses:
            overall = "rate_limited"

        elif "retrying" in statuses:
            overall = "retrying"

        elif "blocked" in statuses:
            overall = "blocked"

        elif "starting" in statuses:
            overall = "starting"

        else:
            overall = "ok"

    write_api_status(
        status=overall,
        message="Aggregated worker status",
        component="producer",
    )


def process_snapshot(timestamp, token, worker_name="live"):

    timestamp = int(timestamp)

    if not claim_snapshot(timestamp):

        log.info(
            "SNAPSHOT ALREADY BEING PROCESSED: %s",
            timestamp
        )

        return token, False

    try:

        return _process_snapshot(
            timestamp,
            token,
            worker_name
        )

    finally:

        release_snapshot(timestamp)

# ==========================================
# DURABLE LOCAL SNAPSHOT BUFFER
# ==========================================

def get_spool_path(timestamp):
    return os.path.join(
        SPOOL_DIR,
        f"{int(timestamp)}.json"
    )


def save_snapshot_to_disk(timestamp, records):
    """
    Save API records locally before attempting Kafka delivery.
    Uses atomic replacement to prevent incomplete JSON files.
    """

    path = get_spool_path(timestamp)
    temp_path = path + ".tmp"

    os.makedirs(SPOOL_DIR, exist_ok=True)

    try:
        with open(temp_path, "w", encoding="utf-8") as f:

            json.dump(
                records,
                f,
                separators=(",", ":"),
                ensure_ascii=False
            )

            f.flush()
            os.fsync(f.fileno())

        os.replace(temp_path, path)

        log.info(
            "SNAPSHOT SAVED LOCALLY: timestamp=%s records=%s",
            timestamp,
            len(records)
        )

    except Exception:
        log.exception(
            "Failed to save snapshot locally: %s",
            timestamp
        )

        try:
            if os.path.exists(temp_path):
                os.remove(temp_path)
        except OSError:
            pass

        raise


def load_snapshot_from_disk(timestamp):
    """
    Load previously saved records.
    Returns None if no local snapshot exists.
    """

    path = get_spool_path(timestamp)

    if not os.path.exists(path):
        return None

    with open(path, "r", encoding="utf-8") as f:
        records = json.load(f)

    if not isinstance(records, list):
        raise ValueError(
            f"Invalid local snapshot file: {path}"
        )

    log.info(
        "LOADED LOCAL SNAPSHOT: timestamp=%s records=%s",
        timestamp,
        len(records)
    )

    return records


def delete_snapshot_from_disk(timestamp):
    """
    Delete local snapshot only after successful Kafka delivery.
    """

    path = get_spool_path(timestamp)

    if os.path.exists(path):
        os.remove(path)

        log.info(
            "LOCAL SNAPSHOT DELETED: timestamp=%s",
            timestamp
        )


# ==========================================
# PROCESS ONE SNAPSHOT
# ==========================================

def _process_snapshot(timestamp, token, worker_name="live"):

    timestamp = int(timestamp)
    set_producer_activity(
        f"processing_snapshot:{timestamp}"
    )


    try:

        log.info(
            "Processing snapshot timestamp=%s",
            timestamp
        )

        mark_checkpoint_attempt(timestamp)

        # 1. Check if records were already saved locally.
        records = load_snapshot_from_disk(timestamp)

        # 2. Only request OpenSky if no local snapshot exists.
        if records is None:

            log.info(
                "No local snapshot found. Requesting OpenSky."
            )

            records, token = request_snapshot(
                timestamp,
                token
            )

            # 3. Save API records BEFORE sending to Kafka.
            save_snapshot_to_disk(
                timestamp,
                records
            )

        else:

            log.info(
                "Using locally buffered records. "
                "OpenSky API request skipped."
            )
        
        # 5. Send the same records through the new Avro pipeline.
        avro_result = send_records_avro(
            records,
            snapshot_timestamp=timestamp,
        )

        avro_sent_count = avro_result["main"]

        # 6. Mark checkpoint successful only after
        # both JSON and Avro delivery have completed.
        mark_checkpoint_success(
            timestamp=timestamp,
            total_records=len(records),
            sent_records=0,
            dlq_records=0,
            avro_sent_records=avro_sent_count,
        )

        update_worker_status(
            worker_name,
            "running",
            "Avro snapshot successfully processed"
        )

        # 7. Delete local data only after both paths succeed.
        delete_snapshot_from_disk(timestamp)

        log.info(
            "Avro snapshot completed: timestamp=%s total=%s "
            "avro_main=%s avro_skipped=%s",
            timestamp,
            len(records),
            avro_sent_count,
            avro_result["skipped"],
        )

        set_producer_activity("waiting_for_next_snapshot")

        return token, True

    
    except Exception as exc:

        response = getattr(exc, "response", None)

        http_status = (
            response.status_code
            if response is not None
            else (
                429
                if isinstance(exc, RateLimitError)
                else None
            )
        )

        # Detect only the known OpenSky historical restriction.
        historical_restriction = (
            http_status == 403
            and response is not None
            and "Historical data more than 1 hour ago"
                in response.text
        )

        
        if historical_restriction:

            mark_checkpoint_blocked(
                timestamp,
                response.text[:1000]
            )

            update_worker_status(
                worker_name,
                "blocked",
                f"Snapshot {timestamp} blocked by OpenSky historical access restriction"
            )

            log.error(
                "HISTORICAL SNAPSHOT BLOCKED: timestamp=%s. "
                "No local snapshot available and OpenSky "
                "does not allow this historical request.",
                timestamp
            )

            set_producer_activity(
                f"historical_snapshot_blocked:{timestamp}"
            )

            return token, False


        # Other errors remain retryable.
        keep_checkpoint_pending(timestamp, exc)

        if isinstance(exc, RateLimitError):

            update_worker_status(
                worker_name,
                "rate_limited",
                str(exc)
            )

            write_api_status(
                status="rate_limited",
                message=str(exc),
                http_status=429,
                error_type=type(exc).__name__,
                component="opensky_api",
                phase="snapshot_processing",
                snapshot_timestamp=timestamp,
            )

        else:

            update_worker_status(
                worker_name,
                "retrying",
                str(exc)
            )

            api_error = isinstance(
                exc,
                (
                    RequestException,
                    ValueError,
                    KeyError,
                    PermissionError,
                ),
            )

            write_api_status(
                status="retrying",
                message=f"Snapshot processing failed: {exc}",
                http_status=http_status,
                error_type=type(exc).__name__,
                component=(
                    "opensky_api"
                    if api_error
                    else "snapshot_processing"
                ),
                phase="snapshot_processing",
                snapshot_timestamp=timestamp,
            )

        log.exception(
            "Snapshot failed: timestamp=%s. "
            "Checkpoint remains PENDING. "
            "Any locally saved data will be preserved.",
            timestamp,
        )

        set_producer_activity(
            f"snapshot_recovery_required:{timestamp}"
        )

        return token, False




def recover_pending(token):

    current_slot = (
        int(time.time()) // POLL_INTERVAL
    ) * POLL_INTERVAL

    pending = [
        timestamp
        for timestamp in get_pending_timestamps()
        if timestamp < current_slot
    ]

    if not pending:
        return token, True

    log.info(
        "Found %s pending historical snapshots.",
        len(pending)
    )

    for timestamp in pending:

        age = int(time.time()) - timestamp

        log.info(
            "Recovering historical snapshot: timestamp=%s age=%s seconds",
            timestamp,
            age
        )

        token, success = process_snapshot(
            timestamp,
            token,
            worker_name="historical"
        )

        if not success:

            key = str(timestamp)

            with STATE_LOCK:
                checkpoint = state["checkpoints"].get(key, {})
                checkpoint_status = checkpoint.get("status")

            if checkpoint_status == "BLOCKED":

                log.warning(
                    "Skipping permanently blocked snapshot: %s. "
                    "Continuing with the next pending snapshot.",
                    timestamp
                )

                continue

            log.warning(
                "Historical snapshot recovery failed: %s. "
                "Checkpoint remains PENDING for retry.",
                timestamp
            )

            return token, False

    return token, True


def get_worker_status(worker):

    with WORKER_STATUS_LOCK:
        return WORKER_STATUS[worker]["status"]

def live_data_worker(token):

    update_worker_status(
        "live",
        "running",
        "Live data worker started"
    )

    log.info("LIVE DATA WORKER STARTED")

    while True:

        try:

            current_slot = (
                int(time.time()) // POLL_INTERVAL
            ) * POLL_INTERVAL

            schedule_missing_snapshots(current_slot)

            set_producer_activity("retrieving_live_data")

            update_worker_status(
                "live",
                "running",
                "Retrieving live flight data"
            )

            log.info(
                "LIVE DATA: Retrieving latest snapshot: %s",
                current_slot
            )

            # Only two arguments.
            token, success = process_snapshot(
                current_slot,
                token,
                worker_name="live"
            )

            if success:

                update_worker_status(
                    "live",
                    "running",
                    "Live snapshot successfully processed"
                )

                log.info(
                    "LIVE DATA: Snapshot successfully processed"
                )

        except Exception as exc:

            log.exception("Live data worker error")

            update_worker_status(
                "live",
                "retrying",
                str(exc)
            )

            set_producer_activity(
                "live_worker_retrying"
            )

        if get_worker_status("live") == "rate_limited":

            wait_with_heartbeat(
                rate_limit_wait,
                "rate_limited",
                "Live worker waiting for OpenSky rate limit"
            )

        else:

            time.sleep(POLL_INTERVAL)


def get_blocked_timestamps():

    with STATE_LOCK:

        blocked = [
            int(ts)
            for ts, item in state["checkpoints"].items()
            if item.get("status") == "BLOCKED"
        ]

        return sorted(blocked)



def historical_data_worker(token):

    log.info("HISTORICAL RECOVERY WORKER STARTED")

    while True:

        try:

            set_producer_activity(
                "recovering_historical_data"
            )

            update_worker_status(
                "historical",
                "running",
                "Checking pending historical snapshots"
            )

            token, success = recover_pending(token)

            blocked = get_blocked_timestamps()

            if not success:

                status = get_worker_status("historical")

                if status == "rate_limited":

                    wait_with_heartbeat(
                        rate_limit_wait,
                        "rate_limited",
                        "Historical worker waiting for API rate limit"
                    )

                else:

                    log.warning(
                        "Historical recovery failed. "
                        "Retrying after 30 seconds."
                    )

                    time.sleep(30)

                continue

            if blocked:

                update_worker_status(
                    "historical",
                    "blocked",
                    f"{len(blocked)} historical checkpoints are blocked by OpenSky access restrictions"
                )

                log.warning(
                    "HISTORICAL RECOVERY STATUS: BLOCKED. "
                    "Blocked checkpoints=%s",
                    len(blocked)
                )

                time.sleep(30)

            else:

                update_worker_status(
                    "historical",
                    "running",
                    "Historical recovery completed"
                )

                time.sleep(10)

        except Exception as exc:

            log.exception(
                "Historical recovery worker error"
            )

            update_worker_status(
                "historical",
                "retrying",
                str(exc)
            )

            time.sleep(30)


def main():

    log.info(
        "Starting OpenSky Avro Kafka producer -> topic=%s",
        AVRO_TOPIC
    )

    # ==========================================
    # 1. START PRODUCER HEARTBEAT
    # ==========================================

    start_producer_heartbeat()

    write_api_status(
        "starting",
        "OpenSky producer is starting"
    )

    # ==========================================
    # 2. AUTHENTICATION
    # ==========================================

    set_producer_activity("authenticating")

    try:
        token = get_access_token()

        log.info(
            "OpenSky authentication successful. "
            "Starting independent workers."
        )

    except Exception as exc:

        report_api_error(
            exc,
            phase="initial_authentication"
        )

        log.exception(
            "Initial OpenSky authentication failed"
        )

        raise

    # ==========================================
    # 3. CREATE LIVE DATA WORKER
    # ==========================================

    live_thread = threading.Thread(
        target=live_data_worker,
        args=(token,),
        name="live-data-worker",
        daemon=True
    )

    # ==========================================
    # 4. CREATE HISTORICAL RECOVERY WORKER
    # ==========================================

    history_thread = threading.Thread(
        target=historical_data_worker,
        args=(token,),
        name="historical-recovery-worker",
        daemon=True
    )

    # ==========================================
    # 5. START BOTH WORKERS
    # ==========================================

    log.info(
        "Starting LIVE DATA worker..."
    )

    live_thread.start()

    log.info(
        "Starting HISTORICAL RECOVERY worker..."
    )

    history_thread.start()

    set_producer_activity("running")


    log.info(
        "Both workers are now running independently."
    )

    # ==========================================
    # 6. MONITOR BOTH WORKERS
    # ==========================================

    try:

        while True:

            live_thread.join(timeout=5)

            history_thread.join(timeout=5)

            # Detect unexpected live worker termination.
            if not live_thread.is_alive():

                raise RuntimeError(
                    "Live data worker stopped unexpectedly"
                )

            # Detect unexpected historical worker termination.
            if not history_thread.is_alive():

                raise RuntimeError(
                    "Historical recovery worker "
                    "stopped unexpectedly"
                )

    except KeyboardInterrupt:

        log.info(
            "Shutdown requested. Stopping producer workers..."
        )

        raise

# ==========================================
# ENTRY POINT
# ==========================================

if __name__ == "__main__":

    try:

        main()

    except KeyboardInterrupt:

        log.info("Shutting down producer...")

    except Exception as exc:

        report_api_error(exc)

        log.exception("Producer stopped unexpectedly")

        raise

    finally:
        stop_producer_heartbeat()

        log.info("Flushing Avro Kafka producer...")
        avro_producer.flush()
        avro_producer.close()

        session.close()

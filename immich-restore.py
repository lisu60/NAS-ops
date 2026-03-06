import argparse
import boto3
import json
import os
import time
from urllib.parse import unquote_plus
from botocore.exceptions import ClientError
import datetime

# === STATE FILE IN CWD (so we can find it without knowing DOWNLOAD_DIR) ===
STATE_FILE = os.path.join(os.getcwd(), ".restore_state.json")

RESTORE_DAYS = 3       # Since we are downloading files as soon as they are restored, we barely even need 1 day
RESTORE_TIER = "Bulk"  # "Bulk" (48h, cheapest) or "Standard" (12h)
BUCKET_REGION = 'us-east-1'

s3 = boto3.client("s3", region_name=BUCKET_REGION)
sqs = boto3.client("sqs", region_name=BUCKET_REGION)  # The queue needs to be in the same region as the bucket
sts = boto3.client("sts")


# ========== STATE MANAGEMENT ==========

def load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE, "r") as f:
            return json.load(f)
    return None


def new_state(bucket, download_dir):
    return {
        "bucket": bucket,
        "download_dir": download_dir,
        "queue_url": None,
        "queue_arn": None,
        "original_notification_config": None,
        "infrastructure_ready": False,
        "restore_initiated": False,
        "objects_to_restore": [],
        "downloaded": [],
    }


def save_state(state):
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, STATE_FILE)


# ========== CLI ARGUMENTS ==========

def parse_args():
    parser = argparse.ArgumentParser(
        description="Restore and download Glacier Deep Archive objects from S3. "
        "On first run, both arguments are required. On subsequent runs, "
        "they are loaded from the state file and can be omitted."
    )
    parser.add_argument("bucket", nargs="?", help="S3 bucket name")
    parser.add_argument("output_dir", nargs="?", help="Local download directory")

    args = parser.parse_args()
    state = load_state()

    if state:
        bucket = state["bucket"]
        download_dir = state["download_dir"]
        if args.bucket or args.output_dir:
            print(
                f"State file found. Resuming with bucket={bucket}, "
                f"output_dir={download_dir} (CLI args ignored)"
            )
        else:
            print(
                f"Resuming from state file: bucket={bucket}, "
                f"output_dir={download_dir}"
            )
        return bucket, download_dir, state

    # No state file — both args are required
    if not args.bucket or not args.output_dir:
        parser.error("both bucket and output_dir are required on first run")

    return args.bucket, args.output_dir, None


# ========== INFRASTRUCTURE SETUP ==========

def get_account_id():
    return sts.get_caller_identity()["Account"]


def setup_sqs_queue(state):
    bucket = state["bucket"]
    queue_name = f"glacier-restore-{bucket}"

    if state["queue_url"]:
        try:
            sqs.get_queue_attributes(
                QueueUrl=state["queue_url"], AttributeNames=["QueueArn"]
            )
            print(f"=== SQS queue already exists: {state['queue_url']} ===")
            return state
        except ClientError:
            print("  Previous queue not found, recreating...")
            state["queue_url"] = None
            state["queue_arn"] = None

    print("=== Creating SQS queue ===")

    bucket_arn = f"arn:aws:s3:::{bucket}"

    response = sqs.create_queue(
        QueueName=queue_name,
        Attributes={
            "VisibilityTimeout": "900",
            "MessageRetentionPeriod": "604800",
        },
    )
    queue_url = response["QueueUrl"]

    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url, AttributeNames=["QueueArn"]
    )
    queue_arn = attrs["Attributes"]["QueueArn"]

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": "s3.amazonaws.com"},
                "Action": "sqs:SendMessage",
                "Resource": queue_arn,
                "Condition": {"ArnEquals": {"aws:SourceArn": bucket_arn}},
            }
        ],
    }

    sqs.set_queue_attributes(
        QueueUrl=queue_url,
        Attributes={"Policy": json.dumps(policy)},
    )

    state["queue_url"] = queue_url
    state["queue_arn"] = queue_arn
    save_state(state)

    print(f"  Queue created: {queue_url}")
    return state


def setup_s3_notifications(state):
    bucket = state["bucket"]

    if state["infrastructure_ready"]:
        print("=== S3 notifications already configured ===")
        return state

    print("=== Configuring S3 event notifications ===")

    existing_config = s3.get_bucket_notification_configuration(Bucket=bucket)
    existing_config.pop("ResponseMetadata", None)

    if state["original_notification_config"] is None:
        state["original_notification_config"] = existing_config

    our_queue_config = {
        "QueueArn": state["queue_arn"],
        "Events": ["s3:ObjectRestore:Completed"],
        "Id": "GlacierRestoreScript",
    }

    queue_configs = existing_config.get("QueueConfigurations", [])
    already_exists = any(
        c.get("Id") == "GlacierRestoreScript" for c in queue_configs
    )

    if not already_exists:
        queue_configs.append(our_queue_config)
        existing_config["QueueConfigurations"] = queue_configs

        s3.put_bucket_notification_configuration(
            Bucket=bucket, NotificationConfiguration=existing_config
        )
        print("  S3 → SQS notification added")
    else:
        print("  Notification already exists, skipping")

    state["infrastructure_ready"] = True
    save_state(state)
    return state


# ========== RESTORE ==========

def initiate_restores(state):
    bucket = state["bucket"]

    if state["restore_initiated"]:
        print(f"=== Restores already initiated, skipping ===")
        print(f"    Total objects: {len(state['objects_to_restore'])}")
        print(f"    Already downloaded: {len(state['downloaded'])}")
        return state

    paginator = s3.get_paginator("list_objects_v2")
    total = 0
    already_restoring = 0

    print("=== Initiating restores ===")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            if obj["StorageClass"] in ("DEEP_ARCHIVE", "GLACIER"):
                key = obj["Key"]
                try:
                    s3.restore_object(
                        Bucket=bucket,
                        Key=key,
                        RestoreRequest={
                            "Days": RESTORE_DAYS,
                            "GlacierJobParameters": {"Tier": RESTORE_TIER},
                        },
                    )
                    total += 1
                    state["objects_to_restore"].append(key)
                    print(f"  Restore initiated: {key}")
                except ClientError as e:
                    if "RestoreAlreadyInProgress" in str(e):
                        already_restoring += 1
                        total += 1
                        state["objects_to_restore"].append(key)
                        print(f"  Already restoring: {key}")
                    else:
                        print(f"  Error: {key} - {e}")

                if total % 100 == 0:
                    save_state(state)

    state["restore_initiated"] = True
    save_state(state)
    print(f"\nTotal: {total} ({already_restoring} already in progress)")
    return state


# ========== DOWNLOAD ==========

def download_object(state, key):
    local_path = os.path.join(state["download_dir"], key)
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    print(f"  Downloading: {key}")
    s3.download_file(state["bucket"], key, local_path)
    print(f"  ✓ Saved: {local_path}")


def check_and_download_already_restored(state):
    downloaded_set = set(state["downloaded"])
    remaining = [k for k in state["objects_to_restore"] if k not in downloaded_set]

    print(f"\n=== Checking {len(remaining)} remaining objects for completed restores ===")
    caught_up = 0

    for key in remaining:
        try:
            head = s3.head_object(Bucket=state["bucket"], Key=key)
            restore_status = head.get("Restore", "")

            if 'ongoing-request="false"' in restore_status:
                download_object(state, key)
                state["downloaded"].append(key)
                caught_up += 1

                if caught_up % 10 == 0:
                    save_state(state)
        except Exception as e:
            print(f"  Error checking {key}: {e}")

    if caught_up > 0:
        save_state(state)
        print(f"  Caught up on {caught_up} objects restored while offline")

    return state


def poll_and_download(state):
    downloaded_set = set(state["downloaded"])
    total_expected = len(state["objects_to_restore"])

    print(f"\n=== Polling SQS for restore completions ===")
    print(f"    {len(downloaded_set)}/{total_expected} downloaded")
    print(f"    (Deep Archive Bulk can take up to 48 hours)\n")

    while len(downloaded_set) < total_expected:
        response = sqs.receive_message(
            QueueUrl=state["queue_url"],
            MaxNumberOfMessages=10,
            WaitTimeSeconds=20,
        )

        messages = response.get("Messages", [])
        if not messages:
            print(f"\r  Waiting... ({len(downloaded_set)}/{total_expected} downloaded) {datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", end='')
            continue

        for message in messages:
            try:
                body = json.loads(message["Body"])

                if "Records" in body:
                    records = body["Records"]
                elif "Message" in body:
                    records = json.loads(body["Message"]).get("Records", [])
                else:
                    records = []

                for record in records:
                    key = unquote_plus(record["s3"]["object"]["key"])

                    if key in downloaded_set:
                        print(f"  Skipping (already downloaded): {key}")
                        continue

                    download_object(state, key)
                    state["downloaded"].append(key)
                    downloaded_set.add(key)
                    save_state(state)

            except Exception as e:
                print(f"  Error processing message: {e}")

            sqs.delete_message(
                QueueUrl=state["queue_url"],
                ReceiptHandle=message["ReceiptHandle"],
            )

    print(f"\n=== Done! Downloaded {len(downloaded_set)} objects ===")


# ========== CLEANUP ==========

def cleanup(state):
    bucket = state["bucket"]
    print("\n=== Cleaning up ===")

    if state.get("original_notification_config") is not None:
        try:
            s3.put_bucket_notification_configuration(
                Bucket=bucket,
                NotificationConfiguration=state["original_notification_config"],
            )
            print("  ✓ Restored original S3 notification config")
        except Exception as e:
            print(f"  Error restoring notifications: {e}")

    if state.get("queue_url"):
        try:
            sqs.delete_queue(QueueUrl=state["queue_url"])
            print(f"  ✓ Deleted SQS queue")
        except Exception as e:
            print(f"  Error deleting queue: {e}")

    # if os.path.exists(STATE_FILE):
    #     os.remove(STATE_FILE)
    #     print("  ✓ Removed state file")


# ========== MAIN ==========

if __name__ == "__main__":
    bucket, download_dir, state = parse_args()

    if state is None:
        state = new_state(bucket, download_dir)
        save_state(state)

    os.makedirs(download_dir, exist_ok=True)

    try:
        state = setup_sqs_queue(state)
        state = setup_s3_notifications(state)
        state = initiate_restores(state)

        if not state["objects_to_restore"]:
            print("No objects to restore.")
        else:
            if state["downloaded"]:
                state = check_and_download_already_restored(state)

            poll_and_download(state)

        cleanup(state)

    except KeyboardInterrupt:
        print("\n\nInterrupted! State saved. Re-run the script to resume.")
        save_state(state)
    except Exception as e:
        print(f"\nError: {e}")
        save_state(state)
        raise
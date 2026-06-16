"""
AWS Lambda — Kinesis -> Kinesis Firehose forwarder

Reads raw IoT telemetry records from the same Kinesis Data Stream
(iot-telemetry) and forwards them to a Firehose Delivery Stream.
Firehose itself performs the Parquet conversion (via a Glue table
schema) and writes the output to S3 — no conversion logic is needed
in this Lambda.

Environment variables:
    FIREHOSE_STREAM_NAME   Name of the Firehose delivery stream
                           (e.g. "iot-telemetry-to-s3")

Trigger:
    Kinesis Data Stream "iot-telemetry" (same stream as the
    TimescaleDB ingestion Lambda — both consumers can read
    independently from the same stream).
"""

import os
import json
import base64
import logging
import boto3

log = logging.getLogger()
log.setLevel(logging.INFO)

firehose = boto3.client("firehose")

FIREHOSE_STREAM_NAME = os.environ["FIREHOSE_STREAM_NAME"]

# Firehose put_record_batch limits
MAX_BATCH_SIZE = 500          # max records per PutRecordBatch call
MAX_BATCH_BYTES = 4 * 1024 * 1024  # 4 MB per call (Firehose limit)


def _chunk(records, max_size):
    """Yield successive chunks of at most `max_size` records."""
    for i in range(0, len(records), max_size):
        yield records[i:i + max_size]


def lambda_handler(event, context):
    firehose_records = []
    errors = 0

    for record in event.get("Records", []):
        try:
            raw = base64.b64decode(record["kinesis"]["data"]).decode("utf-8")

            # Validate it's JSON (so malformed records don't pollute S3/Parquet)
            data = json.loads(raw)

            # Firehose expects each record's Data to end with a delimiter
            # when writing newline-delimited JSON that is later converted
            # to Parquet (Glue/Firehose record de-aggregation).
            payload = (json.dumps(data) + "\n").encode("utf-8")

            firehose_records.append({"Data": payload})

        except Exception as exc:
            log.error(
                "Failed to parse record: %s — %s",
                record.get("kinesis", {}).get("sequenceNumber"),
                exc,
            )
            errors += 1

    sent = 0
    failed = 0

    for batch in _chunk(firehose_records, MAX_BATCH_SIZE):
        response = firehose.put_record_batch(
            DeliveryStreamName=FIREHOSE_STREAM_NAME,
            Records=batch,
        )

        if response.get("FailedPutCount", 0) > 0:
            # Retry failed records once
            retry_records = []
            for entry, result in zip(batch, response["RequestResponses"]):
                if "ErrorCode" in result:
                    log.warning(
                        "Firehose put failed (%s): %s — retrying",
                        result.get("ErrorCode"),
                        result.get("ErrorMessage"),
                    )
                    retry_records.append(entry)

            if retry_records:
                retry_response = firehose.put_record_batch(
                    DeliveryStreamName=FIREHOSE_STREAM_NAME,
                    Records=retry_records,
                )
                still_failed = retry_response.get("FailedPutCount", 0)
                sent += len(retry_records) - still_failed
                failed += still_failed
                if still_failed:
                    log.error("%d records permanently failed after retry.", still_failed)

            sent += len(batch) - response["FailedPutCount"]
        else:
            sent += len(batch)

    log.info(
        "Forwarded %d records to Firehose (%d parse errors, %d send failures).",
        sent, errors, failed,
    )

    return {
        "statusCode": 200,
        "body": json.dumps({
            "sent": sent,
            "parse_errors": errors,
            "send_failures": failed,
        }),
    }

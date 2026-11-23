"""PySpark Structured Streaming Engine for Delta Lake."""
import logging
from src.data_quality import StreamDataQualityValidator

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def process_event_batch(events: list):
    """Validate one decoded JSON array while preserving record objects."""
    if not isinstance(events, list):
        raise TypeError("events must be a list")

    logger.info("Processing event batch of size: " + str(len(events)))
    valid_events = []
    quarantined = []
    accepted_event_ids = set()
    for ev in events:
        is_valid, errs = StreamDataQualityValidator.validate_event(ev)
        event_id_key = ev["event_id"].strip() if is_valid else None
        if is_valid and event_id_key in accepted_event_ids:
            is_valid = False
            errs = ["Duplicate event_id in batch"]

        if is_valid:
            valid_events.append(ev)
            accepted_event_ids.add(event_id_key)
        else:
            quarantined.append((ev, errs))
    logger.info("Batch summary: Valid=" + str(len(valid_events)) + " | Quarantined=" + str(len(quarantined)))
    return valid_events, quarantined

if __name__ == "__main__":
    sample = [
        {"event_id": "e1", "event_type": "CREATE", "source_system": "crm", "payload": {"id": 1}, "timestamp_ms": 12345},
        {"event_id": "e2", "payload": {}}
    ]
    process_event_batch(sample)

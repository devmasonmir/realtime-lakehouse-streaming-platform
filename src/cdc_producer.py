"""Mock CDC Transactional Producer."""
import json
import time
import uuid


VALID_OPERATIONS = frozenset({"INSERT", "UPDATE", "DELETE"})


def generate_cdc_event(entity_id: str, op: str = "INSERT") -> dict:
    if not isinstance(entity_id, str):
        raise TypeError("entity_id must be a string")
    normalized_entity_id = entity_id.strip()
    if not normalized_entity_id:
        raise ValueError("entity_id must be a non-empty string")

    if not isinstance(op, str):
        raise TypeError("op must be a string")

    normalized_op = op.strip().upper()
    if normalized_op not in VALID_OPERATIONS:
        raise ValueError("op must be one of: DELETE, INSERT, UPDATE")

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "ORDER_STATUS_CHANGED",
        "source_system": "order_service_pg",
        "payload": {
            "order_id": normalized_entity_id,
            "status": "SHIPPED",
            "amount": 189.50,
            "op": normalized_op
        },
        "timestamp_ms": int(time.time() * 1000),
        "is_deleted": (normalized_op == "DELETE")
    }


if __name__ == "__main__":
    print(json.dumps(generate_cdc_event("ord_8821"), indent=2))

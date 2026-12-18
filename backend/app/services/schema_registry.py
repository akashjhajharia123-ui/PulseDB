from jsonschema import Draft202012Validator


def validate_payload(schema: dict, payload: dict) -> None:
    Draft202012Validator(schema).validate(payload)


def compatibility(old: dict, new: dict) -> tuple[bool, list[str]]:
    """Backward-compatibility subset: no new required fields, no removed fields, no type changes."""
    issues: list[str] = []
    old_props, new_props = old.get("properties", {}), new.get("properties", {})
    for field in set(new.get("required", [])) - set(old.get("required", [])):
        issues.append(f"new required field: {field}")
    for field, spec in old_props.items():
        if field not in new_props:
            issues.append(f"field removed: {field}")
        elif spec.get("type") != new_props[field].get("type"):
            issues.append(f"type changed: {field}")
    return not issues, issues

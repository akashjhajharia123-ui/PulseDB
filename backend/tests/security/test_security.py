from app.services.schema_registry import compatibility
def test_breaking_schema_detected():
 ok,issues=compatibility({"properties":{"x":{"type":"string"}},"required":[]},{"properties":{"x":{"type":"integer"},"y":{"type":"string"}},"required":["y"]}); assert not ok and issues

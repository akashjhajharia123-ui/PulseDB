from jsonschema import Draft202012Validator
def validate_payload(schema:dict,payload:dict): Draft202012Validator(schema).validate(payload)
def compatibility(old:dict,new:dict)->tuple[bool,list[str]]:
 issues=[]; op=old.get("properties",{}); np=new.get("properties",{}); oldreq=set(old.get("required",[])); newreq=set(new.get("required",[]))
 for f in newreq-oldreq: issues.append(f"new required field: {f}")
 for f,v in op.items():
  if f not in np: issues.append(f"field removed: {f}")
  elif v.get("type")!=np[f].get("type"): issues.append(f"type changed: {f}")
 return not issues,issues

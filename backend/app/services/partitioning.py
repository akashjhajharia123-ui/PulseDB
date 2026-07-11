import hashlib
def partition_for(key:str,count:int)->int:
 if count<1: raise ValueError("count must be positive")
 return int.from_bytes(hashlib.blake2b(key.encode(),digest_size=8).digest(),"big")%count

import random
class TransientError(Exception): pass
class TerminalError(Exception): pass
def classify(e:Exception)->str: return "transient" if isinstance(e,(TransientError,TimeoutError,ConnectionError)) else "terminal"
def backoff(attempt:int,base=.25,cap=30,jitter=.2,rng=random.random):
 raw=min(cap,base*(2**max(0,attempt-1))); return raw*(1-jitter+2*jitter*rng())

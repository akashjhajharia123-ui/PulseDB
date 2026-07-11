from pydantic_settings import BaseSettings, SettingsConfigDict
class Settings(BaseSettings):
    model_config=SettingsConfigDict(env_prefix="PULSEDB_", env_file=".env", extra="ignore")
    env:str="dev"
    database_url:str="sqlite+aiosqlite:///./pulsedb.db"
    broker_bootstrap:str="redpanda:9092"
    broker_topic:str="pulsedb.events"
    api_keys:str="demo-key"
    max_payload_bytes:int=65536
    max_batch_size:int=100
    rate_per_sec:float=50
    rate_burst:int=100
    partition_count:int=12
    max_replay_size:int=1000
    failure_injection:bool=False
settings=Settings()

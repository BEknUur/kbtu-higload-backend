from pydantic_settings import BaseSettings,SettingsConfigDict

class Settings(BaseSettings):
    model_config=SettingsConfigDict(env_file=".env")

    database_url:str ="postgresql+asyncpg://catalog:catalog_dev@127.0.0.1:5432/catalog"
    redis_url:str="redis://127.0.0.1:6380/0"
     #into seconds
    redis_timeout: float = 0.010
    db_timeout: float = 0.050
    db_connect_timeout: float = 1.0
    cache_ttl: int = 60 
    cachne_not_ttl: int =30
    categories_ttl: int = 300
    stale_ttl: int = 3600
    breaker_threshold: int = 20
    breaker_reset: float = 5.0
    cache_enabled: bool =True
    grpc_bind: str = "127.0.0.1:50051"
    grpc_target: str = "localhost:50051"
    grpc_tls: bool = True
    rest_url: str = "https://localhost:8443"
    tls_cert: str = "certs/cert.pem"
    tls_key: str = "certs/key.pem"
    request_timeout: float = 3.0
    fault_injection: bool = False
    read_database_url: str | None = None
    outbox_poll_interval: float = 0.2
    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = "catalog.product-events"
    kafka_partitions: int = 3
    kafka_group: str = "catalog-cache-search"
    kafka_timeout: float = 5.0


settings = Settings()
import os
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    paperless_url: str = "http://localhost:8000"
    paperless_token: str = ""
    paperless_external_url: str = ""
    paperless_skip_tag_names: str = "needs-review"

    gemini_model: str = "gemini-3.8-flash"
    fallback_model: str = "gpt-5.4-mini"

    litellm_url: str = "http://localhost:4000"
    litellm_api_key: str = ""
    embedding_model: str = "text-embedding-3-large"
    strands_enabled: bool = True
    question_pipeline_enabled: bool = False
    strands_model: str = ""
    strands_call_timeout_seconds: float = 45
    strands_max_concurrent_calls: int = Field(default=4, ge=1, le=16)
    answer_audit_timeout_seconds: float = 60
    model_call_timeout_seconds: float = Field(default=120, gt=0)
    source_date_order: Literal["mdy", "dmy", "reject_ambiguous"] = "mdy"

    neo4j_uri: str = "bolt://neo4j:7687"
    neo4j_user: str = "neo4j"
    neo4j_password: str = ""

    postgres_host: str = "pgvector"
    postgres_port: int = 5432
    postgres_db: str = "knowledge_graph"
    postgres_user: str = "kguser"
    postgres_password: str = ""

    redis_url: str = "redis://localhost:6379"

    owner_name: str = ""
    owner_aliases: str = ""
    owner_context: str = ""

    max_concurrent_docs: int = 10
    auto_sync_interval_minutes: int = 0
    entity_steward_interval_minutes: int = 360
    entity_steward_candidate_limit: int = 40
    # "shadow" records would-merge suggestions only; nothing merges unless "on".
    entity_steward_auto_merge: Literal["off", "shadow", "on"] = "shadow"
    entity_steward_auto_merge_max_per_run: int = Field(default=10, ge=0, le=100)

    model_config = {"env_file": os.environ.get("KG_ENV_FILE", ".env") or None, "extra": "ignore"}

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def effective_paperless_external_url(self) -> str:
        return self.paperless_external_url or self.paperless_url


settings = Settings()

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    motherduck_api_key: str = ''
    knack_app_id: str = Field(default='', alias='KNACK_APP_ID')
    knack_api_key: str = Field(default='', alias='KNACK_API_KEY')
    warehouse_name: str = Field(default='', alias='KNACK_WAREHOUSE_NAME')
    exclude_fields: str = Field(default='', alias='KNACK_EXCLUDE_FIELDS')

    model_config = SettingsConfigDict(
        env_file='.env',
        env_file_encoding='utf-8',
        case_sensitive=False,
    )


settings = Settings()

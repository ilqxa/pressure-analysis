from pydantic_settings import BaseSettings
from pydantic import BaseModel


class SerialConfig(BaseModel):
    port: str = "/dev/cu.usbserial-10"
    baudrate: int = 115200
    timeout: int = 1


class Configuration(BaseModel):
    serial: SerialConfig = SerialConfig()
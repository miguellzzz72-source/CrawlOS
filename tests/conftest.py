import os

from crawlos import ConfigFile

defaultConfig: ConfigFile = {
    "database": {
        "hostname": "localhost",
        "port": 5432,
        "username": "postgres",
        "password": os.environ["PGPASSWORD"],
        "app_db_name": "crawlostestpy",
    }
}

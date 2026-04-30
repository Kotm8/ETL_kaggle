from pymongo import MongoClient

from config.config import (
    MONGO_AUTH_SOURCE,
    MONGO_DATABASE,
    MONGO_HOST,
    MONGO_PASSWORD,
    MONGO_PORT,
    MONGO_REPLICA_SET,
    MONGO_USER,
)


def get_mongo_client() -> MongoClient:
    return MongoClient(
        host=MONGO_HOST,
        port=MONGO_PORT,
        username=MONGO_USER,
        password=MONGO_PASSWORD,
        authSource=MONGO_AUTH_SOURCE,
        replicaSet=MONGO_REPLICA_SET,
    )


def get_mongo_database():
    return get_mongo_client()[MONGO_DATABASE]

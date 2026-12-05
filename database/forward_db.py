import logging
from datetime import datetime

from motor.motor_asyncio import AsyncIOMotorClient

import config

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

JOB_DOC_ID = "forward_job"
ADMINS_DOC_ID = "admins"
CHANNELS_DOC_ID = "channels"


class ForwardDB:
    def __init__(self):
        self.client = None
        self.col = None

    def _collection(self):
        if self.col is None:
            if not config.FORWARD_URI:
                raise RuntimeError("FORWARD_URI is not configured")
            self.client = AsyncIOMotorClient(
                config.FORWARD_URI, serverSelectionTimeoutMS=8000, maxPoolSize=10
            )
            self.col = self.client[config.FORWARD_DB_NAME][config.FORWARD_META_COLLECTION]
        return self.col

    async def init(self) -> bool:
        try:
            col = self._collection()
            await col.database.client.admin.command("ping")
            await col.update_one(
                {"_id": ADMINS_DOC_ID},
                {"$setOnInsert": {"ids": [], "updated_at": datetime.now()}},
                upsert=True,
            )
            await col.update_one(
                {"_id": CHANNELS_DOC_ID},
                {"$setOnInsert": {"ids": [], "updated_at": datetime.now()}},
                upsert=True,
            )
            return True
        except Exception as e:
            logger.error(f"Forward/meta database is not reachable: {e}")
            return False

    async def get_job(self):
        doc = await self._collection().find_one({"_id": JOB_DOC_ID})
        if not doc:
            return None
        data = dict(doc)
        data.pop("_id", None)
        return data

    async def save_job(self, data: dict):
        payload = {k: v for k, v in data.items() if k != "_id"}
        payload["updated_at"] = datetime.now()
        await self._collection().update_one(
            {"_id": JOB_DOC_ID}, {"$set": payload}, upsert=True
        )

    async def get_admins(self) -> list[int]:
        doc = await self._collection().find_one({"_id": ADMINS_DOC_ID}, {"ids": 1})
        return [int(x) for x in (doc or {}).get("ids", [])]

    async def add_admin(self, user_id: int) -> list[int]:
        uid = int(user_id)
        await self._collection().update_one(
            {"_id": ADMINS_DOC_ID},
            {"$addToSet": {"ids": uid}, "$set": {"updated_at": datetime.now()}},
            upsert=True,
        )
        return await self.get_admins()

    async def remove_admin(self, user_id: int) -> list[int]:
        uid = int(user_id)
        await self._collection().update_one(
            {"_id": ADMINS_DOC_ID},
            {"$pull": {"ids": uid}, "$set": {"updated_at": datetime.now()}},
            upsert=True,
        )
        return await self.get_admins()

    async def get_channels(self) -> list[int]:
        doc = await self._collection().find_one({"_id": CHANNELS_DOC_ID}, {"ids": 1})
        return [int(x) for x in (doc or {}).get("ids", [])]

    async def add_channel(self, channel_id: int) -> list[int]:
        cid = int(channel_id)
        await self._collection().update_one(
            {"_id": CHANNELS_DOC_ID},
            {"$addToSet": {"ids": cid}, "$set": {"updated_at": datetime.now()}},
            upsert=True,
        )
        return await self.get_channels()

    async def remove_channel(self, channel_id: int) -> list[int]:
        cid = int(channel_id)
        await self._collection().update_one(
            {"_id": CHANNELS_DOC_ID},
            {"$pull": {"ids": cid}, "$set": {"updated_at": datetime.now()}},
            upsert=True,
        )
        return await self.get_channels()

    async def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None
            self.col = None


forward_db = ForwardDB()

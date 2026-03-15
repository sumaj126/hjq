import asyncio
import hashlib
import json
import logging
import time
import urllib.parse

import aiohttp
import httpx

_LOGGER = logging.getLogger(__name__)

TOKEN_EXPIRED_MSG = "USER_TOKEN_OUTOFDATE"
HJQ_TOKEN_EXPIRED_MSG = "HJQ_TOKEN_OUTOFDATE"


class HJQApi:
    _instance = None
    _lock = asyncio.Lock()

    def __new__(cls, *args, **kwargs):
        if not cls._instance:
            cls._instance = super(HJQApi, cls).__new__(cls)
        return cls._instance

    def __init__(self, tel: str, pwd: str):
        if not hasattr(self, "initialized"):
            self.tel = tel
            self.pwd = pwd
            self.hjq_token = None
            self.pass_id = None
            self.auth = None
            self.initialized = True
            self._refresh_lock = asyncio.Lock()
            self._camera_cache = {}

    async def _clear_auth(self):
        """Clear all authentication tokens."""
        self.hjq_token = None
        self.pass_id = None
        self.auth = None
        _LOGGER.info("已清除所有认证信息")

    async def refresh_auth(self):
        """Force refresh all authentication tokens."""
        async with self._refresh_lock:
            if self.hjq_token is None and self.auth is None:
                return
            _LOGGER.info("正在刷新认证信息...")
            await self._clear_auth()
            await self.get_hjqtoken_passid()
            await self.get_video_auth()
            _LOGGER.info("认证信息刷新完成")

    async def get_hjqtoken_passid(self):
        if self.hjq_token and self.pass_id:
            return self.hjq_token, self.pass_id

        api = "https://base.hjq.komect.com/base/user/passwdLogin"
        body = json.dumps(
            {
                "virtualAuthdata": self.get_md5(self.pwd),
                "authType": "10",
                "userAccount": self.tel,
                "authdata": self.get_sha1("fetion.com.cn:" + self.pwd),
            }
        )
        headers = {"Content-Type": "application/json"}
        async with aiohttp.ClientSession() as client:
            resp = await client.post(api, data=body, headers=headers)
        _LOGGER.debug(await resp.text())
        if "Set-Cookie" not in resp.headers:
            return "", ""
        self.hjq_token = resp.headers["Set-Cookie"].split("=")[1].split(";")[0]
        self.pass_id = (await resp.json())["data"]["passId"]
        _LOGGER.info(f"hjq_token: {self.hjq_token} pass_id:{self.pass_id}")
        return self.hjq_token, self.pass_id

    async def get_video_auth(self, force_refresh: bool = False):
        if self.auth and not force_refresh:
            return self.auth
        if not self.hjq_token:
            await self.get_hjqtoken_passid()

        api = "https://video.komect.com/user/login/loginByHJQToken"
        ts = str(int(time.time() * 1000))
        body = {
            "HJQToken": self.hjq_token,
            "nonce": ts + "abcde",
            "passId": self.pass_id,
            "time": ts,
            "userId": self.tel,
        }
        body["sign"] = self.get_video_sign(body, api)
        body = urllib.parse.urlencode(body)
        headers = {
            "AppName": "hejiaqin",
            "DeviceId": "abc",
            "DeviceType": "ANDROID",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        async with aiohttp.ClientSession() as client:
            resp = await client.post(api, data=body, headers=headers)
            result = await resp.json()
            _LOGGER.debug(result)
        
        if "data" in result and "token" in result["data"]:
            self.auth = result["data"]["token"]
            _LOGGER.info(f"{self.tel} 登录成功 video auth: {self.auth}")
            return self.auth
        else:
            _LOGGER.error(f"获取 video auth 失败: {result}")
            return None

    async def get_api_key(self):
        api = "https://andlink.komect.com/espapi/cloud/json/loginByApp?cloudName=CMCC&keyType=0"
        headers = {"API_KEY": self.hjq_token + ":010108:15"}
        async with httpx.AsyncClient(verify=False) as client:
            resp = await client.get(api, headers=headers)
            _LOGGER.debug(await resp.text())

    async def get_camera_info(self):
        api = "https://video.komect.com/camera/core/api/bind/queryList"
        ts = str(int(time.time() * 1000))
        params = {
            "nonce": ts + "m5kjt",
            "number": "100",
            "page": "1",
            "time": ts,
            "user_id": self.tel,
        }
        params["sign"] = self.get_video_sign(params, api)
        headers = {
            "AppName": "hejiaqin",
            "DeviceId": "abc",
            "Version": "6.11.1",
            "DeviceType": "ANDROID",
            "AuthorizationToken": self.auth,
        }
        async with aiohttp.ClientSession() as client:
            resp = await client.get(api, params=params, headers=headers)
            result = await resp.json()
            _LOGGER.debug(result)
        
        if "data" not in result:
            if TOKEN_EXPIRED_MSG in result.get("msg", ""):
                _LOGGER.warning("get_camera_info: auth 过期，正在刷新...")
                await self.refresh_auth()
                return await self.get_camera_info()
            return None
        
        for cam in result["data"]:
            self._camera_cache[cam["mac_id"]] = cam
        
        return result["data"]

    async def get_live_addr(self, base_url, jwt, mac_id):
        result = await self._request_live_addr(base_url, jwt, mac_id)
        
        if result is None:
            _LOGGER.warning(f"get_live_addr: 获取失败，尝试刷新认证...")
            await self.refresh_auth()
            cam = self._camera_cache.get(mac_id)
            if cam:
                jwt = cam.get("jwtoken", jwt)
                base_url = cam.get("baseUrl", base_url)
            result = await self._request_live_addr(base_url, jwt, mac_id)
        
        return result

    async def _request_live_addr(self, base_url, jwt, mac_id):
        api = base_url + "/dcs/device/getLiveAddress"
        ts = str(int(time.time() * 1000))
        params = {
            "macId": mac_id,
            "nonce": ts + "gs08t",
            "requestTime": ts,
            "time": ts,
        }
        params["sign"] = self.get_video_sign(params, api)
        headers = {
            "AppName": "hejiaqin",
            "DeviceId": "abc",
            "Version": "6.11.1",
            "DeviceType": "ANDROID",
            "AuthorizationToken": self.auth,
            "AuthorizationJwtoken": jwt,
        }
        try:
            async with aiohttp.ClientSession() as client:
                resp = await client.get(api, params=params, headers=headers)
                result = await resp.json()
                _LOGGER.debug(result)
            
            if "data" not in result:
                if TOKEN_EXPIRED_MSG in result.get("msg", ""):
                    _LOGGER.warning("_request_live_addr: auth 过期")
                    return None
                _LOGGER.error(f"获取直播地址失败: {result}")
                return None

            return result["data"]["flv"]
        except Exception as e:
            _LOGGER.error(f"_request_live_addr 异常: {e}")
            return None

    async def keep_live_addr(self, base_url, jwt, mac_id):
        api = base_url + "/dcs/device/keepOpenLiveAddress"
        ts = str(int(time.time() * 1000))
        params = {
            "macId": mac_id,
            "nonce": ts + "gs08t",
            "time": ts,
        }
        params["sign"] = self.get_video_sign(params, api)
        headers = {
            "AppName": "hejiaqin",
            "DeviceId": "abc",
            "Version": "6.11.1",
            "DeviceType": "ANDROID",
            "AuthorizationToken": self.auth,
            "AuthorizationJwtoken": jwt,
            "Content-Type": "application/x-www-form-urlencoded",
        }
        params = urllib.parse.urlencode(params)
        try:
            async with aiohttp.ClientSession() as client:
                resp = await client.post(api, data=params, headers=headers)
                result = await resp.json()
                _LOGGER.debug(result)
            
            if TOKEN_EXPIRED_MSG in result.get("msg", ""):
                _LOGGER.warning("keep_live_addr: auth 过期，正在刷新...")
                await self.refresh_auth()
                return False
            return True
        except Exception as e:
            _LOGGER.error(f"keep_live_addr 异常: {e}")
            return False

    async def get_device_info(self, base_url, jwt, mac_id):
        api = base_url + "/dcs/device/fullInfo"
        ts = str(int(time.time() * 1000))
        params = {
            "macId": mac_id,
            "nonce": ts + "gs08t",
            "time": ts,
        }
        params["sign"] = self.get_video_sign(params, api)
        headers = {
            "AppName": "hejiaqin",
            "DeviceId": "abc",
            "Version": "6.11.1",
            "DeviceType": "ANDROID",
            "AuthorizationToken": self.auth,
            "AuthorizationJwtoken": jwt,
            "Content-Type": "application/x-www-form-urlencoded",
        }
        try:
            async with aiohttp.ClientSession() as client:
                resp = await client.get(api, params=params, headers=headers)
                result = await resp.json()
                _LOGGER.debug(result)
                
            if "data" not in result:
                if TOKEN_EXPIRED_MSG in result.get("msg", ""):
                    _LOGGER.warning("get_device_info: auth 过期，正在刷新...")
                    await self.refresh_auth()
                    return await self.get_device_info(base_url, jwt, mac_id)
                return None
            return result["data"]
        except Exception as e:
            _LOGGER.error(f"get_device_info 异常: {e}")
            return None

    @staticmethod
    def get_md5(value):
        md5_hash = hashlib.md5()
        md5_hash.update(value.encode("utf-8"))
        return md5_hash.hexdigest()

    @staticmethod
    def get_sha1(value):
        sha1_hash = hashlib.sha1()
        sha1_hash.update(value.encode("utf-8"))
        return sha1_hash.hexdigest()

    @staticmethod
    def get_video_sign(body, api):
        secret_key = "r8rw4d1kjwqgqqto9dwsq3ew0ip2np1b"
        s = ""
        for k in sorted(body):
            s += k + body[k]
        path = urllib.parse.urlparse(api).path
        s += path + secret_key
        return HJQApi.get_md5(s)


if __name__ == "__main__":
    api = HJQApi(tel="121", pwd="123@123")

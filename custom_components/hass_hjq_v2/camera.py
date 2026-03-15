"""Support for HeJiaQin Cameras V2."""

import asyncio
import logging

import aiohttp
from haffmpeg.tools import IMAGE_JPEG
from homeassistant.components.camera import Camera, CameraEntityFeature
from homeassistant.components.ffmpeg import async_get_image
from homeassistant.components.stream import Stream
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN
from .hjqapi import HJQApi

_LOGGER = logging.getLogger(__name__)

KEEPALIVE_INTERVAL = 15
MAX_RETRY_COUNT = 3
RETRY_DELAY = 2


async def async_setup_entry(
    hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback
):
    """Set up HeJiaQin cameras."""
    hejiaqin_api: HJQApi = hass.data[DOMAIN][entry.entry_id]
    
    auth_success = await hejiaqin_api.get_video_auth()
    if not auth_success:
        _LOGGER.error("视频服务认证失败")
        return
    
    cameras = await hejiaqin_api.get_camera_info()
    if not cameras:
        _LOGGER.warning("未找到任何摄像头")
        return
    
    entities = []
    for camera in cameras:
        dev_info = await hejiaqin_api.get_device_info(
            camera["baseUrl"], camera["jwtoken"], camera["mac_id"]
        )
        if dev_info:
            e = HeJiaQinCamera(hass, camera, dev_info, hejiaqin_api)
            entities.append(e)
    
    async_add_entities(entities)


class HeJiaQinCamera(Camera):
    """Representation of a HeJiaQin Camera."""

    _attr_is_streaming = True

    def __init__(self, hass, camera, dev_info, api):
        """Initialize the camera."""
        super().__init__()
        self.hass = hass
        self._camera = camera
        self._dev_info = dev_info
        self._api: HJQApi = api
        self._name = f"V2 {camera['mac_name']}"
        self._unique_id = f"v2_{camera['mac_id']}"
        self._attr_available = True
        self._stream_source = None
        self._attr_supported_features = CameraEntityFeature.STREAM
        self._stop_task = False
        self._keepalive_task = None

    @property
    def name(self):
        """Return the name of this camera."""
        return self._name

    @property
    def unique_id(self):
        """Return a unique ID."""
        return self._unique_id

    @property
    def use_stream_for_stills(self):
        return True

    @property
    def device_info(self):
        """Return device info for this camera."""
        return DeviceInfo(
            identifiers={(DOMAIN, self.unique_id)},
            name=self.name,
            manufacturer=self._dev_info.get("mac_model", "Unknown"),
            model=self._dev_info.get("mac_model", "Unknown"),
            sw_version=self._dev_info.get("firmware_model", "Unknown"),
        )

    @property
    def extra_state_attributes(self):
        """Return the extra state attributes of the camera."""
        return {
            "ip_address": self._dev_info.get("ip_address", "Unknown"),
            "mac_address": self._dev_info.get("mac_addr", "Unknown"),
        }

    async def async_added_to_hass(self):
        """When entity is added to hass."""
        self._keepalive_task = self.hass.async_create_task(self._keep_live_addr_loop())

    async def async_will_remove_from_hass(self):
        """Stop the task when entity is removed."""
        _LOGGER.info(f"{self._name} 实体被禁用或删除，停止保活任务")
        self._stop_task = True
        if self._keepalive_task:
            self._keepalive_task.cancel()
            try:
                await self._keepalive_task
            except asyncio.CancelledError:
                pass
        if self.stream:
            await self.stream.stop()
            self.stream = None

    async def async_camera_image(
        self, width: int | None = None, height: int | None = None
    ) -> bytes | None:
        """Return a still image response from the camera."""
        source = await self.stream_source()
        if not source:
            return None
        return await async_get_image(
            self.hass,
            source,
            output_format=IMAGE_JPEG,
        )

    async def async_create_stream(self) -> Stream | None:
        """Create a Stream for stream_source."""
        _LOGGER.info(f"{self._name} 开始获取直播流...")
        try:
            if self.stream:
                await self.stream.stop()
            self.stream = None
            self.stream = await super().async_create_stream()
            if self.stream:
                self.stream.dynamic_stream_settings.preload_stream = True
            return self.stream
        except Exception as e:
            _LOGGER.error(f"创建流失败 {self._name}: {e}")
            return None

    async def stream_source(self) -> str | None:
        """Return the stream source."""
        if self._stream_source is None:
            self._stream_source = await self._get_live_addr_with_retry()
        return self._stream_source

    async def _get_live_addr_with_retry(self) -> str | None:
        """Get live address with retry logic."""
        for attempt in range(MAX_RETRY_COUNT):
            addr = await self._api.get_live_addr(
                self._camera["baseUrl"], 
                self._camera["jwtoken"], 
                self._camera["mac_id"]
            )
            if addr:
                _LOGGER.info(f"{self._name} 获取到直播流：{addr}")
                return addr
            
            _LOGGER.warning(f"{self._name} 获取直播流失败，尝试 {attempt + 1}/{MAX_RETRY_COUNT}")
            if attempt < MAX_RETRY_COUNT - 1:
                await asyncio.sleep(RETRY_DELAY)
        
        _LOGGER.error(f"{self._name} 获取直播流失败，已重试 {MAX_RETRY_COUNT} 次")
        return None

    async def _refresh_camera_info(self):
        """Refresh camera info from API."""
        try:
            cameras = await self._api.get_camera_info()
            if cameras:
                for cam in cameras:
                    if cam["mac_id"] == self._camera["mac_id"]:
                        self._camera = cam
                        return True
        except Exception as e:
            _LOGGER.error(f"{self._name} 刷新摄像头信息失败: {e}")
        return False

    async def _check_stream_valid(self) -> bool:
        """Check if stream source is still valid."""
        if not self._stream_source:
            return False
        
        timeout = aiohttp.ClientTimeout(total=3)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get(self._stream_source) as response:
                    return response.status == 200
        except Exception:
            return False

    async def _keep_live_addr_loop(self):
        """Keep live address alive with proper error handling."""
        await asyncio.sleep(3)
        _LOGGER.info(f"{self._name} 开始保活循环")

        consecutive_failures = 0
        max_consecutive_failures = 5

        while not self._stop_task:
            try:
                if not self.enabled:
                    _LOGGER.info(f"{self._name} 已被禁用，停止保活循环")
                    break

                if self.hass.states.get(self.entity_id) is None:
                    _LOGGER.info(f"{self._name} 已被删除，停止保活循环")
                    break

                if not self._stream_source:
                    _LOGGER.debug(f"{self._name} 播放地址为空，尝试获取...")
                    self._stream_source = await self._get_live_addr_with_retry()
                    if not self._stream_source:
                        await asyncio.sleep(10)
                        continue

                if not await self._check_stream_valid():
                    _LOGGER.warning(f"{self._name} 播放地址无效，刷新中...")
                    await self._refresh_camera_info()
                    self._stream_source = await self._get_live_addr_with_retry()
                    
                    if self._stream_source and self.stream:
                        try:
                            self.stream.update_source(self._stream_source)
                            _LOGGER.info(f"{self._name} 已更新播放地址")
                        except Exception as e:
                            _LOGGER.error(f"{self._name} 更新播放地址失败: {e}")

                success = await self._api.keep_live_addr(
                    self._camera["baseUrl"], 
                    self._camera["jwtoken"], 
                    self._camera["mac_id"]
                )
                
                if success:
                    consecutive_failures = 0
                    _LOGGER.debug(f"{self._name} 保活成功")
                else:
                    consecutive_failures += 1
                    _LOGGER.warning(f"{self._name} 保活失败 ({consecutive_failures}/{max_consecutive_failures})")
                    
                    if consecutive_failures >= max_consecutive_failures:
                        _LOGGER.error(f"{self._name} 连续保活失败，尝试刷新认证...")
                        await self._api.refresh_auth()
                        await self._refresh_camera_info()
                        consecutive_failures = 0

                await asyncio.sleep(KEEPALIVE_INTERVAL)

            except asyncio.CancelledError:
                _LOGGER.info(f"{self._name} 保活任务被取消")
                break
            except Exception as e:
                _LOGGER.error(f"{self._name} 保活循环异常: {e}")
                await asyncio.sleep(5)

        _LOGGER.info(f"{self._name} 保活循环结束")

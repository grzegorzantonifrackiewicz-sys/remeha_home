"""Platform for sensor integration."""

from __future__ import annotations
import logging


from homeassistant.components.sensor import (
    RestoreSensor,
    SensorDeviceClass,
    SensorEntity,
    SensorEntityDescription,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity
import homeassistant.util.dt as dt_util

from .const import (
    APPLIANCE_ENERGY_TOTAL_TYPES,
    APPLIANCE_SENSOR_TYPES,
    CLIMATE_ZONE_SENSOR_TYPES,
    DOMAIN,
    HOT_WATER_ZONE_SENSOR_TYPES,
)
from .coordinator import RemehaHomeUpdateCoordinator

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback
) -> None:
    """Set up the Remeha Home sensor entities from a config entry."""
    coordinator = hass.data[DOMAIN][entry.entry_id]["coordinator"]

    entities = []
    for appliance in coordinator.data["appliances"]:
        appliance_id = appliance["applianceId"]
        for entity_description in APPLIANCE_SENSOR_TYPES:
            entities.append(
                RemehaHomeSensor(coordinator, appliance_id, entity_description)
            )
        for entity_description in APPLIANCE_ENERGY_TOTAL_TYPES:
            entities.append(
                RemehaHomeEnergyTotalSensor(
                    coordinator, appliance_id, entity_description
                )
            )

        for climate_zone in appliance["climateZones"]:
            climate_zone_id = climate_zone["climateZoneId"]
            for entity_description in CLIMATE_ZONE_SENSOR_TYPES:
                entities.append(
                    RemehaHomeSensor(coordinator, climate_zone_id, entity_description)
                )

        for hot_water_zone in appliance["hotWaterZones"]:
            hot_water_zone_id = hot_water_zone["hotWaterZoneId"]
            for entity_description in HOT_WATER_ZONE_SENSOR_TYPES:
                entities.append(
                    RemehaHomeSensor(coordinator, hot_water_zone_id, entity_description)
                )

    async_add_entities(entities)


class RemehaHomeSensor(CoordinatorEntity, SensorEntity):
    """Representation of a Sensor."""

    _attr_has_entity_name = True

    def __init__(
        self,
        coordinator: RemehaHomeUpdateCoordinator,
        item_id: str,
        entity_description: SensorEntityDescription,
    ) -> None:
        """Create a Remeha Home sensor entity."""
        super().__init__(coordinator)
        self.entity_description = entity_description
        self.item_id = item_id
        self._attr_unique_id = "_".join([DOMAIN, self.item_id, entity_description.key])

    @property
    def _data(self):
        """Return the appliance data for this sensor."""
        return self.coordinator.get_by_id(self.item_id)

    @property
    def native_value(self):
        """Return the measurement value for this sensor."""
        data = self._data
        for part in self.entity_description.key.split("."):
            # If the key is missing for some reason, don't crash, instead return None
            if part not in data:
                _LOGGER.warning(
                    "Key not found in data: %s", self.entity_description.key
                )
                return None
            data = data[part]
        value = data

        if self.entity_description.device_class == SensorDeviceClass.TIMESTAMP:
            return dt_util.parse_datetime(value).replace(
                tzinfo=dt_util.DEFAULT_TIME_ZONE
            )

        return value

    @property
    def device_info(self) -> DeviceInfo:
        """Return device info for this device."""
        return self.coordinator.get_device_info(self.item_id)


class RemehaHomeEnergyTotalSensor(CoordinatorEntity, RestoreSensor):
    """Lifetime energy counter built from the daily consumption values.

    The cloud reports the consumption of a UTC day as a value that grows
    during the day, with a delay of 1-2 hours. The last hours of a day
    therefore arrive after the day has ended, when the "today" value has
    already reset. This sensor remembers the last value seen for today and
    yesterday and adds every increase of either day to a total that never
    resets.
    """

    # Days in last_daily_values are UTC dates since 0.3.1 (0.3.0 used local
    # dates with values of the wrong day); other bases are discarded.
    _DAY_BASIS = "utc"

    _attr_has_entity_name = True
    _unrecorded_attributes = frozenset({"last_daily_values", "day_basis"})

    def __init__(
        self,
        coordinator: RemehaHomeUpdateCoordinator,
        item_id: str,
        entity_description: SensorEntityDescription,
    ) -> None:
        """Create a Remeha Home lifetime energy sensor."""
        super().__init__(coordinator)
        self.entity_description = entity_description
        self.item_id = item_id
        self._attr_unique_id = "_".join(
            [DOMAIN, self.item_id, "total", entity_description.key]
        )
        self._total: float | None = None
        self._seen: dict[str, float] = {}
        self._baseline_needed = False

    async def async_added_to_hass(self) -> None:
        """Restore the total and the last daily values."""
        await super().async_added_to_hass()
        if (last := await self.async_get_last_sensor_data()) is not None:
            try:
                self._total = float(last.native_value)
            except (TypeError, ValueError):
                self._total = None
        if (state := await self.async_get_last_state()) is not None:
            seen = state.attributes.get("last_daily_values")
            if state.attributes.get("day_basis") != self._DAY_BASIS:
                # Values from an older version: keep the total, take a new
                # baseline instead of comparing with days of another basis.
                self._baseline_needed = self._total is not None
            elif isinstance(seen, dict):
                self._seen = {str(k): float(v) for k, v in seen.items()}
        self._process()

    @callback
    def _handle_coordinator_update(self) -> None:
        self._process()
        super()._handle_coordinator_update()

    def _process(self) -> None:
        appliance = self.coordinator.get_by_id(self.item_id) or {}
        records = [
            r
            for r in (
                appliance.get("consumptionDataYesterday"),
                appliance.get("consumptionData"),
            )
            if r and r.get("day")
        ]
        if not records:
            return
        first_run = self._total is None or self._baseline_needed
        self._baseline_needed = False
        if self._total is None:
            self._total = 0.0
        for record in records:
            day = record["day"]
            try:
                value = float(record.get(self.entity_description.key) or 0.0)
            except (TypeError, ValueError):
                continue
            previous = self._seen.get(day)
            if previous is None:
                # A new day starts at 0; on the very first run only take a
                # baseline so that history is not counted twice.
                previous = value if first_run else 0.0
            if value > previous:
                self._total = round(self._total + value - previous, 3)
            self._seen[day] = max(value, self._seen.get(day, value))
        # Keep only the days still reported by the coordinator
        keep = {r["day"] for r in records}
        self._seen = {d: v for d, v in self._seen.items() if d in keep}

    @property
    def native_value(self):
        """Return the lifetime total."""
        return self._total

    @property
    def extra_state_attributes(self):
        """Expose the per-day values used to compute the total."""
        return {"last_daily_values": dict(self._seen), "day_basis": self._DAY_BASIS}

    @property
    def device_info(self) -> DeviceInfo:
        """Return device info for this device."""
        return self.coordinator.get_device_info(self.item_id)

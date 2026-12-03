"""Contract tests: the pydantic models match the columns the plan and generator write."""

from models.device import AccuracyProfile, Behavior, Device, Platform, SpoofPattern
from models.tenant import Industry, PlanTier, Tenant


def test_tenant_model_fields():
    assert set(Tenant.model_fields) == {
        "tenant_id", "name", "plan_tier", "industry", "target_devices",
        "is_whale", "home_region", "timezone", "created_at",
    }
    assert PlanTier.FREE.value == 0
    assert Industry.RETAIL.value == 0


def test_device_model_fields():
    assert set(Device.model_fields) == {
        "device_id", "tenant_id", "platform", "sdk_version", "accuracy_profile", "behavior",
        "expected_daily_pings", "home_lat", "home_lng", "anchors", "is_spoofer", "spoof_pattern",
        "installed_at",
    }
    assert Platform.IOS.value == "ios"
    assert AccuracyProfile.HIGH.value == "high"
    assert Behavior.DRIVING.value == "driving"
    assert SpoofPattern.NONE.value == "none"

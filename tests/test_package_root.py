import relayna


def test_package_root_exports_service_and_version() -> None:
    assert relayna.__all__ == ["FeedbackPendingError", "RelaynaService", "__version__"]
    assert hasattr(relayna, "__version__")
    assert not hasattr(relayna, "RelaynaRabbitClient")

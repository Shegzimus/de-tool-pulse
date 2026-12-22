import pulse


def test_package_exposes_version() -> None:
    assert pulse.__version__ == "0.1.0"

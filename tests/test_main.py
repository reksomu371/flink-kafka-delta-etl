"""Tests for the main entry point."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from etl.main import configure_logging, main, parse_args


class TestParseArgs:
    def test_defaults(self) -> None:
        args = parse_args([])
        assert args.config is None
        assert args.dry_run is False

    def test_config_flag(self) -> None:
        args = parse_args(["--config", "/path/to/config.yaml"])
        assert args.config == "/path/to/config.yaml"

    def test_dry_run_flag(self) -> None:
        args = parse_args(["--dry-run"])
        assert args.dry_run is True

    def test_combined_flags(self) -> None:
        args = parse_args(["--config", "test.yaml", "--dry-run"])
        assert args.config == "test.yaml"
        assert args.dry_run is True


class TestConfigureLogging:
    def test_info_level(self) -> None:
        configure_logging("INFO")

    def test_debug_level(self) -> None:
        configure_logging("DEBUG")


class TestMain:
    @patch("etl.main.build_pipeline")
    @patch("etl.main.create_flink_env")
    @patch("etl.main.load_config")
    def test_dry_run(
        self,
        mock_load: MagicMock,
        mock_env: MagicMock,
        mock_build: MagicMock,
        tmp_path: str,
    ) -> None:
        from etl.config import PipelineConfig

        mock_load.return_value = PipelineConfig()
        main(["--dry-run"])
        mock_load.assert_called_once()
        mock_env.assert_not_called()
        mock_build.assert_not_called()

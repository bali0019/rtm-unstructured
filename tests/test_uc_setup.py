"""Tests for setup/uc_setup.py"""

from unittest.mock import MagicMock, patch

import pytest

from setup.uc_setup import UCSetup, run_databricks_cli


@pytest.fixture
def uc_setup():
    """Create a UCSetup instance for testing."""
    return UCSetup(
        catalog_name="test_catalog",
        schema_name="test_schema",
        databricks_profile="test-profile",
        volume_name="test_volume",
        sp_display_name="test-sp",
        secrets_scope="test-scope",
    )


class TestRunDatabricksCLI:
    """Tests for the databricks CLI wrapper."""

    @patch("setup.uc_setup.subprocess.run")
    def test_successful_json_output(self, mock_run):
        """Parses JSON output from successful CLI call."""
        mock_run.return_value = MagicMock(
            returncode=0,
            stdout='{"name": "test-cred", "aws_iam_role": {"external_id": "abc"}}',
            stderr="",
        )

        success, output = run_databricks_cli(
            ["storage-credentials", "get", "test-cred"], "test-profile"
        )

        assert success is True
        assert output["name"] == "test-cred"

    @patch("setup.uc_setup.subprocess.run")
    def test_cli_failure(self, mock_run):
        """Returns failure on non-zero exit code."""
        mock_run.return_value = MagicMock(
            returncode=1,
            stdout="",
            stderr="Error: resource not found",
        )

        success, output = run_databricks_cli(
            ["storage-credentials", "get", "missing"], "test-profile"
        )

        assert success is False
        assert output is None

    @patch("setup.uc_setup.subprocess.run")
    def test_cli_profile_passed(self, mock_run):
        """Passes --profile flag to databricks CLI."""
        mock_run.return_value = MagicMock(returncode=0, stdout="{}", stderr="")

        run_databricks_cli(["schemas", "get", "cat.schema"], "my-profile")

        cmd = mock_run.call_args[0][0]
        assert "--profile" in cmd
        assert "my-profile" in cmd

    @patch("setup.uc_setup.subprocess.run")
    def test_cli_not_found(self, mock_run):
        """Handles missing databricks CLI gracefully."""
        mock_run.side_effect = FileNotFoundError()

        success, output = run_databricks_cli(["schemas", "list"], "test-profile")

        assert success is False
        assert output is None


class TestCreateManagedVolume:
    """Tests for managed volume creation."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_volume_new(self, mock_cli, uc_setup):
        """Creates a new managed volume when it does not exist."""
        mock_cli.side_effect = [
            (False, None),  # check_volume_exists -> not found
            (True, {"name": "test_volume"}),  # create volume
        ]

        result = uc_setup.create_volume()

        assert result is True
        create_call = mock_cli.call_args_list[1]
        args = create_call[0][0]
        assert "MANAGED" in args
        assert "--storage-location" not in args

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_volume_exists(self, mock_cli, uc_setup):
        """Returns True when volume already exists."""
        mock_cli.return_value = (True, {"name": "test_volume"})

        result = uc_setup.create_volume()

        assert result is True
        assert mock_cli.call_count == 1  # Only the existence check


class TestCreateServicePrincipal:
    """Tests for service principal creation."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_sp_new(self, mock_cli, uc_setup):
        """Creates a new service principal when it does not exist."""
        mock_cli.side_effect = [
            (True, {"Resources": []}),  # check_sp_exists -> not found
            (True, {"id": "sp-123", "displayName": "test-sp"}),  # create SP
        ]

        success, sp_id = uc_setup.create_service_principal()

        assert success is True
        assert sp_id == "sp-123"

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_sp_exists(self, mock_cli, uc_setup):
        """Returns existing SP when it already exists."""
        mock_cli.return_value = (
            True,
            {"Resources": [{"displayName": "test-sp", "id": "sp-existing"}]},
        )

        success, sp_id = uc_setup.create_service_principal()

        assert success is True
        assert sp_id == "sp-existing"
        assert mock_cli.call_count == 1  # Only the list call

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_sp_failure(self, mock_cli, uc_setup):
        """Handles SP creation failure."""
        mock_cli.side_effect = [
            (True, {"Resources": []}),  # check_sp_exists -> not found
            (False, None),  # create SP -> failure
        ]

        success, sp_id = uc_setup.create_service_principal()

        assert success is False
        assert sp_id is None


class TestCreateOAuthSecret:
    """Tests for OAuth secret creation."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_secret_success(self, mock_cli, uc_setup):
        """Creates OAuth secret and returns client_id/client_secret."""
        mock_cli.return_value = (
            True,
            {"id": "client-id-123", "secret": "client-secret-456"},
        )

        success, client_id, client_secret = uc_setup.create_sp_oauth_secret("sp-123")

        assert success is True
        assert client_id == "client-id-123"
        assert client_secret == "client-secret-456"

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_secret_failure(self, mock_cli, uc_setup):
        """Handles OAuth secret creation failure."""
        mock_cli.return_value = (False, None)

        success, client_id, client_secret = uc_setup.create_sp_oauth_secret("sp-123")

        assert success is False
        assert client_id is None
        assert client_secret is None

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_secret_missing_fields(self, mock_cli, uc_setup):
        """Fails when response is missing required fields."""
        mock_cli.return_value = (True, {"id": "client-id-123"})  # missing "secret"

        success, client_id, client_secret = uc_setup.create_sp_oauth_secret("sp-123")

        assert success is False


class TestGrantPermissions:
    """Tests for SQL GRANT execution."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_grant_all_succeed(self, mock_cli, uc_setup):
        """All 5 GRANT statements execute successfully."""
        mock_cli.return_value = (True, None)

        result = uc_setup.grant_sp_permissions("sp-123")

        assert result is True
        assert mock_cli.call_count == 5

    @patch("setup.uc_setup.run_databricks_cli")
    def test_grant_stops_on_failure(self, mock_cli, uc_setup):
        """Stops granting on first failure."""
        mock_cli.side_effect = [
            (True, None),   # USE CATALOG -> success
            (False, None),  # USE SCHEMA -> failure
        ]

        result = uc_setup.grant_sp_permissions("sp-123")

        assert result is False
        assert mock_cli.call_count == 2


class TestCreateSecretsScope:
    """Tests for secrets scope creation."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_scope_new(self, mock_cli, uc_setup):
        """Creates a new secrets scope when it does not exist."""
        mock_cli.side_effect = [
            (True, {"scopes": []}),  # check_secrets_scope_exists -> not found
            (True, None),  # create scope
        ]

        result = uc_setup.create_secrets_scope()

        assert result is True

    @patch("setup.uc_setup.run_databricks_cli")
    def test_create_scope_exists(self, mock_cli, uc_setup):
        """Returns True when scope already exists."""
        mock_cli.return_value = (
            True,
            {"scopes": [{"name": "test-scope"}]},
        )

        result = uc_setup.create_secrets_scope()

        assert result is True
        assert mock_cli.call_count == 1  # Only the list call


class TestPutSecrets:
    """Tests for secret storage."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_put_single_secret(self, mock_cli, uc_setup):
        """Stores a single secret."""
        mock_cli.return_value = (True, None)

        result = uc_setup.put_secret("my_key", "my_value")

        assert result is True
        args = mock_cli.call_args[0][0]
        assert "put-secret" in args
        assert "test-scope" in args
        assert "my_key" in args

    @patch("setup.uc_setup.run_databricks_cli")
    def test_put_all_secrets_success(self, mock_cli, uc_setup):
        """Stores all 4 secrets successfully."""
        mock_cli.return_value = (True, None)

        result = uc_setup.put_all_secrets("ak", "sk", "cid", "csecret")

        assert result is True
        assert mock_cli.call_count == 4

    @patch("setup.uc_setup.run_databricks_cli")
    def test_put_all_secrets_partial_failure(self, mock_cli, uc_setup):
        """Stops on first failure when storing secrets."""
        mock_cli.side_effect = [
            (True, None),   # aws_access_key -> success
            (True, None),   # aws_secret_key -> success
            (False, None),  # client_id -> failure
        ]

        result = uc_setup.put_all_secrets("ak", "sk", "cid", "csecret")

        assert result is False
        assert mock_cli.call_count == 3


class TestSetupIdempotent:
    """Tests for the full setup flow with idempotent behavior."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_full_setup_flow(self, mock_cli, uc_setup):
        """Full setup creates all resources in order."""
        mock_cli.side_effect = [
            # check_schema_exists -> not found
            (False, None),
            # create_schema
            (True, {"name": "test_schema"}),
            # check_volume_exists -> not found
            (False, None),
            # create_volume
            (True, {"name": "test_volume"}),
            # check_sp_exists (list SPs) -> not found
            (True, {"Resources": []}),
            # create_service_principal
            (True, {"id": "sp-123", "displayName": "test-sp"}),
            # create_sp_oauth_secret
            (True, {"id": "client-id", "secret": "client-secret"}),
            # grant_sp_permissions (5 grants)
            (True, None),
            (True, None),
            (True, None),
            (True, None),
            (True, None),
            # check_secrets_scope_exists -> not found
            (True, {"scopes": []}),
            # create_secrets_scope
            (True, None),
            # put_all_secrets (4 secrets)
            (True, None),
            (True, None),
            (True, None),
            (True, None),
        ]

        results = uc_setup.setup(
            aws_access_key="test-ak",
            aws_secret_key="test-sk",
        )

        assert results["schema_created"] is True
        assert results["volume_created"] is True
        assert results["sp_created"] is True
        assert results["sp_secret_created"] is True
        assert results["sp_permissions_granted"] is True
        assert results["secrets_scope_created"] is True
        assert results["secrets_stored"] is True

    @patch("setup.uc_setup.run_databricks_cli")
    def test_setup_all_exist(self, mock_cli, uc_setup):
        """Setup is idempotent when all resources already exist."""
        mock_cli.side_effect = [
            # check_schema_exists -> found
            (True, {"name": "test_schema"}),
            # check_volume_exists -> found
            (True, {"name": "test_volume"}),
            # check_sp_exists -> found
            (True, {"Resources": [{"displayName": "test-sp", "id": "sp-existing"}]}),
            # create_sp_oauth_secret (always creates a new one)
            (True, {"id": "client-id", "secret": "client-secret"}),
            # grant_sp_permissions (5 grants - idempotent)
            (True, None),
            (True, None),
            (True, None),
            (True, None),
            (True, None),
            # check_secrets_scope_exists -> found
            (True, {"scopes": [{"name": "test-scope"}]}),
            # put_all_secrets (4 secrets - overwrites)
            (True, None),
            (True, None),
            (True, None),
            (True, None),
        ]

        results = uc_setup.setup(
            aws_access_key="test-ak",
            aws_secret_key="test-sk",
        )

        assert results["schema_created"] is True
        assert results["volume_created"] is True
        assert results["sp_created"] is True
        assert results["sp_secret_created"] is True
        assert results["secrets_scope_created"] is True
        assert results["secrets_stored"] is True


class TestCleanup:
    """Tests for cleanup behavior."""

    @patch("setup.uc_setup.run_databricks_cli")
    def test_cleanup_deletes_volume_and_scope(self, mock_cli, uc_setup):
        """Cleanup deletes volume and secrets scope."""
        mock_cli.return_value = (True, None)

        uc_setup.cleanup(delete_sp=False)

        assert mock_cli.call_count == 2
        calls = [c[0][0] for c in mock_cli.call_args_list]
        # First call: delete volume
        assert "volumes" in calls[0]
        assert "delete" in calls[0]
        # Second call: delete secrets scope
        assert "secrets" in calls[1]
        assert "delete-scope" in calls[1]

    @patch("setup.uc_setup.run_databricks_cli")
    def test_cleanup_with_delete_sp(self, mock_cli, uc_setup):
        """Cleanup also deletes SP when delete_sp=True."""
        mock_cli.side_effect = [
            (True, None),  # delete volume
            (True, None),  # delete secrets scope
            # check_sp_exists -> found
            (True, {"Resources": [{"displayName": "test-sp", "id": "sp-123"}]}),
            (True, None),  # delete SP
        ]

        uc_setup.cleanup(delete_sp=True)

        assert mock_cli.call_count == 4
        delete_sp_call = mock_cli.call_args_list[3][0][0]
        assert "service-principals" in delete_sp_call
        assert "delete" in delete_sp_call
        assert "sp-123" in delete_sp_call

    @patch("setup.uc_setup.run_databricks_cli")
    def test_cleanup_sp_not_found(self, mock_cli, uc_setup):
        """Cleanup handles already-deleted SP gracefully."""
        mock_cli.side_effect = [
            (True, None),  # delete volume
            (True, None),  # delete secrets scope
            (True, {"Resources": []}),  # check_sp_exists -> not found
        ]

        # Should not raise
        uc_setup.cleanup(delete_sp=True)

        assert mock_cli.call_count == 3

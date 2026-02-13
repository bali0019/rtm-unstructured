#!/usr/bin/env python3
"""
Databricks Unity Catalog Setup Script

Creates UC resources for the RTM benchmark demo:
- Schema (via databricks CLI)
- Managed Volume (via databricks CLI)
- Service Principal with OAuth secret
- SQL GRANTs for SP on catalog/schema
- Secrets scope with AWS + SP credentials

All operations are idempotent.
"""

import argparse
import json
import logging
import os
import subprocess
import sys
from typing import Dict, Optional, Tuple

from dotenv import load_dotenv

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


def get_env(key: str, default: str = "") -> str:
    """Get environment variable with optional default."""
    return os.getenv(key, default).strip()


def run_databricks_cli(args: list, profile: str) -> Tuple[bool, Optional[Dict]]:
    """
    Run a databricks CLI command and return parsed JSON output.

    Args:
        args: List of CLI arguments (e.g. ["schemas", "create", ...])
        profile: Databricks CLI profile name

    Returns:
        Tuple of (success, parsed_json_output_or_None)
    """
    cmd = ["databricks"] + args + ["--profile", profile]
    logger.info(f"Running: {' '.join(cmd)}")

    try:
        result = subprocess.run(
            cmd, capture_output=True, text=True, timeout=120
        )

        if result.returncode != 0:
            stderr = result.stderr.strip()
            logger.error(f"Databricks CLI failed (exit code {result.returncode}): {stderr}")
            return False, None

        stdout = result.stdout.strip()
        if not stdout:
            return True, None

        try:
            return True, json.loads(stdout)
        except json.JSONDecodeError:
            logger.debug(f"CLI output is not JSON: {stdout}")
            return True, None

    except FileNotFoundError:
        logger.error("Databricks CLI not found. Install with: pip install databricks-cli")
        return False, None
    except subprocess.TimeoutExpired:
        logger.error("Databricks CLI command timed out after 120 seconds")
        return False, None


class UCSetup:
    """Manages Databricks Unity Catalog resource creation."""

    def __init__(
        self,
        catalog_name: str = "",
        schema_name: str = "",
        databricks_profile: str = "e2demo-aws",
        volume_name: str = "source_pdfs",
        sp_display_name: str = "rtm-benchmark-sp",
        secrets_scope: str = "rtm-benchmark-scope",
        rtm_table_name: str = "",
    ):
        """
        Initialize the UC setup manager.

        Args:
            catalog_name: Unity Catalog catalog name
            schema_name: Schema name within the catalog
            databricks_profile: Databricks CLI profile
            volume_name: Name for the managed volume
            sp_display_name: Display name for the service principal
            secrets_scope: Name for the Databricks secrets scope
            rtm_table_name: RTM Delta table name (for Zerobus table-level grants)
        """
        self.catalog_name = catalog_name
        self.schema_name = schema_name
        self.databricks_profile = databricks_profile
        self.volume_name = volume_name
        self.sp_display_name = sp_display_name
        self.secrets_scope = secrets_scope
        self.rtm_table_name = rtm_table_name

    # ---- Schema ----

    def check_schema_exists(self) -> bool:
        """Check if schema already exists."""
        full_name = f"{self.catalog_name}.{self.schema_name}"
        success, output = run_databricks_cli(
            ["schemas", "get", full_name],
            self.databricks_profile,
        )
        if success and output:
            logger.info(f"Schema '{full_name}' already exists")
            return True
        return False

    def create_schema(self) -> bool:
        """
        Create schema if it does not exist.

        Returns:
            True on success
        """
        if self.check_schema_exists():
            return True

        success, output = run_databricks_cli(
            [
                "schemas",
                "create",
                "--catalog-name", self.catalog_name,
                "--name", self.schema_name,
                "--comment", "Schema for RTM benchmark data",
            ],
            self.databricks_profile,
        )

        if success:
            logger.info(f"Schema '{self.catalog_name}.{self.schema_name}' created")
            return True

        logger.error("Failed to create schema")
        return False

    # ---- Managed Volume ----

    def check_volume_exists(self) -> bool:
        """Check if volume already exists."""
        full_name = f"{self.catalog_name}.{self.schema_name}.{self.volume_name}"
        success, output = run_databricks_cli(
            ["volumes", "read", full_name],
            self.databricks_profile,
        )
        if success and output:
            logger.info(f"Volume '{full_name}' already exists")
            return True
        return False

    def create_volume(self) -> bool:
        """
        Create managed volume under catalog.schema.

        Returns:
            True on success
        """
        if self.check_volume_exists():
            return True

        success, output = run_databricks_cli(
            [
                "volumes",
                "create",
                self.catalog_name,
                self.schema_name,
                self.volume_name,
                "MANAGED",
                "--comment", "Managed volume for RTM benchmark source PDFs",
            ],
            self.databricks_profile,
        )

        if success:
            full_name = f"{self.catalog_name}.{self.schema_name}.{self.volume_name}"
            logger.info(f"Volume '{full_name}' created")
            return True

        logger.error("Failed to create volume")
        return False

    # ---- Service Principal ----

    def check_sp_exists(self) -> Tuple[bool, Optional[str]]:
        """
        Check if a service principal with sp_display_name already exists.

        Returns:
            Tuple of (exists, application_id_or_None)
        """
        success, output = run_databricks_cli(
            ["service-principals", "list", "-o", "json"],
            self.databricks_profile,
        )
        if not success or not output:
            return False, None

        sp_list = output if isinstance(output, list) else output.get("Resources", [])
        for sp in sp_list:
            if sp.get("displayName") == self.sp_display_name:
                sp_id = str(sp.get("id", sp.get("applicationId", "")))
                logger.info(
                    f"Service principal '{self.sp_display_name}' already exists (id={sp_id})"
                )
                return True, sp_id

        return False, None

    def create_service_principal(self) -> Tuple[bool, Optional[str]]:
        """
        Create a service principal if it does not exist.

        Returns:
            Tuple of (success, application_id)
        """
        exists, sp_id = self.check_sp_exists()
        if exists:
            return True, sp_id

        success, output = run_databricks_cli(
            [
                "service-principals",
                "create",
                "--display-name", self.sp_display_name,
                "--json", json.dumps({"displayName": self.sp_display_name}),
            ],
            self.databricks_profile,
        )

        if not success or not output:
            logger.error("Failed to create service principal")
            return False, None

        sp_id = str(output.get("id", output.get("applicationId", "")))
        logger.info(f"Service principal '{self.sp_display_name}' created (id={sp_id})")
        return True, sp_id

    def create_sp_oauth_secret(self, sp_id: str) -> Tuple[bool, Optional[str], Optional[str]]:
        """
        Create an OAuth secret for a service principal.

        Args:
            sp_id: Service principal application ID

        Returns:
            Tuple of (success, client_id, client_secret)
        """
        success, output = run_databricks_cli(
            ["service-principals", "create-secret", sp_id],
            self.databricks_profile,
        )

        if not success or not output:
            logger.error(f"Failed to create OAuth secret for SP {sp_id}")
            return False, None, None

        client_id = output.get("id", output.get("client_id", ""))
        client_secret = output.get("secret", output.get("client_secret", ""))

        if not client_id or not client_secret:
            logger.error("OAuth secret created but missing client_id or client_secret in response")
            return False, None, None

        logger.info(f"OAuth secret created for SP {sp_id} (client_id={client_id})")
        return True, client_id, client_secret

    def grant_sp_permissions(self, sp_id: str) -> bool:
        """
        Grant the service principal permissions on catalog and schema via SQL.

        Grants: USE CATALOG, USE SCHEMA, CREATE TABLE, MODIFY, SELECT

        Args:
            sp_id: Service principal application ID

        Returns:
            True on success
        """
        grants = [
            f"GRANT USE CATALOG ON CATALOG `{self.catalog_name}` TO `{self.sp_display_name}`",
            f"GRANT USE SCHEMA ON SCHEMA `{self.catalog_name}`.`{self.schema_name}` TO `{self.sp_display_name}`",
            f"GRANT CREATE TABLE ON SCHEMA `{self.catalog_name}`.`{self.schema_name}` TO `{self.sp_display_name}`",
            f"GRANT MODIFY ON SCHEMA `{self.catalog_name}`.`{self.schema_name}` TO `{self.sp_display_name}`",
            f"GRANT SELECT ON SCHEMA `{self.catalog_name}`.`{self.schema_name}` TO `{self.sp_display_name}`",
        ]

        for grant_sql in grants:
            success, output = run_databricks_cli(
                ["sql", "execute", "--statement", grant_sql],
                self.databricks_profile,
            )
            if not success:
                logger.error(f"Failed to execute: {grant_sql}")
                return False
            logger.info(f"Granted: {grant_sql}")

        logger.info(f"All permissions granted to SP '{self.sp_display_name}'")
        return True

    def grant_sp_table_permissions(self, sp_id: str) -> bool:
        """
        Grant SELECT and MODIFY on the RTM table to the service principal.

        The Zerobus SDK requests an OAuth token with authorization_details that
        include table-level SELECT and MODIFY. Without explicit table-level
        grants the OIDC token request returns 401 Unauthorized.

        Args:
            sp_id: Service principal application ID

        Returns:
            True on success
        """
        if not self.rtm_table_name:
            logger.info("No RTM table name configured, skipping table-level grants")
            return True

        full_table = f"`{self.catalog_name}`.`{self.schema_name}`.`{self.rtm_table_name}`"
        grants = [
            f"GRANT SELECT ON TABLE {full_table} TO `{self.sp_display_name}`",
            f"GRANT MODIFY ON TABLE {full_table} TO `{self.sp_display_name}`",
        ]

        for grant_sql in grants:
            success, output = run_databricks_cli(
                ["sql", "execute", "--statement", grant_sql],
                self.databricks_profile,
            )
            if not success:
                logger.error(f"Failed to execute: {grant_sql}")
                return False
            logger.info(f"Granted: {grant_sql}")

        logger.info(f"Table-level permissions granted on {full_table}")
        return True

    # ---- Secrets Scope ----

    def check_secrets_scope_exists(self) -> bool:
        """Check if secrets scope already exists."""
        success, output = run_databricks_cli(
            ["secrets", "list-scopes", "-o", "json"],
            self.databricks_profile,
        )
        if not success or not output:
            return False

        scopes = output if isinstance(output, list) else output.get("scopes", [])
        for scope in scopes:
            if scope.get("name") == self.secrets_scope:
                logger.info(f"Secrets scope '{self.secrets_scope}' already exists")
                return True
        return False

    def create_secrets_scope(self) -> bool:
        """
        Create a Databricks secrets scope if it does not exist.

        Returns:
            True on success
        """
        if self.check_secrets_scope_exists():
            return True

        success, output = run_databricks_cli(
            ["secrets", "create-scope", self.secrets_scope],
            self.databricks_profile,
        )

        if success:
            logger.info(f"Secrets scope '{self.secrets_scope}' created")
            return True

        logger.error("Failed to create secrets scope")
        return False

    def put_secret(self, key: str, value: str) -> bool:
        """
        Store a secret in the secrets scope.

        Args:
            key: Secret key name
            value: Secret value

        Returns:
            True on success
        """
        success, output = run_databricks_cli(
            [
                "secrets",
                "put-secret",
                self.secrets_scope,
                key,
                "--string-value", value,
            ],
            self.databricks_profile,
        )

        if success:
            logger.info(f"Secret '{key}' stored in scope '{self.secrets_scope}'")
            return True

        logger.error(f"Failed to store secret '{key}'")
        return False

    def put_all_secrets(
        self,
        aws_access_key: str,
        aws_secret_key: str,
        client_id: str,
        client_secret: str,
    ) -> bool:
        """
        Store all 4 required secrets in the secrets scope.

        Args:
            aws_access_key: AWS access key ID
            aws_secret_key: AWS secret access key
            client_id: SP OAuth client ID
            client_secret: SP OAuth client secret

        Returns:
            True if all secrets stored successfully
        """
        secrets = {
            "aws_access_key": aws_access_key,
            "aws_secret_key": aws_secret_key,
            "client_id": client_id,
            "client_secret": client_secret,
        }

        for key, value in secrets.items():
            if not self.put_secret(key, value):
                return False

        logger.info(f"All {len(secrets)} secrets stored in scope '{self.secrets_scope}'")
        return True

    # ---- Setup / Cleanup ----

    def setup(
        self,
        aws_access_key: str = "",
        aws_secret_key: str = "",
    ) -> Dict:
        """
        Run the full UC setup sequence.

        Args:
            aws_access_key: AWS access key ID to store in secrets
            aws_secret_key: AWS secret access key to store in secrets

        Returns:
            Dictionary with setup results
        """
        results = {
            "schema_created": False,
            "volume_created": False,
            "sp_created": False,
            "sp_secret_created": False,
            "sp_permissions_granted": False,
            "sp_table_permissions_granted": False,
            "secrets_scope_created": False,
            "secrets_stored": False,
        }

        # Step 1: Create Schema
        logger.info("=" * 60)
        logger.info("STEP 1: Creating Schema")
        logger.info("=" * 60)
        if self.create_schema():
            results["schema_created"] = True
        else:
            logger.error("Failed to create schema. Aborting.")
            return results

        # Step 2: Create Managed Volume
        logger.info("=" * 60)
        logger.info("STEP 2: Creating Managed Volume")
        logger.info("=" * 60)
        if self.create_volume():
            results["volume_created"] = True
        else:
            logger.warning("Failed to create volume, continuing...")

        # Step 3: Create Service Principal
        logger.info("=" * 60)
        logger.info("STEP 3: Creating Service Principal")
        logger.info("=" * 60)
        success, sp_id = self.create_service_principal()
        if not success:
            logger.error("Failed to create service principal. Aborting.")
            return results
        results["sp_created"] = True
        results["sp_id"] = sp_id

        # Step 4: Create OAuth Secret for SP
        logger.info("=" * 60)
        logger.info("STEP 4: Creating OAuth Secret for Service Principal")
        logger.info("=" * 60)
        success, client_id, client_secret = self.create_sp_oauth_secret(sp_id)
        if not success:
            logger.error("Failed to create OAuth secret. Aborting.")
            return results
        results["sp_secret_created"] = True

        # Step 5: Grant SP Permissions
        logger.info("=" * 60)
        logger.info("STEP 5: Granting Service Principal Permissions")
        logger.info("=" * 60)
        if self.grant_sp_permissions(sp_id):
            results["sp_permissions_granted"] = True
        else:
            logger.warning("Failed to grant SP permissions, continuing...")

        # Step 5b: Grant table-level permissions (required for Zerobus OAuth)
        logger.info("=" * 60)
        logger.info("STEP 5b: Granting Table-Level Permissions for Zerobus")
        logger.info("=" * 60)
        if self.grant_sp_table_permissions(sp_id):
            results["sp_table_permissions_granted"] = True
        else:
            logger.warning("Failed to grant table-level SP permissions, continuing...")

        # Step 6: Create Secrets Scope
        logger.info("=" * 60)
        logger.info("STEP 6: Creating Secrets Scope")
        logger.info("=" * 60)
        if self.create_secrets_scope():
            results["secrets_scope_created"] = True
        else:
            logger.error("Failed to create secrets scope. Aborting.")
            return results

        # Step 7: Store All Secrets
        logger.info("=" * 60)
        logger.info("STEP 7: Storing Secrets")
        logger.info("=" * 60)
        if self.put_all_secrets(aws_access_key, aws_secret_key, client_id, client_secret):
            results["secrets_stored"] = True
        else:
            logger.warning("Failed to store some secrets")

        return results

    def cleanup(self, delete_sp: bool = False) -> None:
        """
        Clean up UC resources in reverse order.

        Args:
            delete_sp: If True, also delete the service principal
        """
        logger.info("=" * 60)
        logger.info("CLEANUP: Removing UC Resources")
        logger.info("=" * 60)

        # Delete volume
        full_volume = f"{self.catalog_name}.{self.schema_name}.{self.volume_name}"
        logger.info(f"Deleting volume: {full_volume}")
        run_databricks_cli(
            ["volumes", "delete", full_volume],
            self.databricks_profile,
        )

        # Delete secrets scope
        logger.info(f"Deleting secrets scope: {self.secrets_scope}")
        run_databricks_cli(
            ["secrets", "delete-scope", self.secrets_scope],
            self.databricks_profile,
        )

        # Optionally delete service principal
        if delete_sp:
            exists, sp_id = self.check_sp_exists()
            if exists and sp_id:
                logger.info(f"Deleting service principal: {self.sp_display_name} (id={sp_id})")
                run_databricks_cli(
                    ["service-principals", "delete", sp_id],
                    self.databricks_profile,
                )
            else:
                logger.info(
                    f"Service principal '{self.sp_display_name}' not found (may already be deleted)"
                )

        logger.info("UC cleanup complete")


def main():
    """Main entry point."""
    load_dotenv()

    # Read configuration from environment
    env_profile = get_env("DATABRICKS_PROFILE", "e2demo-aws")
    env_catalog = get_env("CATALOG_NAME", "")
    env_schema = get_env("SCHEMA_NAME", "")
    env_volume = get_env("VOLUME_NAME", "source_pdfs")
    env_sp_name = get_env("SP_DISPLAY_NAME", "rtm-benchmark-sp")
    env_secrets_scope = get_env("SECRETS_SCOPE", "rtm-benchmark-scope")
    env_rtm_table = get_env("RTM_TABLE_NAME", "")
    env_aws_access_key = get_env("AWS_ACCESS_KEY_ID", "")
    env_aws_secret_key = get_env("AWS_SECRET_ACCESS_KEY", "")

    parser = argparse.ArgumentParser(
        description="Set up Databricks Unity Catalog resources for RTM benchmark. "
        "Creates schema, managed volume, service principal, and secrets scope. "
        "Configuration can be provided via .env file or command-line arguments. "
        "Command-line arguments override .env settings.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Use settings from .env file
  python setup/uc_setup.py

  # Override catalog and schema
  python setup/uc_setup.py --catalog users --schema my_schema

  # Cleanup (including service principal)
  python setup/uc_setup.py --cleanup --delete-sp
        """,
    )

    parser.add_argument(
        "--profile",
        default=env_profile,
        help=f"Databricks CLI profile (default: {env_profile})",
    )
    parser.add_argument(
        "--catalog",
        default=env_catalog,
        help=f"Unity Catalog name (default from .env: {env_catalog or 'none'})",
    )
    parser.add_argument(
        "--schema",
        default=env_schema,
        help=f"Schema name (default from .env: {env_schema or 'none'})",
    )
    parser.add_argument(
        "--volume-name",
        default=env_volume,
        help=f"Volume name (default: {env_volume})",
    )
    parser.add_argument(
        "--sp-display-name",
        default=env_sp_name,
        help=f"Service principal display name (default: {env_sp_name})",
    )
    parser.add_argument(
        "--secrets-scope",
        default=env_secrets_scope,
        help=f"Secrets scope name (default: {env_secrets_scope})",
    )
    parser.add_argument(
        "--rtm-table-name",
        default=env_rtm_table,
        help=f"RTM Delta table name for Zerobus table-level grants (default from .env: {env_rtm_table or 'none'})",
    )
    parser.add_argument(
        "--cleanup",
        action="store_true",
        help="Clean up UC resources instead of creating them",
    )
    parser.add_argument(
        "--delete-sp",
        action="store_true",
        help="Also delete the service principal during cleanup",
    )

    args = parser.parse_args()

    # Validate required arguments
    if not args.catalog:
        logger.error("CATALOG_NAME is required (set in .env or pass --catalog)")
        sys.exit(1)
    if not args.schema:
        logger.error("SCHEMA_NAME is required (set in .env or pass --schema)")
        sys.exit(1)

    setup = UCSetup(
        catalog_name=args.catalog,
        schema_name=args.schema,
        databricks_profile=args.profile,
        volume_name=args.volume_name,
        sp_display_name=args.sp_display_name,
        secrets_scope=args.secrets_scope,
        rtm_table_name=args.rtm_table_name,
    )

    if args.cleanup:
        setup.cleanup(delete_sp=args.delete_sp)
    else:
        # Validate AWS keys for secret storage
        if not env_aws_access_key or not env_aws_secret_key:
            logger.warning(
                "AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY not set in .env. "
                "Secrets will be stored with empty AWS credentials."
            )

        results = setup.setup(
            aws_access_key=env_aws_access_key,
            aws_secret_key=env_aws_secret_key,
        )

        # Print summary
        logger.info("=" * 60)
        logger.info("UC SETUP COMPLETE")
        logger.info("=" * 60)
        logger.info(f"Schema: {setup.catalog_name}.{setup.schema_name}")
        logger.info(f"Volume: {setup.catalog_name}.{setup.schema_name}.{setup.volume_name}")
        logger.info(f"Service Principal: {setup.sp_display_name} (id={results.get('sp_id', 'N/A')})")
        logger.info(f"Secrets Scope: {setup.secrets_scope}")
        logger.info("")
        logger.info("Resource status:")
        for key, value in results.items():
            if key.endswith(("_created", "_granted", "_stored")):
                label = key.replace("_", " ").title()
                status = "OK" if value else "FAILED"
                logger.info(f"  {label}: {status}")


if __name__ == "__main__":
    main()

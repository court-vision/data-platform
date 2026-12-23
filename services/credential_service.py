"""
Where provider credentials are read from, and where a renewed Yahoo token is saved.

They live encrypted in `usr.provider_connections`, keyed by (user, provider,
provider-side account). The backend owns the write that creates a connection and
strips the secrets from `usr.teams.league_info`; a team it has not moved yet
still carries them there, and with `CREDENTIAL_KEYS` unset the store is off and
every team does. So both paths here handle a linked and an unlinked team.

The one rule callers must respect: hydrate only where credentials are actually
needed (provider calls).
"""

from __future__ import annotations

import json

from cv_core import crypto
from cv_core.logging import get_logger

log = get_logger("credentials")


def hydrate(team, payload: dict) -> dict:
    """Merge this team's stored credentials into `payload`.

    Only call this where the credentials are about to be used. A team with no
    connection is returned unchanged -- its secrets are still in league_info.
    """
    connection_id = getattr(team, "provider_connection_id", None)
    if not connection_id or not crypto.is_enabled():
        return payload

    from cv_core.db.models.provider_connections import ProviderConnection

    connection = ProviderConnection.get_or_none(ProviderConnection.id == connection_id)
    if connection is None:
        log.warning("provider_connection_missing", team_id=getattr(team, "team_id", None),
                    connection_id=connection_id)
        return payload

    try:
        secrets = json.loads(crypto.decrypt(connection.secret_ciphertext, connection.key_version))
    except crypto.CredentialDecryptionError:
        # Loud, and without the ciphertext: a key that cannot decrypt its own
        # rows is an operational error, not a per-request one.
        log.error("credential_decrypt_failed", team_id=getattr(team, "team_id", None),
                  connection_id=connection_id, key_version=connection.key_version)
        raise

    return {**payload, **secrets}


def update_yahoo_tokens(team, access_token: str, refresh_token: str, token_expiry: str) -> bool:
    """Persist refreshed Yahoo tokens wherever this team's credentials live.

    Returns True when the write landed in the encrypted store, False when the
    caller should fall back to rewriting league_info.
    """
    if not (crypto.is_enabled() and getattr(team, "provider_connection_id", None)):
        return False

    from cv_core.db.models.provider_connections import ProviderConnection

    connection = ProviderConnection.get_or_none(ProviderConnection.id == team.provider_connection_id)
    if connection is None:
        return False

    secrets = {
        "yahoo_access_token": access_token,
        "yahoo_refresh_token": refresh_token,
        "yahoo_token_expiry": token_expiry,
    }
    connection.secret_ciphertext, connection.key_version = crypto.encrypt(json.dumps(secrets))
    connection.expires_at = token_expiry or None
    connection.save()
    return True

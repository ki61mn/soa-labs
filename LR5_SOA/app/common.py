import os
from functools import lru_cache
from fastapi import HTTPException, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
import jwt
from jwt import PyJWKClient

ISSUER = os.getenv('OIDC_ISSUER', 'http://localhost:8080/realms/fuel-lab')
AUDIENCE = os.getenv('OIDC_AUDIENCE', 'fuel-api')
JWKS_URL = os.getenv('OIDC_JWKS_URL', ISSUER + '/protocol/openid-connect/certs')
security = HTTPBearer(auto_error=False)

@lru_cache(maxsize=1)
def jwks_client():
    return PyJWKClient(JWKS_URL, cache_jwk_set=True, lifespan=300)

def verify_token(credentials: HTTPAuthorizationCredentials | None = Security(security)):
    if not credentials:
        raise HTTPException(401, 'Bearer token required', headers={'WWW-Authenticate':'Bearer'})
    try:
        signing_key = jwks_client().get_signing_key_from_jwt(credentials.credentials)
        claims = jwt.decode(credentials.credentials, signing_key.key, algorithms=['RS256'], audience=AUDIENCE, issuer=ISSUER, options={'require':['exp','iat','iss','aud','sub']})
        return claims
    except (jwt.PyJWTError, ValueError, Exception) as exc:
        # Never disclose token or internal verification errors to API clients.
        raise HTTPException(401, 'Invalid or expired token', headers={'WWW-Authenticate':'Bearer'}) from exc

def require_scope(scope):
    def dependency(claims=Security(verify_token)):
        scopes = set(str(claims.get('scope','')).split())
        if scope not in scopes:
            raise HTTPException(403, f'Missing required scope: {scope}')
        return claims
    return dependency

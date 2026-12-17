import pytest
from fastapi.testclient import TestClient
from app.gateway import app
from app.common import verify_token,require_scope

client=TestClient(app)

def test_health(): assert client.get('/health').status_code==200

def test_missing_token(): assert client.get('/vehicles/car-1').status_code==401

def test_cors_allowed():
    r=client.options('/refuelings',headers={'Origin':'https://cad.kpi.ua','Access-Control-Request-Method':'POST','Access-Control-Request-Headers':'authorization,content-type'})
    assert r.status_code==200
    assert r.headers['access-control-allow-origin']=='https://cad.kpi.ua'

def test_cors_rejected():
    r=client.options('/refuelings',headers={'Origin':'https://evil.example','Access-Control-Request-Method':'POST'})
    assert r.status_code==400
    assert 'access-control-allow-origin' not in r.headers

def test_bad_token():
    assert client.get('/vehicles/car-1',headers={'Authorization':'Bearer invalid'}).status_code==401

def test_scope_missing():
    from app import gateway
    from fastapi import HTTPException
    with pytest.raises(HTTPException) as exc:
        require_scope('fuel:write')({'scope':'fuel:read'})
    assert exc.value.status_code==403

def test_scope_present():
    assert require_scope('fuel:read')({'scope':'fuel:read vehicle:read'})['scope'].startswith('fuel:read')

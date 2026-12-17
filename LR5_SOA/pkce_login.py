"""Demo Authorization Code + PKCE: browser login, localhost callback, token exchange.
Use a Keycloak user created in admin UI; never hardcode user passwords or tokens.
"""
import base64, hashlib, json, secrets, threading, urllib.parse, urllib.request, webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer

BASE='http://localhost:8080/realms/fuel-lab/protocol/openid-connect'
REDIRECT='http://localhost:8765/callback'
verifier=secrets.token_urlsafe(48)
challenge=base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
state=secrets.token_urlsafe(20)
result={}
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        query=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
        if self.path.split('?')[0]!='/callback' or query.get('state',[''])[0]!=state:
            self.send_response(400);self.end_headers();self.wfile.write(b'Invalid callback');return
        result['code']=query.get('code',[''])[0]
        result['error']=query.get('error',[''])[0]
        self.send_response(200);self.end_headers();self.wfile.write(b'You can close this tab and return to the terminal.')
    def log_message(self,*args): pass

url=BASE+'/auth?'+urllib.parse.urlencode({'client_id':'fuel-web','response_type':'code','redirect_uri':REDIRECT,'scope':'openid profile vehicle:read fuel:read fuel:write','code_challenge':challenge,'code_challenge_method':'S256','state':state})
server=HTTPServer(('127.0.0.1',8765),Handler)
print('Open this link if your browser does not launch:',url)
webbrowser.open(url)
server.handle_request()
server.server_close()
if not result.get('code'): raise SystemExit('Login failed: '+result.get('error','no code'))
data=urllib.parse.urlencode({'grant_type':'authorization_code','client_id':'fuel-web','redirect_uri':REDIRECT,'code':result['code'],'code_verifier':verifier}).encode()
with urllib.request.urlopen(urllib.request.Request(BASE+'/token',data=data),timeout=15) as response:
    token=json.load(response)
print('Login successful. Access token (do not publish):')
print(token['access_token'])
print('Use: curl -H "Authorization: Bearer <token>" http://localhost:8090/vehicles/car-1')

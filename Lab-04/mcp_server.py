import json,sys
from function_client import SPECS,schema,dispatch
VERSION='2025-11-25'
GUIDE='Amounts in minor units (kopecks); PENDING means accepted, not completed.'
def rpc(m,ready=True):
    i=m.get('id');method=m.get('method');p=m.get('params',{})
    def err(code,msg):return {'jsonrpc':'2.0','id':i,'error':{'code':code,'message':msg}}
    if m.get('jsonrpc')!='2.0' or not isinstance(method,str):return err(-32600,'Invalid request')
    if 'id' not in m:return None
    if not ready and method!='initialize':return err(-32000,'Initialize first')
    if method=='initialize':r={'protocolVersion':VERSION,'capabilities':{'tools':{},'resources':{},'prompts':{}},'serverInfo':{'name':'fuel-lab','version':'1.0'}}
    elif method=='ping':r={}
    elif method=='tools/list':r={'tools':[{'name':n,'description':n.replace('_',' '),'inputSchema':schema(n)} for n in SPECS]}
    elif method=='tools/call':
        try:
            x=dispatch(p['name'],p.get('arguments',{}),True);r={'content':[{'type':'text','text':json.dumps(x)}],'structuredContent':{'result':x},'isError':False}
        except Exception as e:r={'content':[{'type':'text','text':str(e)}],'isError':True}
    elif method=='resources/list':r={'resources':[{'uri':'fuel://guide','name':'Fuel guide','mimeType':'text/plain'}]}
    elif method=='resources/read' and p.get('uri')=='fuel://guide':r={'contents':[{'uri':'fuel://guide','mimeType':'text/plain','text':GUIDE}]}
    elif method=='prompts/list':r={'prompts':[{'name':'record-refueling','description':'Safe workflow','arguments':[]}]}
    elif method=='prompts/get' and p.get('name')=='record-refueling':r={'messages':[{'role':'user','content':{'type':'text','text':'Verify vehicle, calculate cost, register if authorized, report actual state.'}}]}
    else:return err(-32601,'Method not found')
    return {'jsonrpc':'2.0','id':i,'result':r}
if __name__=='__main__':
    ready=False
    for line in sys.stdin:
        try:
            m=json.loads(line);r=rpc(m,ready)
            if m.get('method')=='notifications/initialized':ready=True
        except Exception:r={'jsonrpc':'2.0','id':None,'error':{'code':-32700,'message':'Parse error'}}
        if r is not None:print(json.dumps(r),flush=True)

import argparse,json,uuid
from server import request
def run(mode='success',mid=None):
    mid=mid or str(uuid.uuid4());m={'kind':'message','role':'user','messageId':mid,'parts':[{'kind':'data','data':{'vehicle_id':'car-1','liters':40,'amount_minor':240000,'odometer':120500,'mode':mode}}]};return request(18096,'/a2a',{'jsonrpc':'2.0','id':1,'method':'message/send','params':{'message':m}})
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--mode',choices=['success','fail','pause'],default='success');a=p.parse_args();print(json.dumps(run(a.mode),indent=2))

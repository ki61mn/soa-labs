import os,time,json,logging
import pika
from core import Fuel, Analytics
logging.basicConfig(level=logging.INFO)
role=os.environ['ROLE']; fuel=role=='fuel'
store=(Fuel if fuel else Analytics)(os.environ['DB_PATH'])
queues=('saga_results','refueling_dlq') if fuel else ('analytics_cancel','refueling_events')

def connect():
    conn=pika.BlockingConnection(pika.ConnectionParameters(host=os.getenv('RABBITMQ_HOST','rabbitmq'),credentials=pika.PlainCredentials(os.environ['RABBITMQ_USER'],os.environ['RABBITMQ_PASSWORD']),heartbeat=60,blocked_connection_timeout=10))
    ch=conn.channel(); ch.exchange_declare('refueling.dlx','direct',durable=True)
    for q in ('refueling_events','saga_results','refueling_dlq','analytics_cancel'):
        args={'x-dead-letter-exchange':'refueling.dlx','x-dead-letter-routing-key':'refueling.failed'} if q=='refueling_events' else None
        ch.queue_declare(q,durable=True,arguments=args)
    ch.queue_bind('refueling_dlq','refueling.dlx','refueling.failed'); ch.confirm_delivery()
    return conn,ch

def run():
    while True:
        conn=None
        try:
            if fuel: store.tick()
            conn,ch=connect()
            def publish(q,m): ch.basic_publish('',q,json.dumps(m),properties=pika.BasicProperties(delivery_mode=2,content_type='application/json',message_id=m['message_id']),mandatory=True)
            while True:
                if fuel: store.tick()
                store.db.relay(publish)
                for q in queues:
                    method,_,body=ch.basic_get(q,auto_ack=False)
                    if method is None: continue
                    m=json.loads(body)
                    try:
                        if fuel: store.handle(m,q)
                        else:
                            if q=='refueling_events' and m['data']['mode']=='pause':
                                while time.time()<m['data']['deadline']+0.2: conn.sleep(min(0.5,max(0,m['data']['deadline']+0.2-time.time())))
                            store.handle(m)
                    except RuntimeError as e:
                        if not fuel and q=='refueling_events' and str(e).startswith('Injected Analytics'):
                            ch.basic_nack(method.delivery_tag,requeue=False); continue
                        raise
                    ch.basic_ack(method.delivery_tag)
                conn.sleep(0.2)
        except Exception:
            logging.exception('Worker retry')
            if conn and conn.is_open: conn.close()
            time.sleep(1)
if __name__=='__main__': run()

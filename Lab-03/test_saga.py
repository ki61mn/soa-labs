import unittest,tempfile,json
from pathlib import Path
from core import Fuel,Analytics

class LocalBroker:
    def __init__(self): self.queues={}
    def publish(self,q,m): self.queues.setdefault(q,[]).append(m)
    def pop(self,q): return self.queues[q].pop(0)

class SagaTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.f=Fuel(str(Path(self.tmp.name)/'f.db')); self.a=Analytics(str(Path(self.tmp.name)/'a.db')); self.b=LocalBroker()
    def start(self,mode='success',inject=False):
        return self.f.record(dict(vehicle_id='car-1',liters=40,amount_minor=240000,odometer=120500,mode=mode,timeout=5),1000,inject)
    def event(self): self.f.db.relay(self.b.publish); return self.b.pop('refueling_events')
    def result(self): self.a.db.relay(self.b.publish); return self.b.pop('saga_results')
    def state(self): return self.f.db.rows('SELECT * FROM sagas')[0]['state']
    def count(self,store,table): return len(store.db.rows('SELECT * FROM '+table))
    def success(self):
        self.start(); self.a.handle(self.event(),1001); self.f.handle(self.result(),'saga_results',1002)
    def cleanup_analytics(self):
        self.f.db.relay(self.b.publish); self.a.handle(self.b.pop('analytics_cancel'),1006)
    def test_successful_saga(self):
        self.success(); self.assertEqual(self.state(),'COMPLETED'); self.assertEqual(self.count(self.a,'analytics'),1)
    def test_outbox_atomic_rollback(self):
        with self.assertRaises(RuntimeError): self.start(inject=True)
        for t in ('refuelings','sagas','events','outbox'): self.assertEqual(self.count(self.f,t),0)
    def test_consumer_rollback_and_dlq(self):
        self.start('fail'); m=self.event()
        with self.assertRaises(RuntimeError): self.a.handle(m,1001)
        for t in ('analytics','inbox','outbox'): self.assertEqual(self.count(self.a,t),0)
        self.b.publish('refueling_dlq',m); self.f.handle(self.b.pop('refueling_dlq'),'refueling_dlq',1002); self.cleanup_analytics(); self.assertEqual(self.state(),'CANCELLED'); self.assertEqual(self.f.db.rows('SELECT reason FROM sagas')[0]['reason'],'DLQ')
    def test_timeout_compensation(self):
        self.start('pause'); self.f.tick(1004); self.assertEqual(self.state(),'PENDING'); self.f.tick(1005); self.assertEqual(self.state(),'CANCELLED')
    def test_duplicate_consumer_delivery(self):
        self.start(); m=self.event(); self.a.handle(m,1001); self.a.handle(m,1001); self.assertEqual(self.count(self.a,'analytics'),1); self.assertEqual(self.count(self.a,'outbox'),1)
    def test_publish_confirm_crash_and_retry(self):
        self.start()
        def crash(q,m): self.b.publish(q,m); raise OSError('crash')
        with self.assertRaises(OSError): self.f.db.relay(crash)
        self.f.db.relay(self.b.publish)
        for m in self.b.queues['refueling_events']: self.a.handle(m,1001)
        self.assertEqual(self.count(self.a,'analytics'),1)
    def test_broker_outage_and_recovery(self):
        self.start()
        def offline(q,m): raise OSError('offline')
        with self.assertRaises(OSError): self.f.db.relay(offline)
        self.assertEqual(self.f.db.rows('SELECT published FROM outbox')[0]['published'],0); self.event(); self.assertEqual(self.f.db.rows('SELECT published FROM outbox')[0]['published'],1)
    def test_restart_preserves_deadline(self):
        self.start(); self.f=Fuel(self.f.db.path); self.f.tick(1005); self.assertEqual(self.state(),'CANCELLED')
    def test_repeated_compensation_is_idempotent(self):
        self.start(); self.f.tick(1005); self.f.tick(1006); self.assertEqual(self.count(self.f,'events'),2); self.assertEqual(self.count(self.f,'outbox'),2)
    def test_late_success_triggers_consumer_cleanup(self):
        self.start(); self.a.handle(self.event(),1001); m=self.result(); self.f.tick(1005); self.f.handle(m,'saga_results',1006); self.cleanup_analytics(); self.assertEqual(self.state(),'CANCELLED'); self.assertEqual(self.count(self.a,'analytics'),0)
    def test_cancel_before_original_message(self):
        self.start(); m=self.event(); self.f.tick(1005); self.cleanup_analytics(); self.a.handle(m,1001); self.assertEqual(self.count(self.a,'analytics'),0)
    def test_event_sourcing_rebuild(self):
        self.success(); self.start(); self.f.tick(1005); before=self.f.db.rows('SELECT * FROM refuelings ORDER BY id'); self.f.rebuild(); self.assertEqual(before,self.f.db.rows('SELECT * FROM refuelings ORDER BY id'))
    def test_completed_saga_cannot_be_cancelled(self):
        self.start(); m=self.event(); self.a.handle(m,1001); self.f.handle(self.result(),'saga_results',1002); self.f.handle(m,'refueling_dlq',1006); self.f.tick(1007); self.assertEqual(self.state(),'COMPLETED')
    def test_expired_message_is_not_applied(self):
        self.start(); self.a.handle(self.event(),1005); self.assertEqual(self.count(self.a,'analytics'),0); self.assertEqual(self.count(self.a,'outbox'),0)
    def test_success_after_deadline_without_timer_tick(self):
        self.start(); self.a.handle(self.event(),1001); self.f.handle(self.result(),'saga_results',1005); self.assertEqual(self.state(),'CANCELLED'); self.cleanup_analytics(); self.assertEqual(self.count(self.a,'analytics'),0)
if __name__=='__main__': unittest.main()

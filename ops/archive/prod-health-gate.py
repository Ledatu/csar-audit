#!/usr/bin/env python3
"""Native health gates with protected WAL recovery observations."""
import fcntl,stat,tempfile
import base64,concurrent.futures,datetime,json,math,os,pathlib,re,shlex,subprocess,sys,time,urllib.parse,urllib.request
ROOT=pathlib.Path(os.environ.get('CSAR_AUDIT_RETENTION_CONFIG_ROOT','/etc/csar-audit-retention'))
cfg=json.loads((ROOT/'deployment.json').read_text());RELEASE=pathlib.Path(cfg['release_dir'])
limits=json.loads((ROOT/'health-limits.json').read_text());accepted=json.loads((RELEASE/'restore-accepted.json').read_text())
CONTEXT={}
class GateFailure(RuntimeError):pass
class AwaitingWalRecovery(GateFailure):pass
def require(ok,label):
 if not ok:raise GateFailure(label)
def field(name,path):return json.loads(subprocess.check_output(['docker','inspect','--format','{{json '+path+'}}',name],text=True,stderr=subprocess.DEVNULL,timeout=4))
def fetch(url,headers=None):
 op=urllib.request.build_opener(urllib.request.ProxyHandler({}));req=urllib.request.Request(url,headers=headers or {})
 with op.open(req,timeout=3) as r:
  require(r.status==200,'HTTP observation unavailable');raw=r.read(2*1024*1024+1)
 require(len(raw)<=2*1024*1024,'observation size bound');return raw
SQL="""BEGIN READ ONLY; SET LOCAL statement_timeout='2500ms'; SELECT json_build_object('system_id',(SELECT system_identifier::text FROM pg_control_system()),'recovery',pg_is_in_recovery(),'version',current_setting('server_version'),'sync',current_setting('synchronous_commit'),'replicas',(SELECT count(*) FROM pg_stat_replication WHERE state='streaming' AND sync_state='quorum'),'lag',coalesce((SELECT max(pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END,replay_lsn)) FROM pg_stat_replication),0),'slot_bytes',coalesce((SELECT max(pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END,restart_lsn)) FROM pg_replication_slots),0),'last_archive',coalesce(extract(epoch FROM last_archived_time),0),'last_failure',coalesce(extract(epoch FROM last_failed_time),0),'failed_count',failed_count,'archived_count',archived_count,'stats_reset',stats_reset,'wal_bytes',(SELECT coalesce(sum(size),0) FROM pg_ls_waldir())) FROM pg_stat_archiver; COMMIT;"""
REMOTE="""import pathlib,json,os,subprocess,time
sql=SQL_LITERAL
cmd=['docker','exec','-u','postgres','csar-app-pg-prod-app-pg-1','psql','-XAtq','-v','ON_ERROR_STOP=1','-h','/var/run/postgresql','-p','15432','-U','app_pg_admin','-d','postgres','-c',sql]
r=subprocess.run(cmd,text=True,capture_output=True,timeout=5);assert r.returncode==0
row=json.loads(r.stdout)
row['container_id']=subprocess.check_output(['docker','inspect','--format','{{.Id}}','csar-app-pg-prod-app-pg-1'],text=True,timeout=4).strip()
row['postmaster_start']=subprocess.check_output(cmd[:-1]+['SELECT pg_postmaster_start_time()'],text=True,timeout=4).strip()
p=pathlib.Path('/var/lib/csar-app-pg-metrics/csar-app-pg.prom');s=p.stat();assert s.st_uid==0 and not s.st_mode&0o022 and -60<=time.time()-s.st_mtime<=180
values={line.split()[0]:float(line.split()[1]) for line in p.read_text().splitlines() if line and not line.startswith('#')}
row['observations']=[v for k,v in values.items() if k.startswith('app_pg_observation_success{')]
row['backup']=max((v for k,v in values.items() if k.startswith('app_pg_full_backup_completed_timestamp_seconds{')),default=0)
row['restore']=max((v for k,v in values.items() if k.startswith('app_pg_restore_verified_timestamp_seconds{')),default=0)
row['pending_segments']=next((v for k,v in values.items() if k.startswith('app_pg_wal_pending_segments{')),None)
row['oldest_pending']=next((v for k,v in values.items() if k.startswith('app_pg_wal_oldest_pending_timestamp_seconds{')),None)
mem={l.split(':',1)[0]:l.split(':',1)[1].strip() for l in pathlib.Path('/proc/meminfo').read_text().splitlines()};row['available_memory']=int(mem['MemAvailable'].split()[0])*1024
row['load']=os.getloadavg()[0];row['cpus']=os.cpu_count()
mounts=json.loads(subprocess.check_output(['docker','inspect','--format','{{json .Mounts}}','csar-app-pg-prod-app-pg-1'],text=True));path=next(m['Source'] for m in mounts if m['Destination']=='/var/lib/postgresql/app');st=os.statvfs(path);row['free']=st.f_bavail*st.f_frsize;row['total']=st.f_blocks*st.f_frsize
print(json.dumps(row))
""".replace('SQL_LITERAL',repr(SQL))
def peer(node):
 argv=[sys.executable,'-c',REMOTE] if node=='node1' else ['ssh','-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=3','csar-'+node,shlex.join(['python3','-c',REMOTE])]
 r=subprocess.run(argv,text=True,capture_output=True,timeout=8);require(r.returncode==0,'native PG observation unavailable');return node,json.loads(r.stdout)
def observe_peers():
 with concurrent.futures.ThreadPoolExecutor(max_workers=3) as ex:peers=dict(ex.map(peer,['node1','node2','node3']))
 # Compare timestamps against completion, including archives finished mid-probe.
 return peers,time.time()
def check_wal(row,limits,observed_at):
 require(row['wal_bytes']<=limits['max_wal_bytes'],'WAL directory budget exceeded')
 require(0<=observed_at-row['last_archive']<=300,'WAL archive age budget exceeded')
 pending,oldest=row.get('pending_segments'),row.get('oldest_pending')
 require(all(type(v) in (int,float) and math.isfinite(v) and v>=0 for v in [pending,oldest]) and float(pending).is_integer(),'WAL pending observation unavailable')
 CONTEXT.update(pending_segments=pending,oldest_pending=oldest,pending_age_seconds=observed_at-oldest if pending else 0)
 require(pending<=limits.get('max_pending_wal_segments',64),'WAL pending segment budget exceeded')
 if pending:
  require(oldest>0 and 0<=observed_at-oldest<=limits.get('max_pending_wal_age_seconds',120),'WAL oldest pending age budget exceeded')
def wal_recovery(node,row,now):
 # Bind automatic acceptance to the physical primary, postmaster and archiver epoch.
 # A new failure restarts observation, including failures within one timestamp tick.
 if row['last_failure']<=limits['last_archive_failure_by_node'][node]+0.001:
  return
 require(all(type(row.get(k)) is int and row[k]>=0 for k in ('failed_count','archived_count')),
         'archiver counters unavailable')
 require(row['stats_reset'] and row['container_id'] and row['postmaster_start'],
         'archiver identity unavailable')
 directory=pathlib.Path(cfg['health_receipt_dir'])
 info=directory.stat()
 require(directory.resolve()==directory and info.st_uid==os.geteuid() and not info.st_mode&0o077,
         'protected recovery directory required')
 state=directory/'wal-recovery.json'
 require(row['last_archive']>row['last_failure'] and 0<=now-row['last_failure'],
         'WAL failure has no later successful upload')
 epoch={k:row[k] for k in ('system_id','container_id','postmaster_start','stats_reset','failed_count','last_failure')}
 epoch['primary']=node
 prior={}
 if state.exists() or state.is_symlink():
  info=state.lstat()
  require(stat.S_ISREG(info.st_mode) and info.st_uid==os.geteuid() and not info.st_mode&0o077,
          'protected recovery evidence required')
  prior=json.loads(state.read_text())
 continuous=(prior.get('epoch')==epoch and 0<=now-prior['last_seen']<=180
             and row['archived_count']>=prior['archived_count'] and row['pending_segments']==0)
 since=prior['since'] if continuous else now
 initial=prior['initial_archived'] if continuous else row['archived_count']
 proven=bool(continuous and prior.get('proven'))
 if not proven:
  require(row['pending_segments']==0,'WAL recovery queue must drain')
  proven=(now-since>=120 and now-row['last_failure']>=120 and row['archived_count']>initial)
 value=dict(epoch=epoch,since=since,last_seen=now,initial_archived=initial,
            archived_count=row['archived_count'],proven=proven)
 with tempfile.NamedTemporaryFile(mode='w',dir=directory,delete=False) as out:
  os.fchmod(out.fileno(),0o600);json.dump(value,out);out.flush();os.fsync(out.fileno())
  temporary=pathlib.Path(out.name)
 os.replace(temporary,state)
 if not proven:raise AwaitingWalRecovery('WAL recovery stability observation pending')
 CONTEXT.update(wal_recovery_since=since,wal_recovery_proven=True)

def main():
 peers,now=observe_peers()
 CONTEXT.update(observed_at=now)
 primary=[]
 for node,row in peers.items():
  require(row['system_id']==cfg['source_system_id'] and row['version'].startswith('18.6') and row['sync']=='on','PG identity/version/durability differs')
  require(row['observations'] and all(v==1 for v in row['observations']),'native PG recovery/backup observation failed')
  require(0<=now-row['backup']<=limits['full_backup_max_age_seconds'],'full backup stale')
  require(row['free']>=max(limits['minimum_disk_free_bytes'],row['total']*.1),'disk reserve exhausted')
  require(row['available_memory']>=limits['minimum_available_memory_bytes'] and row['load']<=row['cpus']*.8,'host resource budget exceeded')
  if not row['recovery']:primary.append((node,row))
 require(len(primary)==1,'one primary required');node,row=primary[0]
 require(row['replicas']==2 and row['lag']<=limits['max_replica_lag_bytes'] and row['slot_bytes']<=limits['max_slot_bytes'],'replica/slot budget exceeded')
 CONTEXT.update(primary=node,wal_bytes=row['wal_bytes'],last_archived=row['last_archive'],archive_age_seconds=now-row['last_archive'])
 check_wal(row,limits,now)
 wal_recovery(node,row,now)
 require(max(r['restore'] for r in peers.values())>=now-limits['independent_restore_max_age_seconds'],'independent PG recovery proof stale')
 for target in limits['audit_health_targets']:
  started=time.monotonic();fetch('http://'+target['host']+':'+str(target['port'])+'/readiness');require(time.monotonic()-started<=1,'audit readiness latency exceeded')
  raw=fetch('http://'+target['host']+':'+str(target['port'])+'/metrics').decode();require('audit_persistence_paused 0\n' in raw and 'audit_retention_scrape_success 1\n' in raw,'audit persistence/retention observation failed')
 n='csar-configs-rabbitmq-node-1';p='csar-configs-rabbitmq-1';env=dict(v.split('=',1) for v in field(p,'.Config.Env') if '=' in v);ip=next(v['IPAddress'] for v in field(n,'.NetworkSettings.Networks').values() if v.get('IPAddress'))
 conf=pathlib.Path(next(v['Source'] for v in field(n,'.Mounts') if v['Destination']=='/etc/rabbitmq/rabbitmq.conf')).read_text();match=re.search(r'^management\.path_prefix\s*=\s*([^\s#]+)',conf,re.M);prefix=match.group(1) if match else ''
 token=base64.b64encode((env['RABBITMQ_HEALTH_USER']+':'+env['RABBITMQ_HEALTH_PASSWORD']).encode()).decode();headers={'Authorization':'Basic '+token};base='http://'+ip+':15672'+prefix
 q=json.loads(fetch(base+'/api/queues/'+urllib.parse.quote(limits['audit_vhost'],safe='')+'/audit.events',headers));policy=q.get('effective_policy_definition') or {}
 require(q['type']=='quorum' and q['durable'] and len(q.get('online') or [])==3 and q['consumers']>=3,'audit quorum/consumers degraded')
 require(q['messages_ready']<=1000 and q['messages_unacknowledged']<=600,'audit backlog exceeded')
 require(policy.get('delivery-limit')==-1 and not any(k in policy or k in q['arguments'] for k in ['max-length','max-length-bytes','message-ttl','expires','x-max-length','x-max-length-bytes','x-message-ttl','x-expires']),'audit retention/drop policy changed')
 nodes=json.loads(fetch(base+'/api/nodes',headers));require(len(nodes)==3 and all(n['running'] and not n['mem_alarm'] and not n['disk_free_alarm'] for n in nodes),'broker member/alarm gate failed')
 require(field(cfg['container'],'.Id')==accepted['id'] and field(cfg['container'],'.State').get('Health',{}).get('Status')=='healthy','restore identity/health changed')
 probe=['docker','exec','-u','postgres',cfg['container'],'psql','-XAtq','-U','audit_restore','-d','csar_audit_restore','-c','SELECT system_identifier::text FROM pg_control_system()'];r=subprocess.run(probe,text=True,capture_output=True,timeout=4);require(r.returncode==0 and r.stdout.strip()==accepted['identity']['system_id'],'restore physical identity changed')
 usage=int(subprocess.check_output(['du','-sb','/var/lib/csar-audit-retention/restore/pgroot'],text=True,timeout=4).split()[0]);require(usage<limits['restore_pause_bytes'],'restore volume budget exceeded')
 print(json.dumps({'healthy':True,'primary':node,'source_system_id':cfg['source_system_id'],'replica_lag_bytes':row['lag'],'audit_ready':q['messages_ready'],'restore_bytes':usage,'utc':datetime.datetime.now(datetime.timezone.utc).isoformat()}))
def record_failure(error):
 if not isinstance(error,AwaitingWalRecovery):
  state=pathlib.Path(cfg['health_receipt_dir'])/'wal-recovery.json'
  try:
   if state.exists() or state.is_symlink():state.unlink()
  except OSError:pass
 # Never emit Docker/provider/SQL exception strings or credentials.
 report={'healthy':False,'class':type(error).__name__,'gate':str(error) if isinstance(error,GateFailure) else 'observer_error','observation':dict(CONTEXT)}
 try:
  directory=pathlib.Path(cfg['health_receipt_dir']);stat=directory.stat()
  require(stat.st_uid==os.geteuid() and not stat.st_mode&0o077,'failure receipt directory must be protected')
  descriptor=os.open(directory/('health-failure-'+str(time.time_ns())+'.json'),os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
  with os.fdopen(descriptor,'w') as stream:json.dump(report,stream);stream.flush();os.fsync(stream.fileno())
  report['receipt_saved']=True
 except Exception:report['receipt_saved']=False
 print(json.dumps(report),file=sys.stderr)
if __name__=='__main__':
 try:
  with (pathlib.Path(cfg['health_receipt_dir'])/'health.lock').open('a') as lock:
   fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
   main()
 except Exception as error:
  record_failure(error);raise SystemExit(1)

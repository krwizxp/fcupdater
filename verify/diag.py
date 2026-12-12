"""One-shot comparison in disposable runner directories. No writes to checkout."""
import os, sys, json, shutil, hashlib, platform, subprocess, time, random, statistics, itertools, math, tempfile
from pathlib import Path
root=Path.cwd()
assets=root/'verify'
tmp=tempfile.TemporaryDirectory()
work=Path(tmp.name)
win=sys.platform=='win32'
host=next(s.split()[1] for s in subprocess.check_output(['rustc','-vV'],text=True).splitlines() if s.startswith('host:'))
print('PLATFORM',host,platform.platform(),os.cpu_count(),flush=True)
def sha(x):return hashlib.sha256(x).hexdigest()
def prepare(nm,patches):
    d=work/nm
    d.mkdir()
    for f in ['Cargo.toml','Cargo.lock','clippy.toml']:
        shutil.copy2(root/f,d/f)
    for tree in ['src','examples','.cargo']:
        if (root/tree).exists():shutil.copytree(root/tree,d/tree)
    for patch in patches:
        subprocess.run(['git','apply','--whitespace=nowarn',str(assets/(patch+'.patch'))],cwd=d,check=True)
    return d
def build(d,app,profile=False,env=None):
    args=['build-pgo'] if profile else ['build','--release','--frozen','--bin',app,'--target',host]
    subprocess.run(['cargo']+args,cwd=d,env=env,check=True)
    exe=d/'target'/host/'release'/(app+('.exe' if win else ''))
    return exe
def package(d,exe):
    env=dict(os.environ,CARGO_TARGET_DIR=str(d/'target'/host))
    subprocess.run(['cargo','run','--frozen','--example','package_artifact','--',d.name],cwd=d,env=env,check=True)
    arc=next((d/'artifacts').glob('*'))
    if win:assert arc.read_bytes()==exe.read_bytes()
    else:
        import tarfile
        with tarfile.open(arc) as tf:assert tf.extractfile(d.name).read()==exe.read_bytes()
    print('SIZE',d.name,exe.stat().st_size,arc.stat().st_size,flush=True)
def timed(argv,d,env=None):
    start=time.perf_counter_ns()
    if not win:
        with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
            start=time.perf_counter_ns()
            proc=subprocess.Popen(argv,cwd=d,stdout=output,stderr=errors,env=env)
            _,status,usage=os.wait4(proc.pid,0)
            proc.returncode=os.waitstatus_to_exitcode(status)
            elapsed=round((time.perf_counter_ns()-start)/1e6,5)
            output.seek(0);errors.seek(0)
            return proc.returncode,output.read(),errors.read(),[elapsed,usage.ru_maxrss//(1024 if sys.platform=='darwin' else 1)]
    proc=subprocess.Popen(argv,cwd=d,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env)
    out,err=proc.communicate(timeout=60)
    elapsed=round((time.perf_counter_ns()-start)/1e6,5)
    if win:
        import ctypes as c
        class Counters(c.Structure):
            _fields_=[('cb',c.c_uint32),('faults',c.c_uint32),('peak',c.c_size_t),('tail',c.c_size_t*7)]
        v=Counters()
        v.cb=c.sizeof(v)
        ok=c.windll.psapi.GetProcessMemoryInfo(c.c_void_p(int(proc._handle)),c.byref(v),v.cb)
        rss=v.peak//1024 if ok else None
    return proc.returncode,out,err,[elapsed,rss]
def bench(label,paths,rounds,fn):
    rng=random.Random(261212)
    orders=list(itertools.permutations(paths))
    assert rounds%len(orders)==0
    samples=[]
    for loop in range(-1,rounds//len(orders)):
        rng.shuffle(orders)
        for seq in orders:
            row={name:fn(name,paths[name]) for name in seq}
            if loop>=0:samples.append(row)
    for i in range(0,len(samples),10):
        print('SAMPLES',label,i,json.dumps(samples[i:i+10],separators=(',',':')),flush=True)
    for n in paths:
        ms=[v[n][0] for v in samples]
        print('TIMING',label,n,len(ms),statistics.median(ms),sorted(ms)[math.ceil(len(ms)*.95)-1],sum(m>=100 for m in ms),flush=True)
import zipfile,zlib,xml.etree.ElementTree as ET,re
# Data is generated from this checkout only. No workbook or network response is published.
master=root/'fuel_cost_chungcheong.xlsx'
initial=master.read_bytes()
bookdir=work/'trial';bookdir.mkdir()
book=bookdir/master.name
paths={}
def stage(nm):
    d=prepare(nm,[] if nm=='main' else [nm])
    if nm=='F2':
        ex=d/'src/excel'
        raw=(ex/'excel_styles.xml').read_bytes()
        c=zlib.compressobj(9,zlib.DEFLATED,-15)
        packed=c.compress(raw)+c.flush()
        assert zlib.decompress(packed,-15)==raw
        (ex/'style.deflate').write_bytes(packed)
    return d
tool=Path(subprocess.check_output(['rustc','--print','sysroot'],text=True).strip())/'lib/rustlib'/host/'bin'/('llvm-profdata.exe' if win else 'llvm-profdata')
def run_live(exe,nm,phase):
    book.write_bytes(initial)
    r=subprocess.run([exe,'--verify'],cwd=bookdir,capture_output=True,timeout=120)
    print('LIVE_CHECK',nm,phase,r.returncode,sha(book.read_bytes()),flush=True)
    if r.returncode:
        codes=re.findall(r'WinHttp[a-zA-Z]+|HTTP [0-9]{3}|\b12[0-9]{3}\b|NetFunnel|OLE2|Opinet|Content-Length|Set-Cookie|ZIP|XLSX|B12',r.stderr.decode('utf8','replace'))
        print("LIVE_DIAG",nm,codes[:12],flush=True)
        assert initial==book.read_bytes()
        return False
    with zipfile.ZipFile(book) as z:assert z.testzip()==None
    return True
failures=[]
for nm in (['main','F2','F1','Fwin'] if win else ['main','F2','F1']):
    d=stage(nm)
    (d/'pgo').mkdir();(d/'raw').mkdir()
    train=build(d,'fcupdater',env=dict(os.environ,RUSTFLAGS='-Cprofile-generate='+str(d/'raw')))
    if run_live(train,nm,'train'):
        subprocess.run([tool,'merge','-o',d/'pgo'/(host+'.profdata'),*list((d/'raw').glob('*.profraw'))],check=True)
        exe=build(d,'fcupdater',profile=True)
        package(d,exe)
        if not run_live(exe,nm,'release'):failures.append(nm)
    else:failures.append(nm)
    if win and nm in ('main','Fwin'):
        src=d/'src/source_download/winhttp.rs'
        start=src.read_text(encoding='utf8')
        token='let request = Self::non_null_handle(raw_req, "WinHttpOpenRequest")?;'
        assert start.count(token)==1
        insert='if path=="/local-success-fixture" { '+('let _owner=DropGuard::dismiss(client); ' if nm=='Fwin' else '')+'return Ok(HttpResponse {status:200,body:Vec::new(),headers:ResponseHeaders::default()}); }'
        src.write_text(start.replace(token,token+insert+'\nif path=="/local-error-fixture" {return Err("intentional local test failure".into());}')+(assets/'retry.rs').read_text(encoding='utf8'),encoding='utf8')
        result=subprocess.run(['cargo','test','--release','--frozen','--bin','fcupdater','recover_after_request_handle_error'],cwd=d,capture_output=True)
        ok=result.returncode==0 and b'1 passed' in result.stdout
        print('RECOVERY',nm,ok,flush=True)
        if not ok:
            print('RECOVERY_TEST_ERROR',nm,result.returncode)
            failures.append(nm+'-recovery')
        online=subprocess.run(['cargo','test','--release','--frozen','--bin','fcupdater','online_after_request_error'],cwd=d,capture_output=True)
        print('RECOVERY',nm,'online',online.returncode==0 and b'1 passed' in online.stdout,flush=True)
print("LIVE_FAILURES",failures,flush=True)
assert not failures,failures

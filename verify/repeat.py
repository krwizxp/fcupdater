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
for nm in ['main','F2']:
    paths[nm]=stage(nm)
# Use an isolated, hash-locked parser/writer dependency to generate the BIFF fixtures.
req=work/'requirements.txt'
req.write_text('xlwt==1.3.0 --hash=sha256:a082260524678ba48a297d922cc385f58278b8aa68741596a87de01a9c628b2e\n')
subprocess.run([sys.executable,'-m','pip','install','--disable-pip-version-check','--target',str(work/'deps'),'--no-deps','--require-hashes','-r',str(req)],check=True)
sys.path.insert(0,str(work/'deps'))
import xlwt
with zipfile.ZipFile(master) as z:
    ss=[''.join(t.text or '' for t in si.findall('.//{*}t')) for si in ET.fromstring(z.read('xl/sharedStrings.xml'))]
    doc=ET.fromstring(z.read('xl/worksheets/sheet1.xml'))
rows=[]
for row in doc.findall('.//{*}row'):
    if not 15<=int(row.get('r'))<=884:continue
    r={}
    for cell in row.findall('{*}c'):
        v=cell.findtext('{*}v')
        r[re.sub(r'\d','',cell.get('r'))]=ss[int(v)] if cell.get('t')=='s' else v
    reg={'세종':'세종시','대전':'대전','청주':'충북 청주시'}.get(r['B'],'충남 '+r['B']+'시')
    rows.append([reg]+[r.get(c) or '-' for c in 'CFDEHGJ'])
assert len(rows)==870
for kind in ['same','high','low']:
    wb=xlwt.Workbook(); sheet=wb.add_sheet('Sheet1')
    for j,value in enumerate(['지역','상호','주소','상표','셀프여부','고급휘발유','휘발유','경유'],1):sheet.write(3,j,value)
    for i,source in enumerate(rows):
        record=source.copy()
        if kind=='high':record[5:8]=[2050+(i*47)%109,1710+(i*29)%100,1640+(i*59)%123]
        if kind=='low' and i%71==1:record[7]=int(record[7] if record[7]!='-' else '1600')+23
        for j,value in enumerate(record,1):sheet.write(i+4,j,str(value))
    wb.save(str(work/(kind+'.xls')))
tool=Path(subprocess.check_output(['rustc','--print','sysroot'],text=True).strip())/'lib/rustlib'/host/'bin'/('llvm-profdata.exe' if win else 'llvm-profdata')
for nm in paths:
    d=work/nm
    subprocess.run(['git','apply','--whitespace=nowarn',str(assets/'replay.patch')],cwd=d,check=True)
    (d/'pgo').mkdir();(d/'raw').mkdir()
    train=build(d,'fcupdater',env=dict(os.environ,RUSTFLAGS='-Cprofile-generate='+str(d/'raw')))
    for kind in ['same','high']:
        for flag in [[],['--verify']]:
            book.write_bytes(initial)
            subprocess.run([train,*flag],cwd=bookdir,env=dict(os.environ,TEST_XLS=str(work/(kind+'.xls'))),check=True,stdout=subprocess.DEVNULL)
    subprocess.run([tool,'merge','-o',d/'pgo'/(host+'.profdata'),*list((d/'raw').glob('*.profraw'))],check=True)
    paths[nm]=build(d,'fcupdater',profile=True)
    print('PGO_SIZE',nm,paths[nm].stat().st_size,flush=True)
def invoke(e,src,kind,verify):
    book.write_bytes(src)
    rc,out,err,t=timed([e]+['--verify']*verify,bookdir,dict(os.environ,TEST_XLS=str(work/(kind+'.xls'))))
    data=book.read_bytes()
    assert not rc or src==data
    return (rc,sha(data),sha(out),sha(err)),t
for label,src in [('truncated',initial[:-15])]+([('Excel',(work/'office.xlsx').read_bytes())] if (work/'office.xlsx').exists() else []):
    results=[invoke(e,src,'low',True)[0] for e in paths.values()]
    assert len(set(results))==1 and (label!='truncated' or results[0][0]!=0)
    print('WORKBOOK',label,results[0][0],flush=True)
paths['control']=paths['main'].with_name('copy'+paths['main'].suffix)
shutil.copy2(paths['main'],paths['control'])
assert paths['control'].read_bytes()==paths['main'].read_bytes()
for kind,flag in [('same',True)]:
    ref=invoke(paths['main'],initial,kind,flag)[0]
    assert ref[0]==0
    with zipfile.ZipFile(book) as z:assert z.testzip() is None
    print('OUTPUT',kind,flag,ref[1],flush=True)
    def trial(nm,e):
        sig,t=invoke(e,initial,kind,flag)
        assert sig==ref,(nm,kind,flag)
        return t
    bench('sameRepeat',paths,360,trial)

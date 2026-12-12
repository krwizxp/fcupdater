import sys,os,subprocess,shutil,tempfile
from pathlib import Path
with tempfile.TemporaryDirectory() as folder:
    source=Path('fuel_cost_chungcheong.xlsx')
    dest=Path(folder)/source
    shutil.copyfile(source,dest)
    r=subprocess.run([Path(os.environ['RUNNER_TEMP'])/'restore.exe','--verify'],cwd=folder,capture_output=True,timeout=210)
    print('RESTORE release',r.returncode,'12175' if b'12175' in r.stderr else 'other',dest.read_bytes()==source.read_bytes())
    if sys.argv[1]=='1':assert r.returncode!=0 and b'12175' in r.stderr and dest.read_bytes()==source.read_bytes()
    else:assert r.returncode==0

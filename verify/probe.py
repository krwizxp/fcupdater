import ctypes as c,platform,sys,subprocess,os,socket,ssl,time
def probe(host,path):
    lib=c.WinDLL('winhttp',use_last_error=True)
    for name in ['WinHttpOpen','WinHttpConnect','WinHttpOpenRequest']:getattr(lib,name).restype=c.c_void_p
    handles=[]
    def check(ok):
        if not ok:raise c.WinError(c.get_last_error())
        return ok
    def keep(v):
        h=c.c_void_p(check(v));handles.append(h);return h
    def opt(h,o,v):check(lib.WinHttpSetOption(h,o,c.byref(c.c_uint32(v)),4))
    try:
        s=keep(lib.WinHttpOpen('fcupdater',4,None,None,0))
        check(lib.WinHttpSetTimeouts(s,30000,30000,60000,60000))
        for k,v in [(84,0x2800),(144,1),(195,1),(140,1)]:opt(s,k,v)
        h=keep(lib.WinHttpConnect(s,host,443,0))
        r=keep(lib.WinHttpOpenRequest(h,'GET',path,None,None,None,0x800000))
        for k,v in [(79,1),(63,3),(91,262144)]:opt(r,k,v)
        check(lib.WinHttpSendRequest(r,None,0,None,0,0,0))
        check(lib.WinHttpReceiveResponse(r,None))
        return 0
    except OSError as err:return err.winerror
    finally:
        for h in reversed(handles):lib.WinHttpCloseHandle(h)
def strict(host,path):
    for attempt in range(2):
        e=probe(host,path)
        print('PROBE WinHTTP automatic proxy TLS12+ revocation',host,attempt,e,flush=True)
        if e!=12002 or attempt:break
        time.sleep(4)
    return e
def diagnose(host):
    for specs in ['ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384','ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384:AES128-GCM-SHA256','ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384:AES256-GCM-SHA384','ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384:AES128-SHA256','ECDHE-RSA-AES128-GCM-SHA256:ECDHE-RSA-AES256-GCM-SHA384:AES128-SHA']:
        ctx=ssl.create_default_context();ctx.maximum_version=ssl.TLSVersion.TLSv1_2;ctx.set_ciphers(specs)
        try:
            with socket.create_connection((host,443),timeout=10) as s,ctx.wrap_socket(s,server_hostname=host) as t:
                print('DIAG OpenSSL',host,specs,t.cipher(),flush=True)
                break
        except OSError as e:print('DIAG OpenSSL',host,specs,str(e)[:150],flush=True)
if __name__=='__main__':
    print('HOST',platform.platform(),platform.machine(),c.sizeof(c.c_void_p),os.environ.get('ImageOS'),flush=True)
    assert platform.machine()=='AMD64' and c.sizeof(c.c_void_p)==8 and sys.getwindowsversion().build>=26100
    control=strict('github.com','/')
    codes=[strict('www.opinet.co.kr','/user/opdown/opDownload.do'),strict('nfl.opinet.co.kr','/')]
    if 'restore' not in sys.argv:
        for host,code in zip(['www.opinet.co.kr','nfl.opinet.co.kr'],codes):
            if code==12175:diagnose(host)
    sys.exit(2 if control else (1 if any(codes) else 0))

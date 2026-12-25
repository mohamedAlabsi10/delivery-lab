"""Launch Delivery Lab on GitHub Codespaces. Use synthetic data only."""
import io, json, os, shutil, subprocess, sys, time, threading, zipfile
from pathlib import Path

repo=Path(__file__).resolve().parent
store=Path(os.environ.get("DELIVERY_HOME",str(repo.parent/".delivery-store")))
store.mkdir(exist_ok=True)
base=store/"delivery-lab"
os.environ.update(DATA_DIR=str(store/"jobs"),WORKERS="2",OPENBLAS_NUM_THREADS="1",
                  JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=2 -XX:+UseSerialGC")
def call(*args):
    subprocess.run(args,check=True,cwd=store)

if not base.exists():
    call(sys.executable,str(repo/"setup_project.py"))
if not shutil.which("java"):
    call("sudo","apt-get","-o","Dir::Etc::sourcelist=/etc/apt/sources.list.d/debian.sources","-o","Dir::Etc::sourceparts=-","update","-qq")
    call("sudo","apt-get","install","-y","--no-install-recommends","openjdk-17-jre-headless")
if not os.environ.get("DELIVERY_INSTALLED"):
    vpy=store/"venv/bin/python"
    if not vpy.exists():
        call(sys.executable,"-m","venv",str(store/"venv"))
    if not (store/"installed").exists():
        call(str(vpy),"-m","pip","install","--disable-pip-version-check","-r",str(base/"requirements.txt"))
        (store/"installed").touch()
    os.environ["DELIVERY_INSTALLED"]="1"
    os.environ["PATH"]=str(vpy.parent)+":"+os.environ["PATH"]
    os.execv(str(vpy),[str(vpy),"-u",str(repo/"cloud.py")])

os.chdir(base)
sys.path.insert(0,str(base))
import app as service
from flask import request,session,redirect,send_file,abort,render_template_string
from waitress import serve
import secrets
from generate import generate
from urllib.request import urlopen

if not Path("demo.parquet").exists():
    generate(10000,"demo.parquet")
server=service.app
server.secret_key=secrets.token_bytes(32)
server.config.update(SESSION_COOKIE_SAMESITE="Lax",MAX_CONTENT_LENGTH=48*1024**2)
marker=store/"sample-id"
def demo_id():
    return marker.read_text().strip() if marker.exists() else ""
def allowed(key):
    return key==demo_id() or key in session.get("jobs",[])
def all_jobs():
    return [j for j in service.history() if allowed(j["id"])]

@server.before_request
def access():
    key=request.args.get("job") or (request.view_args or {}).get("key")
    if key and not allowed(key):abort(404)
    if request.endpoint in ("listing","monitor"):abort(404)
    if request.endpoint=="submit":
        jobs=service.history()
        if sum(j['status'] in ('Running','Queued') for j in jobs)>=3 or len(jobs)>=50:
            return "The class demo queue is full. Please try later.",429
        if request.headers.get("Sec-Fetch-Site")=="cross-site":abort(403)

@server.after_request
def remember(response):
    if request.endpoint=="submit" and response.status_code in (202,302):
        key=response.json["id"] if response.status_code==202 else response.location.split("job=")[-1]
        session['jobs']=(session.get('jobs',[])+[key])[-25:]
    response.headers["Cache-Control"]="no-store"
    return response

@server.get('/sample')
def sample():
    return send_file(base/'demo.parquet',as_attachment=True)

@server.get('/proof')
def proof():
    path=store/'checks.json'
    return server.response_class(path.read_text() if path.exists() else '{"status":"Starting"}',mimetype="application/json")

tpl=Path("templates/index.html").read_text()
links="""<section style="padding:14px 20px">
<strong>GitHub Codespaces</strong> &nbsp; / &nbsp; Two Spark workers
<p style="margin:8px 0">Use sample data only. Your own runs are visible in this browser session.</p>
<a href="/sample">Download sample</a> &nbsp; · &nbsp;
{% if sample %}<a href="/?job={{sample}}">Open cloud test</a> &nbsp; · &nbsp;{% endif %}
<a href="/proof">Storage check</a> &nbsp; · &nbsp;
<a href="https://github.com/mohamedAlabsi10/delivery-lab">Source code</a>
</section>"""
tpl=tpl.replace("{% if not current %}",links+"{% if not current %}").replace("256 MB","48 MB")
tpl=tpl.replace("Workspace volume","Codespaces volume")
tpl=tpl.replace("{{current.storage}}","Codespaces volume")
tpl=tpl.replace("<h3>Prepare data</h3>",'<p>For the four tasks, use the downloaded sample or your own delivery table.</p><h3>Prepare data</h3>')
tpl=tpl.replace("<p>Updates every three seconds.</p>",'<p>Updates every three seconds.</p>{% if live %}<h3>Spark progress</h3>{{grid(live)}}{% endif %}')
def home():
    key=request.args.get('job')
    current=service.details(key) if key else None
    live=[]
    if current and current.get("application") and current["status"]=="Running":
        try:
            live=service.monitor().get_json()["jobs"][:6]
        except Exception:
            pass
    return render_template_string(tpl,current=current,jobs=all_jobs(),tasks=service.engine.needed,sample=demo_id(),live=live)
server.view_functions["page"]=home

def verify():
    report={"status":"Starting","platform":"GitHub Codespaces" if os.getenv("CODESPACES") else "Local test",
            "storage":str(service.root),"spark_workers":2}
    def log():
        service.save(store/'checks.json',report)
        print(report,flush=True)
    try:
        with server.test_client() as client:
            old=demo_id()
            if old:
                before=service.details(old)
                report["previous_sample_read"]=before['status']=='Completed'
                report["previous_job"]=old
            if old and report.get("previous_sample_read"):
                key=old
            else:
                with open('demo.parquet','rb') as f:
                    result=client.post('/jobs?api=1',data=dict(file=(f,'demo.parquet'),task=list(service.engine.needed),missing='on',duplicates='on'))
                assert result.status_code==202,result.status_code
                key=result.json['id']
                marker.write_text(key)
            report.update(job=key,status='Running')
            log()
            for _ in range(300):
                j=service.details(key)
                if j['status'] in ('Completed','Failed'):break
                if j['step']!=report.get('step'):
                    report.update(step=j['step'],application=j.get('application'))
                    log()
                time.sleep(2)
            assert j['status']=='Completed',j['error']
            stored=service.root/key/'input/demo.parquet'
            assert stored.read_bytes()==Path('demo.parquet').read_bytes()
            assert j['original']['rows']==10100 and j['prepared']['rows']==9980
            for task in ['K-Means','By zone','By month']:
                assert sum(row['orders'] for row in j['results'][task])==9980
            assert 0<j['results']['Regression'][0]['rmse']<10
            download=client.get('/download/'+key)
            with zipfile.ZipFile(io.BytesIO(download.data)) as z:
                assert z.testzip() is None and len(z.namelist())==7
                assert all(z.read(n)==(service.root/key/n).read_bytes() for n in z.namelist())
                report.update(files=sorted(z.namelist()),zip_verified=True)
            assert client.get('/?job='+key).status_code==200
            report.update(status='Passed',step='Cloud file read and ZIP checked',input_match=True,
                          original_rows=10100,clean_rows=9980,application=j['application'],
                          started=j['started'],finished=j['finished'],tasks=j['tasks'])
    except Exception as exc:
        import traceback
        traceback.print_exc()
        report.update(status='Failed',reason=str(exc)[:200])
    log()

for job in service.history():
    if job["status"] in ("Running","Queued"):
        job.update(status="Failed",error="Interrupted by restart",finished=service.now())
        service.save(service.root/job["id"]/"job.json",job)
cluster=subprocess.Popen(["bash","cluster.sh","2"])
for _ in range(90):
    try:
        with urlopen('http://127.0.0.1:8080/json/',timeout=2) as r:
            if json.load(r)['aliveworkers']>=2:break
    except OSError:pass
    time.sleep(1)
else: raise SystemExit("Spark did not start")
threading.Thread(target=verify,daemon=True).start()
serve(server,host='127.0.0.1',port=8000,max_request_body_size=48*1024**2)

"""Delivery Lab | SICT 4313

Run python setup_project.py once to create the delivery-lab folder.
The source is kept below as plain text, one section per file.
No packages are installed by this script. Existing folders are left alone.
"""
from pathlib import Path
import zipfile

root = Path("delivery-lab")
root.mkdir()
(root / "templates").mkdir()
(root / "evidence").mkdir()

# app.py
(root / 'app.py').write_text(r'''"""Small Flask API and website. One queue, one Spark driver."""
import os, json, uuid, threading, traceback, zipfile, io, time, hmac
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from datetime import datetime, timezone
from urllib.request import urlopen
from flask import Flask, request, jsonify, send_file, abort, redirect, render_template
from werkzeug.utils import secure_filename
import engine

app=Flask(__name__)
app.config['MAX_CONTENT_LENGTH']=256*1024**2
root=Path(os.getenv('DATA_DIR','data')).resolve()
root.mkdir(parents=True,exist_ok=True)
bucket=os.getenv('S3_BUCKET')
workers=int(os.getenv('WORKERS','2'))
pool=ThreadPoolExecutor(max_workers=1)
spark=None
if bucket:
    import boto3
    s3=boto3.client('s3')

@app.before_request
def protect():
    key=os.getenv('APP_PASSWORD')
    if key and not hmac.compare_digest((request.authorization.password or '') if request.authorization else '',key):
        return 'Please sign in',401,{'WWW-Authenticate':'Basic realm="Delivery Lab"'}

def now():
    return datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')

def save(path,obj):
    temp=path.with_suffix('.tmp')
    temp.write_text(json.dumps(obj,default=str,indent=2,allow_nan=False))
    temp.replace(path)

def backup(path):
    if bucket:
        s3.upload_file(str(path),bucket,'delivery/'+path.relative_to(root).as_posix())

def job_path(key):
    if len(key)!=12 or any(c not in '0123456789abcdef' for c in key):
        abort(404)
    folder=root/key
    if not (folder/'job.json').exists(): abort(404)
    return folder

def history():
    jobs=[json.loads(f.read_text()) for f in root.glob('*/job.json')]
    return sorted(jobs,key=lambda j:j['created'],reverse=True)

def process(job):
    global spark
    folder=root/job['id']
    file=folder/'input'/job['file']
    df=clean=None
    def update(step):
        job['step']=step
        save(folder/'job.json',job)
        if spark:
            spark.sparkContext.setJobGroup(job['id'],step)
    try:
        job.update(status='Running',started=now())
        update('Saving input')
        backup(file)
        uri=f"s3a://{bucket}/delivery/{job['id']}/input/{file.name}" if bucket else file.as_uri()
        if spark is None:
            spark=engine.session(workers)
        engine.wait_workers(spark,workers)
        job.update(application=spark.sparkContext.applicationId,workers=workers)
        update('Reading dataset')
        df=engine.read_data(spark,uri,file.suffix[1:]).cache()
        update('Checking columns')
        raw=engine.profile(df)
        if raw['rows']==0: raise ValueError('Upload a non-empty dataset.')
        save(folder/'original.json',raw)
        backup(folder/'original.json')
        update('Preparing data')
        clean=engine.prepare(df,job['missing'],job['duplicates']).repartition(32).cache()
        ready=engine.profile(clean)
        if ready['rows']==0: raise ValueError('No rows left after cleaning.')
        save(folder/'prepared.json',ready)
        backup(folder/'prepared.json')
        for name in job['tasks']:
            update(name)
            result=engine.analyze(clean,name)
            output=folder/(name.replace(' ','_')+'.json')
            save(output,result)
            backup(output)
        job.update(status='Completed',step='Results ready',finished=now())
    except Exception as e:
        traceback.print_exc()
        job.update(status='Failed',error=(str(e).strip() or type(e).__name__)[:300],finished=now())
    finally:
        save(folder/'job.json',job)
        try:
            backup(folder/'job.json')
        except Exception:
            traceback.print_exc()
        if clean is not None: clean.unpersist()
        if df is not None: df.unpersist()

def details(key):
    folder=job_path(key)
    job=json.loads((folder/'job.json').read_text())
    tables={}
    for f in sorted(folder.glob('*.json')):
        if f.stem=='job': continue
        obj=json.loads(f.read_text())
        if f.stem in ('original','prepared'):
            job[f.stem]=obj
        else:
            tables.update(obj)
    job['results']=tables
    return job

@app.get('/api/jobs')
def listing(): return jsonify(history())

@app.get('/api/jobs/<key>')
def detail(key):
    return app.response_class(json.dumps(details(key)),mimetype='application/json')

@app.get('/api/spark')
def monitor():
    if not spark: return jsonify({})
    sc=spark.sparkContext
    with urlopen(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/jobs",timeout=4) as f:
        jobs=json.load(f)
    fields=['jobId','status','numTasks','numCompletedTasks','numFailedTasks','description']
    return jsonify(application=sc.applicationId,master=sc.master,executors=engine.executors(spark),
                   jobs=[{k:j.get(k) for k in fields} for j in jobs[:12]])

@app.post('/jobs')
def submit():
    f=request.files.get('file')
    name=secure_filename(f.filename or '') if f else ''
    ext=Path(name).suffix.lower()
    tasks=request.form.getlist('task')
    if ext not in ['.csv','.parquet','.json'] or any(t not in engine.needed for t in tasks):
        return 'Choose a CSV, JSON Lines or Parquet file and valid tasks.',400
    key=uuid.uuid4().hex[:12]
    folder=root/key
    folder.mkdir()
    name=Path(name).stem[:100]+ext
    (folder/'input').mkdir()
    f.save(folder/'input'/name)
    size=(folder/'input'/name).stat().st_size
    if size==0:
        (folder/'input'/name).unlink()
        (folder/'input').rmdir()
        folder.rmdir()
        return 'Empty file',400
    job=dict(id=key,file=name,size=size,created=now(),started=None,finished=None,
             status='Queued',error='',step='Waiting',tasks=tasks,missing='missing' in request.form,
             duplicates='duplicates' in request.form,storage='Amazon S3' if bucket else 'Workspace volume')
    save(folder/'job.json',job)
    pool.submit(process,job.copy())
    if request.args.get('api'): return jsonify(job),202
    return redirect('/?job='+key)

@app.get('/download/<key>')
def download(key):
    folder=job_path(key)
    buf=io.BytesIO()
    with zipfile.ZipFile(buf,'w',zipfile.ZIP_DEFLATED) as z:
        for f in folder.glob('*.json'):
            z.write(f,f.name)
    buf.seek(0)
    return send_file(buf,download_name='results-'+key+'.zip',as_attachment=True)

@app.get('/')
def page():
    key=request.args.get('job')
    return render_template('index.html',jobs=history(),tasks=engine.needed,
            current=details(key) if key else None)

if __name__=='__main__':
    for previous in history():
        if previous['status'] in ('Queued','Running'):
            previous.update(status='Failed',error='Server restarted. Submit again.',finished=now())
            save(root/previous['id']/'job.json',previous)
    from waitress import serve
    serve(app,host=os.getenv('HOST','127.0.0.1'),port=int(os.getenv('PORT','8000')),max_request_body_size=256*1024**2)
''', encoding='utf-8')

# engine.py
(root / 'engine.py').write_text(r'''import os, time, json
from urllib.request import urlopen
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import NumericType

def session(n):
    os.environ.setdefault("SPARK_LOCAL_IP","127.0.0.1")
    base = (SparkSession.builder.appName("Delivery Lab")
        .master(os.getenv("SPARK_MASTER","spark://127.0.0.1:7077"))
        .config("spark.cores.max",str(n)).config("spark.executor.cores","1")
        .config("spark.executor.memory","600m").config("spark.sql.shuffle.partitions","32")
        .config("spark.sql.adaptive.enabled","false")
        .config("spark.ui.bindAddress","127.0.0.1")
        .config("spark.ui.showConsoleProgress","false"))
    if os.getenv("S3_BUCKET"):
        base = base.config("spark.jars.packages","org.apache.hadoop:hadoop-aws:3.4.1")
    spark = base.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def executors(spark):
    sc=spark.sparkContext
    with urlopen(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/executors",timeout=5) as r:
        return [e for e in json.load(r) if e['id']!='driver' and e['isActive']]

def wait_workers(spark,n):
    for _ in range(100):
        if len(executors(spark))==n:
            return
        time.sleep(1)
    raise RuntimeError(f"Expected {n} active executors. Check the Spark cluster.")

def prepare(df, missing, duplicates):
    if missing:
        df=df.na.drop()
    if duplicates:
        df=df.dropDuplicates()
    return df

def zones(df):
    return df.groupBy('zone').agg(F.count('*').alias('orders'),
        F.round(F.avg('minutes'),2).alias('mean_min'),
        F.percentile_approx('minutes',.9,1000).alias('p90_min')).orderBy('zone')

def months(df):
    return df.groupBy('month').agg(F.count('*').alias('orders'),
        F.round(F.avg('minutes'),2).alias('mean_min'),
        F.round(F.avg(F.when(F.col('minutes')>40,100).otherwise(0)),2).alias('over_40_pct')).orderBy('month')

def read_data(spark, uri, ext):
    reader=spark.read.option('mode','FAILFAST')
    if ext=='csv':
        df=reader.option('header',True).option('inferSchema',True).csv(uri)
    elif ext=='json':
        df=reader.json(uri)
    else:
        df=reader.parquet(uri)
    if not df.columns or len(df.columns)>40:
        raise ValueError("Use 1 to 40 columns.")
    names=[x.strip().lower() for x in df.columns]
    if len(set(names))!=len(names) or any(not x.isidentifier() for x in names):
        raise ValueError("Use unique column names with letters, digits and underscores.")
    df=df.toDF(*names)
    if any(f.dataType.typeName() in ('struct','array','map','binary') for f in df.schema):
        raise ValueError('Please upload a flat table.')
    return df

def profile(df):
    expr=[F.count('*').alias('rows')]
    for i, field in enumerate(df.schema):
        c=F.col(field.name)
        expr.extend([F.count(c).alias(f'n{i}'),F.countDistinct(c).alias(f'd{i}'),
                     F.min(c).alias(f'lo{i}'),F.max(c).alias(f'hi{i}')])
        if isinstance(field.dataType,NumericType):
            expr.append(F.round(F.avg(c),3).alias(f'm{i}'))
    row=df.agg(*expr).first().asDict()
    data=[]
    for i, field in enumerate(df.schema):
        data.append(dict(column=field.name,type=field.dataType.simpleString(),
           missing=row['rows']-row[f'n{i}'],distinct=row[f'd{i}'],
           minimum=row[f'lo{i}'],maximum=row[f'hi{i}'],mean=row.get(f'm{i}')))
    return dict(rows=row['rows'],columns=len(data),stats=data,
                preview=[r.asDict() for r in df.take(6)])

def model_data(df, columns):
    from pyspark.ml.feature import VectorAssembler
    return VectorAssembler(inputCols=columns, outputCol='features').transform(df)

def regression(df):
    from pyspark.ml.regression import LinearRegression
    from pyspark.ml.evaluation import RegressionEvaluator
    data=model_data(df.na.drop(subset=['km','items','busy','minutes']),['km','items','busy'])
    train,test=data.randomSplit([.8,.2],seed=42)
    fit=LinearRegression(labelCol='minutes',solver='normal',regParam=0.0).fit(train)
    pred=fit.transform(test).cache()
    try:
        scores={m:round(RegressionEvaluator(labelCol='minutes',metricName=m).evaluate(pred),4)
                for m in ['rmse','mae','r2']}
        scores.update(test_rows=pred.count(),intercept=round(fit.intercept,4))
        for key, weight in zip(['km','items','busy'],fit.coefficients):
            scores[key]=round(float(weight),4)
        sample=pred.select('km','items','busy','minutes',F.round('prediction',2).alias('predicted')).take(8)
        return [scores],[r.asDict() for r in sample]
    finally:
        pred.unpersist()

def clusters(df):
    from pyspark.ml.clustering import KMeans
    data=model_data(df.na.drop(subset=['km','items']),['km','items'])
    fit=KMeans(k=3,seed=42,maxIter=15,solver='row').fit(data)
    return fit.transform(data).groupBy('prediction').agg(F.count('*').alias('orders'),
        F.round(F.avg('km'),2).alias('mean_km'),F.round(F.avg('items'),2).alias('mean_items')).orderBy('prediction')

needed={'Regression':['km','items','busy','minutes'],'K-Means':['km','items'],
        'By zone':['zone','minutes'],'By month':['month','minutes']}

def analyze(df, name):
    for col in needed[name]:
        if col not in df.columns or (col!='zone' and not isinstance(df.schema[col].dataType,NumericType)):
            raise ValueError(f'{name} needs {col}'+('' if col=='zone' else ' as a number'))
    if name=='Regression':
        scores,example=regression(df)
        return {name:scores,'Predictions':example}
    fn={'By zone':zones,'By month':months,'K-Means':clusters}[name]
    return {name:[r.asDict() for r in fn(df).limit(100).collect()]}
''', encoding='utf-8')

# client.py
(root / 'client.py').write_text(r'''"""Optional desktop client for the same Flask service."""
import sys, os, requests
from pathlib import Path
from PySide6.QtCore import Qt,QTimer
from PySide6.QtWidgets import (QApplication,QLabel,QWidget,QPushButton,QFrame,
    QHBoxLayout,QVBoxLayout,QFileDialog,QTableWidget,QTableWidgetItem,QHeaderView,
    QCheckBox,QAbstractItemView,QMessageBox,QComboBox)

def label(text,style=''):
    w=QLabel(text)
    w.setTextFormat(Qt.PlainText)
    w.setStyleSheet(style)
    return w

def button(name,action,primary=False):
    w=QPushButton(name)
    if primary: w.setObjectName('primary')
    w.clicked.connect(action)
    return w

def row(box):
    r=QHBoxLayout()
    box.addLayout(r)
    return r

def table(box,rows):
    if not rows: return
    keys=list(rows[0])
    t=QTableWidget(len(rows),len(keys))
    t.horizontalHeader().setSectionResizeMode(QHeaderView.Stretch)
    t.setHorizontalHeaderLabels([k.replace('_',' ').title() for k in keys])
    t.verticalHeader().hide()
    t.setShowGrid(False)
    t.setAlternatingRowColors(True)
    t.setEditTriggers(QAbstractItemView.NoEditTriggers)
    for i,r in enumerate(rows):
        for j,k in enumerate(keys):
            v=r[k]
            item=QTableWidgetItem(str(v) if v is not None else '—')
            item.setTextAlignment(Qt.AlignCenter)
            t.setItem(i,j,item)
    t.verticalHeader().setDefaultSectionSize(29)
    t.setMinimumHeight(min(38+len(rows)*29,390))
    box.addWidget(t)
    return t

class Dashboard(QWidget):
    def __init__(self):
        super().__init__()
        self.base=os.getenv('SERVICE_URL','http://127.0.0.1:8000').rstrip('/')
        self.http=requests.Session()
        if os.getenv('APP_PASSWORD'): self.http.auth=('student',os.environ['APP_PASSWORD'])
        self.setWindowTitle('Delivery Lab')
        self.resize(1280,720)
        self.setMinimumSize(1100,680)
        self.setStyleSheet("""
        QWidget{font:16px 'DejaVu Sans';color:#152e48;background:#f2f5f8}
        QLabel{background:transparent}
        QFrame#panel{background:white;border-radius:12px}
        QPushButton,QComboBox{background:#e8eff5;border:0px;border-radius:6px;
            padding:10px 14px;font-weight:bold}
        QPushButton:hover{background:#d7e5ef}
        QPushButton#primary{background:#08695e;color:white}
        QPushButton#primary:hover{background:#075249}
        QCheckBox{background:white;spacing:10px;padding:6px 0px}
        QCheckBox::indicator{width:18px;height:18px}
        QTableWidget{border:0px;background:white;alternate-background-color:#f2f6f8;
            font:15px 'DejaVu Sans';selection-background-color:#d5ebe5;selection-color:#162837}
        QHeaderView::section{background:#e5eef4;color:#24415a;padding:7px;border:0px;font-weight:bold}
        """)
        main=QVBoxLayout(self)
        main.setContentsMargins(30,18,30,25)
        bar=row(main)
        bar.addWidget(label('Delivery Lab','font-size:29px;font-weight:bold'))
        bar.addWidget(label('   /   PySpark','color:#547084;font-size:18px'))
        bar.addStretch()
        for name,fn in [('New job',self.new),('History',self.history),('Spark monitor',self.monitor)]:
            bar.addWidget(button(name,fn))
        main.addSpacing(9)
        self.outer=main
        self.panel=None
        self.key=None
        self.file=None
        self.timer=QTimer(self)
        self.timer.timeout.connect(self.poll)
        self.new()

    def get(self,url):
        r=self.http.get(self.base+url,timeout=8)
        r.raise_for_status()
        return r.json()

    def start(self,title,subtitle):
        self.timer.stop()
        if self.panel:
            self.panel.setParent(None)
            self.panel.deleteLater()
        self.panel=QFrame()
        self.panel.setObjectName('panel')
        self.outer.addWidget(self.panel,1)
        box=QVBoxLayout(self.panel)
        box.setContentsMargins(26,19,26,20)
        box.setSpacing(10)
        box.addWidget(label(title,'font-size:25px;font-weight:bold'))
        box.addWidget(label(subtitle,'color:#506980'))
        return box

    def new(self):
        box=self.start('New analysis','Upload a flat table and choose which operations to run.')
        r=row(box)
        r.addWidget(button('Choose file',self.choose))
        self.filename=label('CSV, JSON Lines or Parquet   •   Up to 256 MB')
        r.addWidget(self.filename,1)
        if self.file: self.select_file(self.file)
        self.checks={}
        for title,names in [('Prepare data',['Drop missing rows','Remove duplicate rows']),
                            ('Analyze data',['Regression','K-Means','By zone','By month'])]:
            box.addSpacing(3)
            box.addWidget(label(title,'font-weight:bold;color:#08695e;font-size:19px'))
            for name in names:
                r=row(box)
                c=QCheckBox(name)
                c.setChecked(True)
                self.checks[name]=c
                r.addWidget(c,1)
                r.addWidget(label({'Regression':'Predict minutes from km, items and busy',
                    'K-Means':'Group orders by km and items into three clusters',
                    'By zone':'Compare mean and 90th percentile delivery times',
                    'By month':'Count orders and check the share over 40 minutes',
                    'Drop missing rows':'Keep rows that have a value in every column',
                    'Remove duplicate rows':'Keep one copy of each row'}[name],'color:#47607a'),2)
        box.addStretch()
        r=row(box)
        r.addWidget(label('Leave all four analyses unchecked for a profile only.'))
        r.addStretch()
        r.addWidget(button('Submit job',self.submit,True))

    def choose(self):
        f=QFileDialog.getOpenFileName(self,'Upload dataset','','Data (*.csv *.json *.parquet)')[0]
        if f: self.select_file(f)

    def select_file(self,path):
        self.file=Path(path)
        self.filename.setText(f'  {self.file.name}    •    {self.file.stat().st_size:,} bytes')

    def submit(self):
        if not self.file: return self.choose()
        selected=[k for k,c in self.checks.items() if c.isChecked()]
        data={'task':[x for x in selected if x in ['Regression','K-Means','By zone','By month']]}
        if 'Drop missing rows' in selected:data['missing']='on'
        if 'Remove duplicate rows' in selected:data['duplicates']='on'
        with self.file.open('rb') as f:
            r=self.http.post(self.base+'/jobs?api=1',files={'file':f},data=data,timeout=120)
        r.raise_for_status()
        self.key=r.json()['id']
        self.show_job(r.json())

    def history(self):
        jobs=self.get('/api/jobs')
        box=self.start('Job history','All times are UTC. Double-click a row to open the job.')
        rows=[dict(file=j['file'],status=j['status'],step=j['step'],start=j['started'],finish=j['finished']) for j in jobs]
        t=table(box,rows)
        if t: t.cellDoubleClicked.connect(lambda i,c:self.open_job(jobs[i]['id']))
        else: box.addWidget(label('No jobs yet.'))
        box.addStretch()

    def open_job(self,key):
        self.key=key
        self.show_job(self.get('/api/jobs/'+key))

    def poll(self):
        try:
            if self.view=='monitor': self.monitor()
            else: self.open_job(self.key)
        except Exception as e:
            self.timer.stop()
            self.start('Connection problem',str(e)[:110])

    def monitor(self):
        self.view='monitor'
        state=self.get('/api/spark')
        box=self.start('Spark monitor',state.get('application','Waiting for the first job')+'   /   '+state.get('master',''))
        if state:
            ex=state['executors']
            box.addWidget(label(f"{len(ex)} active executors     •     {sum(e['totalCores'] for e in ex)} cores     •     Updated every 2 seconds",'color:#08695e;font-weight:bold'))
            rows=[dict(job=j['jobId'],operation=(j['description'] or 'Spark SQL')[:23],state=j['status'],
                   tasks=j['numTasks'],finished=j['numCompletedTasks'],failed=j['numFailedTasks']) for j in state['jobs'][:10]]
            table(box,rows)
        box.addStretch()
        if self.key: box.addWidget(button('Back to job',lambda:self.open_job(self.key)))
        self.timer.start(2000)

    def show_job(self,j,tab='Prepared'):
        self.view='job'
        box=self.start(j['file']+'    /    '+j['status'],f"Job {j['id']}    •    {j['storage']}    •    Started {j['started'] or '—'}    •    Finished {j['finished'] or '—'}    UTC")
        if j['status'] in ('Queued','Running'):
            box.addSpacing(16)
            box.addWidget(label(j['step'],'font-size:24px;font-weight:bold;color:#08695e'))
            box.addWidget(label('Selected tasks     '+',  '.join(j['tasks'])))
            box.addWidget(label('Spark application     '+j.get('application','Starting')))
            box.addWidget(label('This page updates every two seconds. You can also open the Spark monitor.'))
            box.addStretch()
            self.timer.start(2000)
            return
        if j['error']:
            msg=label(j['error'],'color:#a22b2b')
            msg.setWordWrap(True)
            box.addWidget(msg)
        tabs=[k.title() for k in ('original','prepared') if k in j]+list(j['results'])
        if tabs and tab not in tabs: tab=tabs[0]
        r=row(box)
        for name in tabs:
            r.addWidget(button(name,lambda checked=False,n=name:self.show_job(j,n),name==tab))
        r.addStretch()
        if tab in ['Original','Prepared'] and tab.lower() in j:
            p=j[tab.lower()]
            box.addWidget(label(f"{p['rows']:,} rows    /    {p['columns']} columns    /    {j['size']:,} input bytes",'font-weight:bold'))
            table(box,p['stats'])
            box.addWidget(label('First row     '+ '    '.join(str(x) for x in p['preview'][0].values())[:96]))
        elif tab in j['results']:
            notes={'Regression':'Test error in minutes, R² and fitted coefficients for the three inputs.',
                   'Predictions':'Actual minutes and predicted times for eight test orders.',
                   'K-Means':'Cluster labels are arbitrary. Compare mean distance and basket size.',
                   'By zone':'P90 is the approximate time by which 90% of orders arrived.',
                   'By month':'The last column is the percentage of orders taking more than 40 minutes.'}
            box.addWidget(label(notes[tab]))
            table(box,j['results'][tab])
        box.addStretch()
        r=row(box)
        r.addWidget(label(j.get('application','')+'     •     '+j['step']))
        r.addStretch()
        r.addWidget(button('Download ZIP',self.download,True))

    def download(self):
        path=QFileDialog.getSaveFileName(self,'Save results','results.zip')[0]
        if path: self.save_zip(path)

    def save_zip(self,path):
        r=self.http.get(self.base+'/download/'+self.key,timeout=20)
        r.raise_for_status()
        Path(path).write_bytes(r.content)

if __name__=='__main__':
    app=QApplication([])
    win=Dashboard()
    def error(kind,e,tb):
        QMessageBox.warning(win,'Delivery Lab',str(e)[:250])
    sys.excepthook=error
    win.show()
    sys.exit(app.exec())
''', encoding='utf-8')

# generate.py
(root / 'generate.py').write_text(r'''"""Generate reproducible shop deliveries. No real customers are used."""
import argparse
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

def generate(n, path):
    rng = np.random.default_rng(4313)
    writer = None
    for start in range(0, n, 100000):
        ids = np.arange(start, min(start+100000, n))
        size = len(ids)
        zone = rng.choice(['East','West','North','South','Central'], size)
        month = rng.integers(1,13,size)
        km = np.round(rng.uniform(.2,15,size),2)
        items = rng.integers(1,13,size)
        busy = rng.integers(0,2,size)
        minutes = np.round(7 + 2.6*km + .8*items + 6*busy + rng.normal(0,3,size),1)
        minutes = np.maximum(minutes, 2)
        data = pa.table(dict(order_id=ids, zone=zone, month=month,
             km=pa.array(km, mask=(ids%500==0)), items=items, busy=busy, minutes=minutes))
        if writer is None:
            writer = pq.ParquetWriter(path,data.schema,compression='snappy')
            duplicate = data.slice(1,min(1000,n//100))
        writer.write_table(data)
    writer.write_table(duplicate)
    writer.close()

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--rows', type=int, default=3000000)
    parser.add_argument('--out', default='orders.parquet')
    args=parser.parse_args()
    generate(args.rows,args.out)
''', encoding='utf-8')

# benchmark.py
(root / 'benchmark.py').write_text(r'''import sys, time, json, csv, statistics, os
from pathlib import Path
from engine import session, executors, wait_workers, prepare, zones, months

out=Path("evidence")
out.mkdir(exist_ok=True)

def test(n):
    source=os.getenv('BENCH_URI',Path('orders.parquet').resolve().as_uri())
    spark=session(n)
    try:
        wait_workers(spark,n)
        df=prepare(spark.read.parquet(source),True,True).repartition(32).cache()
        count=df.count()
        assert count==2994000
        tasks={'zone':zones,'month':months}
        for fn in tasks.values():
            fn(df).collect()
        results=[]
        for run in range(1,4):
            for name, fn in tasks.items():
                spark.sparkContext.setJobGroup(f"{name}-{run}",f"{name} / trial {run}")
                start=time.perf_counter()
                rows=fn(df).collect()
                seconds=time.perf_counter()-start
                assert len(executors(spark))==n and sum(r.orders for r in rows)==count
                results.append([name,n,run,round(seconds,6)])
                print(results[-1],flush=True)
        info={'app':spark.sparkContext.applicationId,'rows':count,'trials':results,
              'executors':[{k:e[k] for k in ['id','totalCores','completedTasks','failedTasks']} for e in executors(spark)]}
        (out/f'run_{n}.json').write_text(json.dumps(info,indent=2))
    finally:
        spark.stop()

def summary():
    trials=[]
    for n in [1,2,4,8]:
        trials+=json.loads((out/f'run_{n}.json').read_text())['trials']
    with open(out/'timings.csv','w',newline='') as f:
        w=csv.writer(f)
        w.writerow(['task','workers','trial_1','trial_2','trial_3','mean_s','speedup','efficiency_pct'])
        for task in ['zone','month']:
            for n in [1,2,4,8]:
                seconds=[t for a,b,c,t in trials if a==task and b==n]
                mean=statistics.mean(seconds)
                if n==1: baseline=mean
                w.writerow([task,n,*seconds,round(mean,6),round(baseline/mean,4),round(100*baseline/mean/n,2)])

if __name__=='__main__':
    if len(sys.argv)==2: test(int(sys.argv[1]))
    else: summary()
''', encoding='utf-8')

# plot.py
(root / 'plot.py').write_text(r'''import csv
import matplotlib.pyplot as plt
import numpy as np

with open('evidence/timings.csv') as f:
    data=list(csv.DictReader(f))
x=np.arange(4)
fig,ax=plt.subplots(figsize=(8,3.3),layout='constrained')
for key,label,off,color in [('zone','By zone',-.17,'#203D5A'),('month','By month',.17,'#148678')]:
    seconds=[float(r['mean_s']) for r in data if r['task']==key]
    bars=ax.bar(x+off,seconds,.32,label=label,color=color)
    ax.bar_label(bars,fmt='%.2f',padding=3,fontsize=11)
ax.set_xticks(x,['1','2','4','8'])
ax.set_ylim(0,4.2)
ax.set_xlabel('Active Spark workers')
ax.set_ylabel('Mean time (seconds)')
ax.spines[['right','top']].set_visible(False)
ax.legend(frameon=False,ncols=2)
fig.savefig('evidence/timing.png',dpi=200)
''', encoding='utf-8')

# verify.py
(root / 'verify.py').write_text(r'''"""Check the reported figures using the files saved during execution."""
import csv,json,statistics,zipfile
from pathlib import Path
from math import isclose
e=Path('evidence')
table=list(csv.DictReader((e/'timings.csv').open()))
assert len(table)==8
for task in ['zone','month']:
    for n in (1,2,4,8):
        run=json.loads((e/f'run_{n}.json').read_text())
        assert len(run['executors'])==n and run['rows']==2994000
        assert all(x['totalCores']==1 and x['completedTasks']>0 for x in run['executors'])
        times=[t for name,num,i,t in run['trials'] if name==task and num==n]
        assert len(times)==3 and min(times)>0
        mean=statistics.mean(times)
        if n==1: base=mean
        r=next(r for r in table if r['task']==task and int(r['workers'])==n)
        assert [float(r[f'trial_{i}']) for i in (1,2,3)]==times
        assert isclose(mean,float(r['mean_s']),abs_tol=1e-6)
        assert isclose(base/mean,float(r['speedup']),abs_tol=.0001)
        assert isclose(100*base/mean/n,float(r['efficiency_pct']),abs_tol=.01)
with zipfile.ZipFile(e/'results.zip') as z:
    assert z.testzip() is None
    def read(name):return json.loads(z.read(name+'.json'))
    assert read('job')['status']=='Completed'
    assert read('original')['rows']==3001000
    assert read('original')['stats'][3]['missing']==6002
    clean=read('prepared')
    assert clean['rows']==2994000 and clean['columns']==7
    assert all(r['missing']==0 for r in clean['stats'])
    assert clean['stats'][0]['distinct']==clean['rows']
    for name,k in [('K-Means',3),('By month',12),('By zone',5)]:
        rows=read(name.replace(' ','_'))[name]
        assert len(rows)==k and sum(r['orders'] for r in rows)==clean['rows']
    assert 2.9<read('Regression')['Regression'][0]['rmse']<3.1
    assert len(read('Regression')['Predictions'])==8
print('Verified 24 timings, 8 means, all speedups and efficiencies, profiles and four task outputs.')
''', encoding='utf-8')

# templates/index.html
(root / 'templates/index.html').write_text(r'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Delivery Lab</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
{% if current and current.status in ['Running','Queued'] %}<meta http-equiv="refresh" content="3">{% endif %}
<style>
body{max-width:1050px;margin:24px auto;background:#f1f5f9;color:#16314a;font:16px/1.5 system-ui;padding:0 15px}
main,section{background:white;border-radius:10px;margin:16px 0;padding:22px;overflow:auto}a{color:#08695e}button,.btn{color:white;background:#08695e;padding:10px 18px;border:0;border-radius:6px;text-decoration:none;font:inherit}
label{display:block;margin:10px 0}h1,h2,h3{margin:6px 0 14px}h3{color:#08695e}table{border-collapse:collapse;width:100%}td,th{padding:7px;text-align:left}th{background:#e4edf5}tr:nth-child(even){background:#f6f8fb}small{color:#506980}input{accent-color:#08695e}summary{cursor:pointer}input[type=file]{max-width:100%}
</style></head><body>
{% macro grid(rows) %}{% if rows %}<table><thead><tr>{% for k in rows[0] %}<th>{{ k|replace('_',' ') }}</th>{% endfor %}</tr></thead>
<tbody>{% for r in rows %}<tr>{% for x in r.values() %}<td>{{ x if x is not none else '—' }}</td>{% endfor %}</tr>{% endfor %}</tbody></table>{% endif %}{% endmacro %}
<h1>Delivery Lab <small> / PySpark</small></h1>
<a href="/">New job</a> &nbsp; <a href="#history">Job history</a>
{% if not current %}
<main><h2>New analysis</h2>
<form action="/jobs" method="post" enctype="multipart/form-data">
<p>Upload a flat CSV with headers, JSON Lines or Parquet file. Limit 256 MB.</p>
<input required type="file" name="file" accept=".csv,.json,.parquet">
<h3>Prepare data</h3>
<label><input type="checkbox" checked name="missing"> Drop rows with missing values</label>
<label><input type="checkbox" checked name="duplicates"> Remove duplicate rows</label>
<h3>Analyze data</h3><small>Required columns are listed below. Uncheck all tasks to get a data profile only.</small>
{% for t,cols in tasks.items() %}<label><input type="checkbox" name="task" value="{{t}}" checked> {{t}} &nbsp; <small>{{cols|join(', ')}}</small></label>{% endfor %}
<button>Submit job</button></form></main>
{% else %}
<section><h2>{{current.file}} / {{current.status}}</h2>
<p>{{current.step}} &nbsp; · &nbsp; {{current.storage}} &nbsp; · &nbsp; {{current.size}} bytes</p>
<p>{{current.tasks|join(', ') or 'Profile only'}} &nbsp; · &nbsp; Drop missing rows {{current.missing}} &nbsp; · &nbsp; Deduplicate {{current.duplicates}}</p>
<small>UTC &nbsp; Start {{current.started or '—'}} &nbsp; Finish {{current.finished or '—'}} &nbsp; {{current.application}}</small>
{% if current.error %}<p role="alert">{{current.error}}</p>{% endif %}
{% if current.status in ['Completed','Failed'] %}<p><a class="btn" href="/download/{{current.id}}">Download ZIP</a></p>
{% else %}<p>Updates every three seconds.</p>{% endif %}</section>
{% for name in ['original','prepared'] %}{% if name in current %}{% set p=current[name] %}
<section><h3>{{name|title}} data</h3><p>{{p.rows}} rows / {{p.columns}} columns</p>{{grid(p.stats)}}<details><summary>Preview rows</summary>{{grid(p.preview)}}</details></section>
{% endif %}{% endfor %}
{% for name,rows in current.results.items() %}<section><h3>{{name}}</h3>{{grid(rows)}}</section>{% endfor %}
{% endif %}
<section id="history"><h2>Job history</h2><table><tr><th>File</th><th>Status</th><th>Step</th><th>Start UTC</th><th>Finish UTC</th></tr>
{% for j in jobs %}<tr><td><a href="/?job={{j.id}}">{{j.file}}</a></td><td>{{j.status}}</td><td>{{j.step}}</td><td>{{j.started or '—'}}</td><td>{{j.finished or '—'}}</td></tr>{% endfor %}</table></section>
</body></html>
''', encoding='utf-8')

# requirements.txt
(root / 'requirements.txt').write_text(r'''Flask==3.1.3
waitress==3.0.2
pyspark==4.0.2
numpy==2.3.5
scipy>=1.14,<2
pyarrow==25.0.1
boto3==1.45.8
''', encoding='utf-8')

# desktop.txt
(root / 'desktop.txt').write_text(r'''PySide6-Essentials==6.12.1
requests==2.34.2
''', encoding='utf-8')

# cluster.sh
(root / 'cluster.sh').write_text(r'''#!/bin/bash
# Single host, separate Spark standalone worker processes.
set -eu
cd "$(dirname "$0")"
export SPARK_HOME=$(python -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')
export SPARK_LOCAL_IP=127.0.0.1 SPARK_DAEMON_MEMORY=180m
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=2 -Xss512k -XX:+UseSerialGC"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
mkdir -p runtime
start() {
  name=$1
  shift
  "$SPARK_HOME/bin/spark-class" "$@" >"runtime/$name.log" 2>&1 &
  echo $! >>runtime/pids
}
: >runtime/pids
trap 'kill $(cat runtime/pids) 2>/dev/null || true; rm -f runtime/pids' EXIT
start master org.apache.spark.deploy.master.Master -h 127.0.0.1 -p 7077 --webui-port 8080
sleep 4
for i in $(seq 1 "${1:-2}"); do
  start worker$i org.apache.spark.deploy.worker.Worker -h 127.0.0.1 -p $((7100+i)) --webui-port $((8080+i)) -c 1 -m 640m -d "$PWD/runtime/w$i" spark://127.0.0.1:7077
done
wait
''', encoding='utf-8')

# start.sh
(root / 'start.sh').write_text(r'''#!/bin/bash
set -eu
cd "$(dirname "$0")"
export WORKERS=${WORKERS:-2}
export OPENBLAS_NUM_THREADS=1
export OMP_NUM_THREADS=1
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=4 -XX:+UseSerialGC"
if [[ "${HOST:-127.0.0.1}" == "0.0.0.0" && -z "${APP_PASSWORD:-}" ]]; then
  echo 'Set APP_PASSWORD before using a network listener.' >&2
  exit 1
fi
bash cluster.sh "$WORKERS" &
cluster=$!
trap 'kill "$cluster" 2>/dev/null || true' EXIT
python - <<'PY'
import os,json,time,urllib.request
for i in range(90):
    try:
        with urllib.request.urlopen('http://127.0.0.1:8080/json/',timeout=2) as f:
            if json.load(f)['aliveworkers']>=int(os.environ['WORKERS']):break
    except OSError:pass
    time.sleep(1)
else:raise SystemExit('Check runtime/master.log and worker logs.')
PY
python app.py
''', encoding='utf-8')

# Dockerfile
(root / 'Dockerfile').write_text(r'''FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless bash procps tini && rm -rf /var/lib/apt/lists/*
WORKDIR /service
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd -m student
COPY app.py engine.py cluster.sh start.sh ./
COPY templates ./templates
RUN mkdir /service/data /service/runtime && chown -R student:student /service
USER student
ENV HOST=0.0.0.0 PORT=8000
EXPOSE 8000
ENTRYPOINT ["/usr/bin/tini","-g","--","bash","start.sh"]
''', encoding='utf-8')

# compose.yaml
(root / 'compose.yaml').write_text(r'''services:
  app:
    build: .
    ports:
      - "127.0.0.1:8000:8000"
    environment:
      APP_PASSWORD: ${APP_PASSWORD:?Set the application password}
      WORKERS: ${WORKERS:-2}
      S3_BUCKET: ${S3_BUCKET:-}
      AWS_DEFAULT_REGION: ${AWS_DEFAULT_REGION:-us-east-1}
      AWS_REGION: ${AWS_DEFAULT_REGION:-us-east-1}
    volumes:
      - delivery-data:/service/data
    restart: unless-stopped
volumes:
  delivery-data:
''', encoding='utf-8')

# .dockerignore
(root / '.dockerignore').write_text(r'''.env
.venv/
__pycache__/
runtime/
data/
spark-warehouse/
artifacts/
orders.parquet
*.log
''', encoding='utf-8')

# .gitignore
(root / '.gitignore').write_text(r'''.env
.venv/
__pycache__/
runtime/
data/
spark-warehouse/
artifacts/
orders.parquet
*.log
''', encoding='utf-8')

# README.md
(root / 'README.md').write_text(r'''# Delivery Lab

This is a small class project for SICT 4313. A Flask service accepts uploads and sends work to Spark Standalone. The website and optional desktop client share the same job history. All sample orders are generated. No customer data is included.

## Quick start on Linux

Use Python 3.12 and Java 17 or 21. Allow about 6 GB of available memory for two workers. If using Windows, run the server in WSL2 or use the Docker option. In the project folder run

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
bash start.sh
```

Open http://127.0.0.1:8000 on the same computer. Choose demo.parquet, leave all six boxes checked and submit. The first job takes longer because the driver starts then. Open the results or an old job and choose Download ZIP. Use Ctrl+C to stop. The data folder keeps old runs. Use only one service process per folder.

For the desktop client, run these in a second terminal with a graphical session. If the service is remote, set SERVICE_URL to its HTTPS address and set APP_PASSWORD to the service password before starting the client.

```bash
source .venv/bin/activate
python -m pip install -r desktop.txt
python client.py
```

## File format

Choose CSV with a header, JSON Lines (.json, one object per line), or a single Parquet file. Use 1 to 40 flat columns, simple unique names and a request under 256 MB. Use the two cleaning boxes to drop incomplete rows or exact duplicates. The tasks below use the delivery schema. Uncheck all analyses to profile another dataset. Group summaries show up to 100 groups.

| Task | Required fields | Output |
|---|---|---|
| Regression | km, items, busy, minutes | Coefficients, test error, eight predictions |
| K-Means | km, items | Three groups, counts and means |
| By zone | zone, minutes | Order count, mean time and estimated 90th percentile |
| By month | month, minutes | Order count, mean time and percent above 40 minutes |

All fields except zone must be numeric for these tasks. The example uses months 1 to 12 and busy values 0 or 1. The optional order_id identifies each order. The model steps exclude missing feature values. Small inputs may have too few rows for a test split or three different groups.

## Repeat the measurements

The full dataset is orders.parquet. Recreate it using the command below. The small demo has a different size and is for a quick check only. Stop the web service before running this experiment. Use a machine with at least eight logical CPUs and preferably 16 GB RAM. The Spark master and eight single-core worker processes run on that host. The script caps the active executors at 1, 2, 4 and 8. Each new Spark application warms up both tasks and measures three runs per task after cleaning and caching. Times vary by machine. Back up evidence first if you want to keep the original logs.

```bash
python generate.py
bash cluster.sh 8
```

In a second terminal, wait until the master at http://127.0.0.1:8080 shows eight workers. Then run

```bash
source .venv/bin/activate
export JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=3 -XX:+UseSerialGC"
export OPENBLAS_NUM_THREADS=1
for n in 1 2 4 8; do python benchmark.py "$n" || exit 1; done
python benchmark.py
python -m pip install matplotlib
python plot.py
python verify.py
```

The evidence folder contains raw trial logs, timings.csv, a time chart, a monitor snapshot and the actual downloaded results.zip. The verification script checks these files. The benchmark includes query construction and collection. It excludes the upload, initial read, preparation, cache fill, warm-up and output writes. Model results may vary a little with the input partition order.

## AWS deployment plan

The test run used the workspace volume. These AWS steps need a real account, a private bucket, a Linux EC2 host, a role for that host and a domain or access through a private network. AWS charges may apply. Do not put access keys, the report or student IDs in a public repository.

1. Install Docker with Compose on the host. Copy this folder there. Keep Spark ports private. Attach a role that can list the selected bucket and read and write objects under delivery/. Give the container access to role credentials through the approved instance configuration. The host needs access to the Python packages, Docker base image and Maven for hadoop-aws 3.4.1. For an initial test, start with two workers.
2. Set S3_BUCKET to the bucket name without a path and AWS_DEFAULT_REGION to the bucket region. Provide APP_PASSWORD privately. Run the following in Bash.

```bash
read -rsp "Service password " APP_PASSWORD
export APP_PASSWORD
export WORKERS=2
docker compose up -d --build
docker compose logs -f app
```

3. The compose service listens on the host loopback interface. Route an HTTPS reverse proxy to 127.0.0.1:8000, allow large uploads and keep access restricted to the class. Sign in with student and the chosen password. This is one shared class account. Every user can see all jobs. Use only non-sensitive test data.
4. Submit demo.parquet. Confirm that the storage label is Amazon S3, the monitor has active executors, and the bucket contains delivery/JOB_ID/input/demo.parquet, both profiles, the task files and job.json. Spark reads the S3A URI. The named volume keeps a second copy and the job history. Download and check the ZIP. For a cloud benchmark, upload orders.parquet and set BENCH_URI to its s3a:// path with S3_BUCKET enabled in the benchmark environment.
5. Record the real URL and a screenshot of the running platform. Share the repository and video with the instructor and test all links from a separate account before submission. Stop unused infrastructure and review storage after the demo.

## Files

- app.py handles file checks, history, background jobs, storage and downloads.
- engine.py contains Spark operations. The driver uses 32 shuffle partitions and disables adaptive execution for comparable runs.
- templates/index.html is the website. client.py is the optional desktop dashboard with live Spark monitoring.
- cluster.sh and start.sh launch the Spark processes and the web server. Spark ports are bound to loopback for this single-host setup.
- generate.py builds the synthetic data with seed 4313. benchmark.py and plot.py reproduce the comparison.
''', encoding='utf-8')

# evidence/monitor.json
(root / 'evidence/monitor.json').write_text(r'''{"application": "app-20261225181515-0000", "executors": [{"activeTasks": 1, "addTime": "2026-12-25T16:15:21.090GMT", "attributes": {}, "blacklistedInStages": [], "completedTasks": 39, "diskUsed": 0, "excludedInStages": [], "executorLogs": {"stderr": "http://127.0.0.1:8081/logPage/?appId=app-20261225181515-0000&executorId=3&logType=stderr", "stdout": "http://127.0.0.1:8081/logPage/?appId=app-20261225181515-0000&executorId=3&logType=stdout"}, "failedTasks": 0, "hostPort": "127.0.0.1:40379", "id": "3", "isActive": true, "isBlacklisted": false, "isExcluded": false, "maxMemory": 176160768, "maxTasks": 1, "memoryMetrics": {"totalOffHeapStorageMemory": 0, "totalOnHeapStorageMemory": 176160768, "usedOffHeapStorageMemory": 0, "usedOnHeapStorageMemory": 31087638}, "memoryUsed": 31087638, "peakMemoryMetrics": {"ConcurrentGCCount": 0, "ConcurrentGCTime": 0, "DirectPoolMemory": 1367410, "JVMHeapMemory": 403600728, "JVMOffHeapMemory": 160256712, "MajorGCCount": 5, "MajorGCTime": 371, "MappedPoolMemory": 0, "MinorGCCount": 74, "MinorGCTime": 870, "OffHeapExecutionMemory": 0, "OffHeapStorageMemory": 0, "OffHeapUnifiedMemory": 0, "OnHeapExecutionMemory": 134217728, "OnHeapStorageMemory": 31302378, "OnHeapUnifiedMemory": 154647837, "ProcessTreeJVMRSSMemory": 0, "ProcessTreeJVMVMemory": 0, "ProcessTreeOtherRSSMemory": 0, "ProcessTreeOtherVMemory": 0, "ProcessTreePythonRSSMemory": 0, "ProcessTreePythonVMemory": 0, "TotalGCTime": 1241}, "rddBlocks": 9, "resourceProfileId": 0, "resources": {}, "totalCores": 1, "totalDuration": 50590, "totalGCTime": 1037, "totalInputBytes": 32112134, "totalShuffleRead": 48795864, "totalShuffleWrite": 38301999, "totalTasks": 40}, {"activeTasks": 2, "addTime": "2026-12-25T16:15:20.956GMT", "attributes": {}, "blacklistedInStages": [], "completedTasks": 42, "diskUsed": 0, "excludedInStages": [], "executorLogs": {"stderr": "http://127.0.0.1:8082/logPage/?appId=app-20261225181515-0000&executorId=2&logType=stderr", "stdout": "http://127.0.0.1:8082/logPage/?appId=app-20261225181515-0000&executorId=2&logType=stdout"}, "failedTasks": 0, "hostPort": "127.0.0.1:42689", "id": "2", "isActive": true, "isBlacklisted": false, "isExcluded": false, "maxMemory": 176160768, "maxTasks": 1, "memoryMetrics": {"totalOffHeapStorageMemory": 0, "totalOnHeapStorageMemory": 176160768, "usedOffHeapStorageMemory": 0, "usedOnHeapStorageMemory": 42068832}, "memoryUsed": 42068832, "peakMemoryMetrics": {"ConcurrentGCCount": 0, "ConcurrentGCTime": 0, "DirectPoolMemory": 1311014, "JVMHeapMemory": 354555912, "JVMOffHeapMemory": 128605864, "MajorGCCount": 5, "MajorGCTime": 417, "MappedPoolMemory": 0, "MinorGCCount": 98, "MinorGCTime": 838, "OffHeapExecutionMemory": 0, "OffHeapStorageMemory": 0, "OffHeapUnifiedMemory": 0, "OnHeapExecutionMemory": 150994944, "OnHeapStorageMemory": 42329090, "OnHeapUnifiedMemory": 176160768, "ProcessTreeJVMRSSMemory": 0, "ProcessTreeJVMVMemory": 0, "ProcessTreeOtherRSSMemory": 0, "ProcessTreeOtherVMemory": 0, "ProcessTreePythonRSSMemory": 0, "ProcessTreePythonVMemory": 0, "TotalGCTime": 1255}, "rddBlocks": 9, "resourceProfileId": 0, "resources": {}, "totalCores": 1, "totalDuration": 62695, "totalGCTime": 1113, "totalInputBytes": 45515557, "totalShuffleRead": 53686098, "totalShuffleWrite": 57998200, "totalTasks": 44}, {"activeTasks": 2, "addTime": "2026-12-25T16:15:21.262GMT", "attributes": {}, "blacklistedInStages": [], "completedTasks": 37, "diskUsed": 0, "excludedInStages": [], "executorLogs": {"stderr": "http://127.0.0.1:8083/logPage/?appId=app-20261225181515-0000&executorId=1&logType=stderr", "stdout": "http://127.0.0.1:8083/logPage/?appId=app-20261225181515-0000&executorId=1&logType=stdout"}, "failedTasks": 0, "hostPort": "127.0.0.1:34135", "id": "1", "isActive": true, "isBlacklisted": false, "isExcluded": false, "maxMemory": 176160768, "maxTasks": 1, "memoryMetrics": {"totalOffHeapStorageMemory": 0, "totalOnHeapStorageMemory": 176160768, "usedOffHeapStorageMemory": 0, "usedOnHeapStorageMemory": 42033358}, "memoryUsed": 42033358, "peakMemoryMetrics": {"ConcurrentGCCount": 0, "ConcurrentGCTime": 0, "DirectPoolMemory": 1311177, "JVMHeapMemory": 394489600, "JVMOffHeapMemory": 130711896, "MajorGCCount": 5, "MajorGCTime": 331, "MappedPoolMemory": 0, "MinorGCCount": 98, "MinorGCTime": 993, "OffHeapExecutionMemory": 0, "OffHeapStorageMemory": 0, "OffHeapUnifiedMemory": 0, "OnHeapExecutionMemory": 155719746, "OnHeapStorageMemory": 42329050, "OnHeapUnifiedMemory": 176160768, "ProcessTreeJVMRSSMemory": 0, "ProcessTreeJVMVMemory": 0, "ProcessTreeOtherRSSMemory": 0, "ProcessTreeOtherVMemory": 0, "ProcessTreePythonRSSMemory": 0, "ProcessTreePythonVMemory": 0, "TotalGCTime": 1324}, "rddBlocks": 9, "resourceProfileId": 0, "resources": {}, "totalCores": 1, "totalDuration": 62795, "totalGCTime": 1075, "totalInputBytes": 57232445, "totalShuffleRead": 52341230, "totalShuffleWrite": 58207062, "totalTasks": 39}, {"activeTasks": 2, "addTime": "2026-12-25T16:15:20.498GMT", "attributes": {}, "blacklistedInStages": [], "completedTasks": 42, "diskUsed": 0, "excludedInStages": [], "executorLogs": {"stderr": "http://127.0.0.1:8084/logPage/?appId=app-20261225181515-0000&executorId=0&logType=stderr", "stdout": "http://127.0.0.1:8084/logPage/?appId=app-20261225181515-0000&executorId=0&logType=stdout"}, "failedTasks": 0, "hostPort": "127.0.0.1:41973", "id": "0", "isActive": true, "isBlacklisted": false, "isExcluded": false, "maxMemory": 176160768, "maxTasks": 1, "memoryMetrics": {"totalOffHeapStorageMemory": 0, "totalOnHeapStorageMemory": 176160768, "usedOffHeapStorageMemory": 0, "usedOnHeapStorageMemory": 39858886}, "memoryUsed": 39858886, "peakMemoryMetrics": {"ConcurrentGCCount": 0, "ConcurrentGCTime": 0, "DirectPoolMemory": 1337027, "JVMHeapMemory": 341258824, "JVMOffHeapMemory": 151374672, "MajorGCCount": 5, "MajorGCTime": 337, "MappedPoolMemory": 0, "MinorGCCount": 92, "MinorGCTime": 804, "OffHeapExecutionMemory": 0, "OffHeapStorageMemory": 0, "OffHeapUnifiedMemory": 0, "OnHeapExecutionMemory": 149638139, "OnHeapStorageMemory": 40143725, "OnHeapUnifiedMemory": 176160768, "ProcessTreeJVMRSSMemory": 0, "ProcessTreeJVMVMemory": 0, "ProcessTreeOtherRSSMemory": 0, "ProcessTreeOtherVMemory": 0, "ProcessTreePythonRSSMemory": 0, "ProcessTreePythonVMemory": 0, "TotalGCTime": 1141}, "rddBlocks": 9, "resourceProfileId": 0, "resources": {}, "totalCores": 1, "totalDuration": 60031, "totalGCTime": 985, "totalInputBytes": 36828507, "totalShuffleRead": 56867976, "totalShuffleWrite": 57193856, "totalTasks": 44}], "jobs": [{"description": "Regression", "jobId": 5, "numCompletedTasks": 21, "numFailedTasks": 0, "numTasks": 73, "status": "RUNNING"}, {"description": "Preparing data", "jobId": 4, "numCompletedTasks": 1, "numFailedTasks": 0, "numTasks": 37, "status": "SUCCEEDED"}, {"description": "Preparing data", "jobId": 3, "numCompletedTasks": 101, "numFailedTasks": 0, "numTasks": 101, "status": "SUCCEEDED"}, {"description": "Checking columns", "jobId": 2, "numCompletedTasks": 1, "numFailedTasks": 0, "numTasks": 1, "status": "SUCCEEDED"}, {"description": "Checking columns", "jobId": 1, "numCompletedTasks": 37, "numFailedTasks": 0, "numTasks": 37, "status": "SUCCEEDED"}, {"description": "Reading dataset", "jobId": 0, "numCompletedTasks": 1, "numFailedTasks": 0, "numTasks": 1, "status": "SUCCEEDED"}], "master": "spark://127.0.0.1:7077"}''', encoding='utf-8')

# evidence/run_1.json
(root / 'evidence/run_1.json').write_text(r'''{
  "app": "app-20261225180824-0000",
  "rows": 2994000,
  "trials": [
    [
      "zone",
      1,
      1,
      3.290445
    ],
    [
      "month",
      1,
      1,
      1.974237
    ],
    [
      "zone",
      1,
      2,
      3.547803
    ],
    [
      "month",
      1,
      2,
      1.567627
    ],
    [
      "zone",
      1,
      3,
      4.244894
    ],
    [
      "month",
      1,
      3,
      1.451613
    ]
  ],
  "executors": [
    {
      "id": "0",
      "totalCores": 1,
      "completedTasks": 904,
      "failedTasks": 0
    }
  ]
}''', encoding='utf-8')

# evidence/run_2.json
(root / 'evidence/run_2.json').write_text(r'''{
  "app": "app-20261225180931-0001",
  "rows": 2994000,
  "trials": [
    [
      "zone",
      2,
      1,
      2.797973
    ],
    [
      "month",
      2,
      1,
      1.895084
    ],
    [
      "zone",
      2,
      2,
      2.674403
    ],
    [
      "month",
      2,
      2,
      1.546742
    ],
    [
      "zone",
      2,
      3,
      3.432503
    ],
    [
      "month",
      2,
      3,
      1.495099
    ]
  ],
  "executors": [
    {
      "id": "1",
      "totalCores": 1,
      "completedTasks": 428,
      "failedTasks": 0
    },
    {
      "id": "0",
      "totalCores": 1,
      "completedTasks": 476,
      "failedTasks": 0
    }
  ]
}''', encoding='utf-8')

# evidence/run_4.json
(root / 'evidence/run_4.json').write_text(r'''{
  "app": "app-20261225181027-0002",
  "rows": 2994000,
  "trials": [
    [
      "zone",
      4,
      1,
      2.141049
    ],
    [
      "month",
      4,
      1,
      1.337734
    ],
    [
      "zone",
      4,
      2,
      1.372684
    ],
    [
      "month",
      4,
      2,
      0.960151
    ],
    [
      "zone",
      4,
      3,
      1.390766
    ],
    [
      "month",
      4,
      3,
      0.914335
    ]
  ],
  "executors": [
    {
      "id": "3",
      "totalCores": 1,
      "completedTasks": 213,
      "failedTasks": 0
    },
    {
      "id": "2",
      "totalCores": 1,
      "completedTasks": 234,
      "failedTasks": 0
    },
    {
      "id": "1",
      "totalCores": 1,
      "completedTasks": 233,
      "failedTasks": 0
    },
    {
      "id": "0",
      "totalCores": 1,
      "completedTasks": 226,
      "failedTasks": 0
    }
  ]
}''', encoding='utf-8')

# evidence/run_8.json
(root / 'evidence/run_8.json').write_text(r'''{
  "app": "app-20261225181112-0003",
  "rows": 2994000,
  "trials": [
    [
      "zone",
      8,
      1,
      3.233971
    ],
    [
      "month",
      8,
      1,
      1.827692
    ],
    [
      "zone",
      8,
      2,
      2.038852
    ],
    [
      "month",
      8,
      2,
      1.194415
    ],
    [
      "zone",
      8,
      3,
      2.671141
    ],
    [
      "month",
      8,
      3,
      1.589909
    ]
  ],
  "executors": [
    {
      "id": "7",
      "totalCores": 1,
      "completedTasks": 100,
      "failedTasks": 0
    },
    {
      "id": "6",
      "totalCores": 1,
      "completedTasks": 110,
      "failedTasks": 0
    },
    {
      "id": "5",
      "totalCores": 1,
      "completedTasks": 118,
      "failedTasks": 0
    },
    {
      "id": "4",
      "totalCores": 1,
      "completedTasks": 120,
      "failedTasks": 0
    },
    {
      "id": "3",
      "totalCores": 1,
      "completedTasks": 100,
      "failedTasks": 0
    },
    {
      "id": "2",
      "totalCores": 1,
      "completedTasks": 141,
      "failedTasks": 0
    },
    {
      "id": "1",
      "totalCores": 1,
      "completedTasks": 95,
      "failedTasks": 0
    },
    {
      "id": "0",
      "totalCores": 1,
      "completedTasks": 126,
      "failedTasks": 0
    }
  ]
}''', encoding='utf-8')

# evidence/timings.csv
(root / 'evidence/timings.csv').write_text(r'''task,workers,trial_1,trial_2,trial_3,mean_s,speedup,efficiency_pct
zone,1,3.290445,3.547803,4.244894,3.694381,1.0,100.0
zone,2,2.797973,2.674403,3.432503,2.968293,1.2446,62.23
zone,4,2.141049,1.372684,1.390766,1.634833,2.2598,56.49
zone,8,3.233971,2.038852,2.671141,2.647988,1.3952,17.44
month,1,1.974237,1.567627,1.451613,1.664492,1.0,100.0
month,2,1.895084,1.546742,1.495099,1.645642,1.0115,50.57
month,4,1.337734,0.960151,0.914335,1.07074,1.5545,38.86
month,8,1.827692,1.194415,1.589909,1.537339,1.0827,13.53
''', encoding='utf-8')

with zipfile.ZipFile(root / 'evidence/results.zip', 'w', zipfile.ZIP_DEFLATED) as results:
    results.writestr('By_zone.json', r'''{
  "By zone": [
    {
      "zone": "Central",
      "orders": 598559,
      "mean_min": 34.95,
      "p90_min": 51.2
    },
    {
      "zone": "East",
      "orders": 598125,
      "mean_min": 34.94,
      "p90_min": 51.1
    },
    {
      "zone": "North",
      "orders": 600396,
      "mean_min": 34.96,
      "p90_min": 51.2
    },
    {
      "zone": "South",
      "orders": 598691,
      "mean_min": 34.97,
      "p90_min": 51.2
    },
    {
      "zone": "West",
      "orders": 598229,
      "mean_min": 34.94,
      "p90_min": 51.2
    }
  ]
}''')
    results.writestr('original.json', r'''{
  "rows": 3001000,
  "columns": 7,
  "stats": [
    {
      "column": "order_id",
      "type": "bigint",
      "missing": 0,
      "distinct": 3000000,
      "minimum": 0,
      "maximum": 2999999,
      "mean": 1499499.834
    },
    {
      "column": "zone",
      "type": "string",
      "missing": 0,
      "distinct": 5,
      "minimum": "Central",
      "maximum": "West",
      "mean": null
    },
    {
      "column": "month",
      "type": "bigint",
      "missing": 0,
      "distinct": 12,
      "minimum": 1,
      "maximum": 12,
      "mean": 6.499
    },
    {
      "column": "km",
      "type": "double",
      "missing": 6002,
      "distinct": 1481,
      "minimum": 0.2,
      "maximum": 15.0,
      "mean": 7.596
    },
    {
      "column": "items",
      "type": "bigint",
      "missing": 0,
      "distinct": 12,
      "minimum": 1,
      "maximum": 12,
      "mean": 6.501
    },
    {
      "column": "busy",
      "type": "bigint",
      "missing": 0,
      "distinct": 2,
      "minimum": 0,
      "maximum": 1,
      "mean": 0.5
    },
    {
      "column": "minutes",
      "type": "double",
      "missing": 0,
      "distinct": 691,
      "minimum": 2.0,
      "maximum": 73.6,
      "mean": 34.953
    }
  ],
  "preview": [
    {
      "order_id": 0,
      "zone": "North",
      "month": 7,
      "km": null,
      "items": 6,
      "busy": 1,
      "minutes": 39.6
    },
    {
      "order_id": 1,
      "zone": "South",
      "month": 7,
      "km": 14.72,
      "items": 6,
      "busy": 0,
      "minutes": 49.1
    },
    {
      "order_id": 2,
      "zone": "North",
      "month": 3,
      "km": 7.81,
      "items": 11,
      "busy": 0,
      "minutes": 33.1
    },
    {
      "order_id": 3,
      "zone": "East",
      "month": 6,
      "km": 5.54,
      "items": 10,
      "busy": 0,
      "minutes": 34.7
    },
    {
      "order_id": 4,
      "zone": "West",
      "month": 5,
      "km": 0.22,
      "items": 4,
      "busy": 1,
      "minutes": 14.5
    },
    {
      "order_id": 5,
      "zone": "West",
      "month": 6,
      "km": 11.48,
      "items": 8,
      "busy": 1,
      "minutes": 48.2
    }
  ]
}''')
    results.writestr('By_month.json', r'''{
  "By month": [
    {
      "month": 1,
      "orders": 249874,
      "mean_min": 34.96,
      "over_40_pct": 36.69
    },
    {
      "month": 2,
      "orders": 249152,
      "mean_min": 34.92,
      "over_40_pct": 36.66
    },
    {
      "month": 3,
      "orders": 249807,
      "mean_min": 34.93,
      "over_40_pct": 36.7
    },
    {
      "month": 4,
      "orders": 249133,
      "mean_min": 34.97,
      "over_40_pct": 36.78
    },
    {
      "month": 5,
      "orders": 249852,
      "mean_min": 34.96,
      "over_40_pct": 36.71
    },
    {
      "month": 6,
      "orders": 249000,
      "mean_min": 34.96,
      "over_40_pct": 36.81
    },
    {
      "month": 7,
      "orders": 249923,
      "mean_min": 34.93,
      "over_40_pct": 36.59
    },
    {
      "month": 8,
      "orders": 250120,
      "mean_min": 34.94,
      "over_40_pct": 36.64
    },
    {
      "month": 9,
      "orders": 248941,
      "mean_min": 34.97,
      "over_40_pct": 36.83
    },
    {
      "month": 10,
      "orders": 249622,
      "mean_min": 34.97,
      "over_40_pct": 36.76
    },
    {
      "month": 11,
      "orders": 249752,
      "mean_min": 34.96,
      "over_40_pct": 36.78
    },
    {
      "month": 12,
      "orders": 248824,
      "mean_min": 34.97,
      "over_40_pct": 36.76
    }
  ]
}''')
    results.writestr('K-Means.json', r'''{
  "K-Means": [
    {
      "prediction": 0,
      "orders": 1251017,
      "mean_km": 11.86,
      "mean_items": 6.49
    },
    {
      "prediction": 1,
      "orders": 872181,
      "mean_km": 4.54,
      "mean_items": 9.65
    },
    {
      "prediction": 2,
      "orders": 870802,
      "mean_km": 4.53,
      "mean_items": 3.36
    }
  ]
}''')
    results.writestr('prepared.json', r'''{
  "rows": 2994000,
  "columns": 7,
  "stats": [
    {
      "column": "order_id",
      "type": "bigint",
      "missing": 0,
      "distinct": 2994000,
      "minimum": 1,
      "maximum": 2999999,
      "mean": 1500000.0
    },
    {
      "column": "zone",
      "type": "string",
      "missing": 0,
      "distinct": 5,
      "minimum": "Central",
      "maximum": "West",
      "mean": null
    },
    {
      "column": "month",
      "type": "bigint",
      "missing": 0,
      "distinct": 12,
      "minimum": 1,
      "maximum": 12,
      "mean": 6.499
    },
    {
      "column": "km",
      "type": "double",
      "missing": 0,
      "distinct": 1481,
      "minimum": 0.2,
      "maximum": 15.0,
      "mean": 7.596
    },
    {
      "column": "items",
      "type": "bigint",
      "missing": 0,
      "distinct": 12,
      "minimum": 1,
      "maximum": 12,
      "mean": 6.501
    },
    {
      "column": "busy",
      "type": "bigint",
      "missing": 0,
      "distinct": 2,
      "minimum": 0,
      "maximum": 1,
      "mean": 0.5
    },
    {
      "column": "minutes",
      "type": "double",
      "missing": 0,
      "distinct": 691,
      "minimum": 2.0,
      "maximum": 73.6,
      "mean": 34.953
    }
  ],
  "preview": [
    {
      "order_id": 2845899,
      "zone": "South",
      "month": 10,
      "km": 4.75,
      "items": 5,
      "busy": 1,
      "minutes": 33.7
    },
    {
      "order_id": 2590560,
      "zone": "South",
      "month": 7,
      "km": 0.84,
      "items": 7,
      "busy": 1,
      "minutes": 20.6
    },
    {
      "order_id": 2875830,
      "zone": "East",
      "month": 6,
      "km": 2.27,
      "items": 8,
      "busy": 1,
      "minutes": 25.7
    },
    {
      "order_id": 895243,
      "zone": "West",
      "month": 3,
      "km": 3.99,
      "items": 9,
      "busy": 1,
      "minutes": 23.4
    },
    {
      "order_id": 484863,
      "zone": "North",
      "month": 11,
      "km": 0.55,
      "items": 5,
      "busy": 1,
      "minutes": 23.2
    },
    {
      "order_id": 2942759,
      "zone": "West",
      "month": 9,
      "km": 4.03,
      "items": 6,
      "busy": 1,
      "minutes": 29.9
    }
  ]
}''')
    results.writestr('Regression.json', r'''{
  "Regression": [
    {
      "rmse": 2.9982,
      "mae": 2.3928,
      "r2": 0.9396,
      "test_rows": 599404,
      "intercept": 7.0097,
      "km": 2.5995,
      "items": 0.7999,
      "busy": 5.9997
    }
  ],
  "Predictions": [
    {
      "km": 4.03,
      "items": 6,
      "busy": 1,
      "minutes": 26.3,
      "predicted": 28.28
    },
    {
      "km": 14.73,
      "items": 6,
      "busy": 1,
      "minutes": 53.6,
      "predicted": 56.1
    },
    {
      "km": 6.25,
      "items": 9,
      "busy": 1,
      "minutes": 39.6,
      "predicted": 36.46
    },
    {
      "km": 5.2,
      "items": 8,
      "busy": 0,
      "minutes": 30.6,
      "predicted": 26.93
    },
    {
      "km": 1.13,
      "items": 8,
      "busy": 0,
      "minutes": 19.1,
      "predicted": 16.35
    },
    {
      "km": 4.29,
      "items": 6,
      "busy": 1,
      "minutes": 28.1,
      "predicted": 28.96
    },
    {
      "km": 1.85,
      "items": 3,
      "busy": 0,
      "minutes": 8.2,
      "predicted": 14.22
    },
    {
      "km": 13.82,
      "items": 3,
      "busy": 0,
      "minutes": 40.0,
      "predicted": 45.33
    }
  ]
}''')
    results.writestr('job.json', r'''{
  "id": "20d24dba8ccd",
  "file": "orders.parquet",
  "size": 30888839,
  "created": "2026-12-25 16:15:11",
  "started": "2026-12-25 16:15:11",
  "finished": "2026-12-25 16:17:07",
  "status": "Completed",
  "error": "",
  "step": "Results ready",
  "tasks": [
    "Regression",
    "K-Means",
    "By zone",
    "By month"
  ],
  "missing": true,
  "duplicates": true,
  "storage": "Workspace volume",
  "application": "app-20261225181515-0000",
  "workers": 4
}''')

print('Open delivery-lab/README.md for instructions. Run python generate.py to build the full dataset.')

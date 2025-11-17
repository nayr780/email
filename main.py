#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import os, re, threading, mimetypes, base64, uuid, json
from datetime import datetime
from email.utils import getaddresses, formataddr

import requests
from flask import (
    Flask, request, redirect, url_for, render_template_string,
    jsonify, flash, session
)

# ===================== Config =====================
APP_TITLE = "Flask Mailer Pro"
HOST = "0.0.0.0"
PORT = 8000

# Endpoint da Vercel (API serverless)
VERCEL_SMTP_ENDPOINT = os.getenv("VERCEL_SMTP_ENDPOINT", "https://email-six-ebon.vercel.app/smtp-send")
VERCEL_REQ_TIMEOUT = int(os.getenv("VERCEL_REQ_TIMEOUT", "120"))

MAX_RECIPIENTS_PER_JOB = 10000
MAX_MEDIA_BYTES = 20 * 1024 * 1024  # 20MB
ALLOWED_MEDIA_MIME_PREFIXES = ("image/", "audio/", "video/", "application/pdf")

# ===================== Estado (por processo) =====================
# Observação importante:
# - NÃO guardamos SMTP aqui (nem em logs). Fica apenas na sessão do usuário.
# - Jobs e logs são particionados por SID (um UUID por navegador).
STATE = {
    "logs": [],     # lista global, mas cada item tem sid
    "jobs": {},     # job_id -> job (cada job tem sid)
    "job_seq": 1,
}

ui_lock = threading.Lock()
log_lock = threading.Lock()

# ===================== Utils =====================
EMAIL_SIMPLE_RE = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")
DATA_IMG_RE = re.compile(r'<img\s+[^>]*src=["\']data:(image/[^;]+);base64,([^"\']+)["\'][^>]*>', flags=re.I)

def current_sid() -> str:
    # um SID por navegador, não identifica usuário; isola jobs/logs por sessão
    sid = session.get("sid")
    if not sid:
        sid = uuid.uuid4().hex
        session["sid"] = sid
    return sid

def log(msg, level="INFO", job_id=None):
    with log_lock:
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        safe = str(msg)

        # tente ofuscar qualquer padrão parecido com senha de app que esteja na sessão
        app_pass = session.get("smtp_app_pass", "") or ""
        user = session.get("smtp_user", "") or ""
        if app_pass:
            safe = safe.replace(app_pass, "***")
        # também evite vazar e-mail do remetente nos logs
        if user:
            safe = safe.replace(user, "<sender>")

        prefix = f"[job {job_id}] " if job_id else ""
        STATE["logs"].append({
            "sid": current_sid(),
            "line": f"{now} | {level} | {prefix}{safe}"
        })
        # mantém só os últimos 3000
        if len(STATE["logs"]) > 3000:
            STATE["logs"] = STATE["logs"][-3000:]

def normalize_recipients(raw: str):
    if not raw: return []
    s = raw.replace("\n", ",").replace(";", ",")
    pairs = getaddresses([s])
    out, seen = [], set()
    for name, email in pairs:
        token = (email or name or "").strip()
        if not email:
            m = EMAIL_SIMPLE_RE.search(token)
            email = m.group(0).strip() if m else ""
            if email and not name:
                name = token.replace(email, "").strip().strip("<>\"'")
        if not email:
            continue
        email_l = email.lower()
        if email_l in seen:
            continue
        seen.add(email_l)
        if not EMAIL_SIMPLE_RE.fullmatch(email):
            continue
        name = re.sub(r"\s+", " ", (name or "").strip())
        out.append({"name": name, "email": email})
    return out

def extract_data_images(html: str):
    """Converte <img src='data:...;base64,...'> em CID (compat com Vercel API também)."""
    assets = []
    def repl(m):
        mime = m.group(1).lower()
        b64 = m.group(2)
        try:
            data = base64.b64decode(b64)
        except Exception:
            return m.group(0)
        maintype, subtype = mime.split("/", 1)
        cid = f"{uuid.uuid4().hex}@inline"
        assets.append({"cid": cid, "maintype": maintype, "subtype": subtype, "data": data})
        return re.sub(r'src=["\']data:[^"\']+["\']', f'src="cid:{cid}"', m.group(0), flags=re.I)
    new_html = DATA_IMG_RE.sub(repl, html or "")
    return new_html, assets

def is_smtp_ready() -> bool:
    return bool((session.get("smtp_user") or "").strip() and (session.get("smtp_app_pass") or "").strip())

# ===================== Jobs =====================
def new_job(title: str, subject: str, html: str, recipients, media: dict | None):
    with ui_lock:
        job_id = STATE["job_seq"]; STATE["job_seq"] += 1
    job = {
        "id": job_id,
        "sid": current_sid(),                # <- vincula job a esta sessão
        "title": title or f"Job #{job_id}",
        "created_at": datetime.now().isoformat(timespec="seconds"),
        "status": "idle",
        "subject": subject or "",
        "html": html or "",
        "recipients": recipients,            # [{name,email}]
        "sent": 0,
        "failed": 0,
        "media": media,                      # {"filename","content_type","data_bytes"}
        "stop_event": threading.Event(),
        # snapshot do SMTP (somente em memória, não logado)
        "smtp": {
            "user": session.get("smtp_user", ""),
            "app_pass": session.get("smtp_app_pass", "")
        }
    }
    STATE["jobs"][job_id] = job
    log(f"Novo job {job_id} com {len(recipients)} destinatários: '{job['title']}'", job_id=job_id)
    return job

def enqueue_job(job) -> bool:
    # Envio síncrono (uma chamada à Vercel)
    job["status"] = "running"
    log(f"Job {job['id']} iniciado (envio único via Vercel)", job_id=job["id"])
    status = vercel_send_batch(job)
    job["status"] = "done" if status in ("ok", "partial") else "failed"
    log(f"Job {job['id']} finalizado: sent={job['sent']}, fail={job['failed']} (status={job['status']})",
        job_id=job["id"],
        )
    return True

# ===================== Chamada Vercel API (SSE) =====================
def vercel_send_batch(job: dict):
    """
    Envia o lote inteiro para a Vercel (1 requisição, 1 e-mail com BCC).
    """
    smtp_cfg = job.get("smtp") or {}
    smtp_user = smtp_cfg.get("user", "")
    smtp_pass = smtp_cfg.get("app_pass", "")
    from_addr = smtp_user
    subject = job.get("subject", "") or ""
    html_in = job.get("html", "") or ""

    recipients = [r["email"] for r in job.get("recipients", [])]

    attachments = []
    media = job.get("media")
    if media and media.get("data_bytes") and media.get("content_type"):
        try:
            b64 = base64.b64encode(media["data_bytes"]).decode("ascii")
            attachments.append({
                "filename": media.get("filename") or "anexo",
                "content_type": media.get("content_type") or "application/octet-stream",
                "data_b64": b64
            })
        except Exception as e:
            log(f"Falha ao preparar anexo para job {job['id']}: {e}", level="WARN", job_id=job["id"])

    payload = {
        "smtp": {
            "host": "smtp.gmail.com",
            "port": 465,
            "use_ssl": True,
            "starttls": False,
            "user": smtp_user,
            "app_pass": smtp_pass
        },
        "from": from_addr,
        "to": recipients,   # Vercel API já monta BCC em uma única mensagem
        "subject": subject,
        "html": html_in,
        "attachments": attachments
    }

    log(f"Job {job['id']}: chamando Vercel {VERCEL_SMTP_ENDPOINT} (n={len(recipients)})", job_id=job["id"])

    try:
        with requests.post(
            VERCEL_SMTP_ENDPOINT,
            headers={"Accept": "text/event-stream", "Content-Type": "application/json"},
            data=json.dumps(payload),
            stream=True,
            timeout=VERCEL_REQ_TIMEOUT
        ) as resp:
            if resp.status_code != 200:
                # evita despejar resp.text inteira (pode conter algo sensível)
                snippet = (resp.text or "")[:500]
                log(f"Job {job['id']}: erro HTTP {resp.status_code}: {snippet}", level="ERROR", job_id=job["id"])
                return "fail"

            current_event, data_lines = None, []
            for raw in resp.iter_lines(decode_unicode=True):
                if job["stop_event"].is_set():
                    log(f"Job {job['id']}: stop solicitado (cancelando leitura SSE)", level="WARN", job_id=job["id"])
                    break
                if not raw or raw.strip() == "":
                    if current_event and data_lines:
                        data = "\n".join(data_lines).replace("\\n", "\n")
                        # Como na API nova vem apenas 1 "ok" (único envio BCC),
                        # contabilizamos todos os destinatários nesse único ok.
                        if current_event == "ok":
                            job["sent"] = len(recipients)
                        elif current_event == "error":
                            job["failed"] += 1
                        log(f"SSE [{current_event}] {data}", job_id=job["id"])
                    current_event, data_lines = None, []
                    continue
                line = raw.strip()
                if line.startswith("event:"):
                    current_event = line.split(":", 1)[1].strip()
                elif line.startswith("data:"):
                    data_lines.append(line.split(":", 1)[1].strip())
                else:
                    log(f"SSE ??? {line}", job_id=job["id"])

            if job["sent"] and job["failed"] == 0:
                return "ok"
            elif job["sent"]:
                return "partial"
            else:
                return "fail"

    except requests.RequestException as e:
        log(f"Job {job['id']}: exceção na chamada Vercel: {e}", level="ERROR", job_id=job["id"])
        return "fail"

# ===================== Flask =====================
app = Flask(__name__)
# IMPORTANTE: defina FLASK_SECRET_KEY no ambiente para sessões seguras.
app.secret_key = os.getenv("FLASK_SECRET_KEY", os.urandom(24))
app.config['MAX_CONTENT_LENGTH'] = MAX_MEDIA_BYTES

BASE_HTML = """
<!doctype html>
<html lang="pt-br">
<head>
  <meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ title }}</title>
  <link href="https://cdn.jsdelivr.net/npm/bootstrap@5.3.3/dist/css/bootstrap.min.css" rel="stylesheet">
  <link href="https://cdn.jsdelivr.net/npm/quill@1.3.7/dist/quill.snow.css" rel="stylesheet">
  <script src="https://cdn.jsdelivr.net/npm/quill@1.3.7/dist/quill.min.js"></script>
  <style>
    body{padding-bottom:80px}
    .log{max-height:280px; overflow:auto; background:#0b1220; color:#b8c7ff; padding:12px; border-radius:8px}
    .badge-idle{background:#6c757d}.badge-running{background:#0d6efd}.badge-stopped{background:#ffc107;color:#000}.badge-done{background:#198754}.badge-failed{background:#dc3545}
    .preview-wrap{border:1px solid #dee2e6; border-radius:.5rem; overflow:hidden}
    .preview-head{background:#f8f9fa; padding:.5rem .75rem; border-bottom:1px solid #dee2e6}
    iframe#preview{width:100%; height:360px; border:0}
    .ql-container{min-height:280px}
  </style>
</head>
<body class="bg-light">
<nav class="navbar navbar-dark bg-dark">
  <div class="container-fluid">
    <a class="navbar-brand" href="{{ url_for('logs_page') }}">{{ title }}</a>
    <div class="d-flex gap-2">
      <a class="btn btn-sm btn-outline-light {{ 'active' if active=='setup' else '' }}" href="{{ url_for('setup') }}">Cadastro</a>
      <a class="btn btn-sm btn-outline-light {{ 'active' if active=='disparo' else '' }}" href="{{ url_for('disparo') }}">Disparo</a>
      <a class="btn btn-sm btn-outline-light {{ 'active' if active=='logs' else '' }}" href="{{ url_for('logs_page') }}">Logs</a>
    </div>
  </div>
</nav>
<div class="container mt-4">
  {% with messages = get_flashed_messages() %}
    {% if messages %}<div class="alert alert-info">{{ messages|join(', ') }}</div>{% endif %}
  {% endwith %}
  {{ body|safe }}
</div>
<footer class="text-center text-muted mt-4">
  <small>Sessão: {{ sid[:8] }}…</small>
</footer>
</body>
</html>
"""

def render_page(body_html: str, active: str):
    return render_template_string(BASE_HTML, body=body_html, title=APP_TITLE, active=active, sid=current_sid())

def render_fragment(tpl: str, **ctx) -> str:
    return render_template_string(tpl, **ctx)

# ---------- ROTAS ----------
@app.route("/")
def root():
    return redirect(url_for('logs_page'))

# ====== CADASTRO (e-mail + senha de app na SESSÃO) ======
@app.get("/setup")
def setup():
    # Nunca preenchemos os campos com valores atuais por segurança.
    body_tpl = """
<div class="row g-4">
  <div class="col-lg-5">
    <div class="card shadow-sm">
      <div class="card-header">Cadastro (Gmail)</div>
      <div class="card-body">
        <form method="post" action="{{ url_for('save_smtp') }}">
          <div class="mb-2"><label class="form-label">E-mail</label>
            <input class="form-control" name="user" placeholder="seuemail@gmail.com" required value="">
          </div>
          <div class="mb-2"><label class="form-label">Senha de app</label>
            <input class="form-control" type="password" name="app_pass" placeholder="Senha de app do Gmail" required value="">
          </div>
          <button class="btn btn-primary w-100">Salvar</button>
        </form>
        <div class="form-text mt-2">
          As credenciais ficam apenas na sua sessão (navegador). Não são exibidas nos logs.
        </div>
      </div>
    </div>
  </div>
</div>
"""
    body = render_fragment(body_tpl)
    return render_page(body, active="setup")

@app.post("/save-smtp")
def save_smtp():
    f = request.form
    user = (f.get("user") or "").strip()
    app_pass = (f.get("app_pass") or "").strip()

    # salva apenas na sessão
    session["smtp_user"] = user
    session["smtp_app_pass"] = app_pass

    if is_smtp_ready():
        flash("Cadastro salvo na sua sessão.")
        log("SMTP atualizado (oculto).")
        return redirect(url_for("disparo"))
    else:
        flash("Cadastro incompleto. Informe e-mail e senha de app.")
        log("Tentativa de salvar SMTP incompleto.", level="WARN")
        return redirect(url_for("setup"))

# ====== DISPARO (editor + preview) ======
@app.get("/disparo")
def disparo():
    if not is_smtp_ready():
        flash("Faça o cadastro primeiro (na sua sessão).")
        return redirect(url_for("setup"))
    sender = session.get("smtp_user") or "(remetente)"
    body_tpl = """
<div class="card shadow-sm">
  <div class="card-header">Disparo</div>
  <div class="card-body">
    <form id="jobForm" method="post" action="{{ url_for('jobs_create') }}" enctype="multipart/form-data">
      <div class="row g-3">
        <div class="col-md-6">
          <div class="mb-2"><label class="form-label">Assunto</label>
            <input class="form-control" name="subject" id="subject" placeholder="Novidades">
          </div>
          <div class="mb-2"><label class="form-label">Destinatários</label>
            <textarea class="form-control" rows="8" name="recipients" placeholder="Nome &lt;email@dominio&gt; ou apenas e-mails, um por linha ou vírgula."></textarea>
            <div class="form-text">Duplicados removidos automaticamente. O envio será 1 e-mail com todos em CCO (BCC).</div>
          </div>
          <div class="mb-2 mt-2">
            <label class="form-label">Anexo (opcional)</label>
            <input class="form-control" type="file" name="media" accept="image/*,audio/*,video/*,application/pdf">
          </div>
        </div>
        <div class="col-md-6">
          <label class="form-label">Editor (HTML)</label>
          <input type="hidden" id="html" name="html">
          <div id="quill" class="form-control p-0">
            <div id="quill-editor"></div>
          </div>
          <div class="preview-wrap mt-3">
            <div class="preview-head small">
              <b>De:</b> {{ sender }} &nbsp;|&nbsp; <b>Para:</b> (preview) &nbsp;|&nbsp; <b>Assunto:</b> <span id="pv-subj"></span>
            </div>
            <iframe id="preview"></iframe>
          </div>
          <div class="form-text">Preview usa o mesmo HTML enviado pela Vercel API.</div>
        </div>
      </div>
      <button class="btn btn-success w-100 mt-3">Criar & Enviar</button>
    </form>
  </div>
</div>

<script>
let quill;
document.addEventListener("DOMContentLoaded", function () {
  quill = new Quill('#quill-editor', {
    theme: 'snow',
    placeholder: 'Escreva sua mensagem...',
    modules: {
      toolbar: [
        ['bold','italic','underline','strike'],
        [{ 'header': [1,2,3,false] }],
        [{ 'list': 'ordered'}, { 'list': 'bullet' }],
        [{ 'align': [] }],
        ['link','image','clean']
      ]
    }
  });

  const subj = document.getElementById('subject');
  const hiddenHtml = document.getElementById('html');
  const pvSubj = document.getElementById('pv-subj');
  const iframe = document.getElementById('preview');

  function updatePreview(){
    const html = quill.root.innerHTML || '';
    hiddenHtml.value = html;
    const doc = `<base target="_blank">${html}`;
    iframe.srcdoc = doc;
    pvSubj.textContent = subj.value || '(sem assunto)';
  }
  quill.on('text-change', updatePreview);
  subj.addEventListener('input', updatePreview);
  setTimeout(updatePreview, 150);

  document.getElementById('jobForm').addEventListener('submit', function(){
    hiddenHtml.value = quill.root.innerHTML || '';
  });
});
</script>
"""
    body = render_fragment(body_tpl, sender=sender)
    return render_page(body, active="disparo")

# ====== LOGS (Jobs + logs) ======
@app.get("/logs")
def logs_page():
    body_tpl = """
<div class="row g-4">
  <div class="col-lg-6">
    <div class="card shadow-sm">
      <div class="card-header">Jobs</div>
      <div class="card-body" id="jobs">Carregando jobs...</div>
    </div>
  </div>
  <div class="col-lg-6">
    <div class="card shadow-sm">
      <div class="card-header">Logs (somente sua sessão)</div>
      <div class="card-body"><pre class="log" id="logs">Carregando logs...</pre></div>
    </div>
  </div>
</div>

<script>
let _jobsCacheStr = '', _logsCacheStr = '';
async function loadJobs(){
  try{
    const r = await fetch({{ url_for('jobs_json')|tojson }}); const j = await r.json();
    const s = JSON.stringify(j);
    if(s === _jobsCacheStr) return; _jobsCacheStr = s;
    let html = '';
    if(!j.jobs || !j.jobs.length){ html = '<div class="text-muted">Sem jobs.</div>'; }
    else{
      j.jobs.forEach(job=>{
        const badge = 'badge-'+job.status;
        html += `
        <div class="border rounded p-2 mb-2">
          <div class="d-flex justify-content-between align-items-center">
            <div>
              <b>#${job.id}</b> ${job.title}
              <span class="badge ${badge}">${job.status}</span>
              <div class="text-muted small">Criado: ${job.created_at}</div>
            </div>
            <div></div>
          </div>
          <div class="mt-2">
            <div class="progress">
              <div class="progress-bar" style="width:${job.progress_pct}%">${job.sent} / ${job.total} (falhas: ${job.failed})</div>
            </div>
            <div class="small text-muted mt-1">Assunto: <code>${job.subject||''}</code>
              ${job.has_media? ' • Anexo: <span class="badge text-bg-secondary">sim</span>':''}
              ${job.has_html? ' • HTML: <span class="badge text-bg-primary">sim</span>':''}
            </div>
          </div>
        </div>`;
      });
    }
    document.getElementById('jobs').innerHTML = html;
  }catch(e){
    document.getElementById('jobs').innerHTML = '<div class="text-danger">Erro ao carregar jobs.</div>';
  }
}
async function loadLogs(){
  try{
    const r = await fetch({{ url_for('logs_json')|tojson }}); const j = await r.json();
    if(j && j.text !== _logsCacheStr){ _logsCacheStr = j.text; document.getElementById('logs').innerText = j.text; }
  }catch(e){ document.getElementById('logs').innerText = 'Erro ao carregar logs.'; }
}
setInterval(loadJobs, 1500); setInterval(loadLogs, 1500);
loadJobs(); loadLogs();
</script>
"""
    body = render_fragment(body_tpl)
    return render_page(body, active="logs")

# ====== APIs Jobs/Logs ======
@app.get("/jobs.json")
def jobs_json():
    cur = current_sid()
    items = []
    for job in STATE["jobs"].values():
        if job.get("sid") != cur:
            continue
        total = len(job["recipients"]) or 1
        progress = int(100 * (job["sent"] + job["failed"]) / total)
        recipients_text = "\n".join(
            [formataddr((r.get("name",""), r["email"])) if r.get("name") else r["email"] for r in job["recipients"]]
        )
        items.append({
            "id": job["id"], "title": job["title"], "created_at": job["created_at"],
            "status": job["status"], "sent": job["sent"], "failed": job["failed"], "total": len(job["recipients"]),
            "progress_pct": progress, "subject": job.get("subject",""),
            "has_media": bool(job.get("media")), "has_html": bool((job.get("html") or "").strip()),
            "html": job.get("html",""), "recipients_text": recipients_text
        })
    items.sort(key=lambda x: x["id"], reverse=True)
    return jsonify({"jobs": items})

@app.get("/logs.json")
def logs_json():
    cur = current_sid()
    lines = [row["line"] for row in STATE["logs"] if row.get("sid") == cur]
    return jsonify({"text": "\n".join(lines[-1000:])})

# ====== Helpers ======
def _extract_media(file_storage):
    if not file_storage or not getattr(file_storage, "filename", ""):
        return None, None
    filename = os.path.basename(file_storage.filename or "").strip()
    data = file_storage.read()
    if not data:
        return None, "Arquivo vazio."
    if len(data) > MAX_MEDIA_BYTES:
        return None, f"Arquivo excede {int(MAX_MEDIA_BYTES/1024/1024)}MB."
    content_type = file_storage.mimetype or mimetypes.guess_type(filename)[0] or "application/octet-stream"
    if not content_type.startswith(ALLOWED_MEDIA_MIME_PREFIXES):
        return None, f"Tipo não permitido: {content_type}"
    return {"filename": filename, "content_type": content_type, "data_bytes": data}, None

# ====== Criar Job & Enviar ======
@app.post("/jobs/create")
def jobs_create():
    if not is_smtp_ready():
        flash("Faça o cadastro primeiro (na sua sessão).")
        return redirect(url_for("setup"))

    f = request.form
    title = f.get("title", "Campanha")
    subject = f.get("subject", "")
    html = f.get("html", "")
    recipients_raw = f.get("recipients", "")

    recipients = normalize_recipients(recipients_raw)
    if not recipients:
        flash("Informe ao menos um destinatário válido.")
        return redirect(url_for("disparo"))
    if len(recipients) > MAX_RECIPIENTS_PER_JOB:
        flash(f"Limite excedido: {len(recipients)} > {MAX_RECIPIENTS_PER_JOB}")
        return redirect(url_for("disparo"))

    media = None
    if "media" in request.files:
        media, err = _extract_media(request.files["media"])
        if err:
            flash(f"Erro no anexo: {err}")
            return redirect(url_for("disparo"))

    # Cria job com snapshot do SMTP (só em memória, por sessão)
    job = new_job(title, subject, html, recipients, media)
    enqueue_job(job)
    flash(f"Job #{job['id']} enviado: {len(recipients)} destinatários (BCC).")
    return redirect(url_for("logs_page"))

# ===================== main =====================
if __name__ == "__main__":
    print(f"== {APP_TITLE} ==")
    print(f"Acesse: http://127.0.0.1:{PORT}")
    try:
        app.run(host=HOST, port=PORT, debug=False, threaded=True)
    except KeyboardInterrupt:
        pass

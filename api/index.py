# api/index.py
# Vercel Serverless API – SMTP sender com SSE (Server-Sent Events)
# deps: Flask (requirements.txt -> Flask)

import base64, mimetypes, re, ssl, smtplib, time, uuid
from email.message import EmailMessage
from flask import Flask, Response, request, jsonify

app = Flask(__name__)

# --- validação básica de e-mail ---
EMAIL_RE = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")

# --- converte <img src="data:image/...;base64,...."> para CID e anexa inline ---
DATA_IMG_RE = re.compile(
    r'<img\s+[^>]*src=["\']data:(image/[^;]+);base64,([^"\']+)["\'][^>]*>',
    flags=re.I
)

def extract_data_images_to_cid(html: str):
    """Retorna (new_html, assets) onde assets = [{cid, maintype, subtype, data}]"""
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

def html_fallback_text(html: str) -> str:
    if not html:
        return ""
    s = re.sub(r"<br\s*/?>", "\n", html, flags=re.I)
    s = re.sub(r"</p\s*>", "\n\n", s, flags=re.I)
    s = re.sub(r"<[^>]+>", "", s)
    s = s.replace("&nbsp;", " ")
    return re.sub(r"\n{3,}", "\n\n", s).strip()

def build_message(sender_email: str, to_email: str, subject: str, html: str, inline_assets: list, attachments: list):
    msg = EmailMessage()
    msg["From"] = sender_email
    msg["To"] = to_email
    msg["Subject"] = subject or "(sem assunto)"

    # Parte texto (fallback)
    msg.set_content(html_fallback_text(html) or "")

    # Parte HTML + related (CID)
    if (html or "").strip():
        msg.add_alternative(html, subtype="html")
        html_part = msg.get_payload()[-1]  # text/html
        for a in inline_assets:
            html_part.add_related(a["data"], maintype=a["maintype"], subtype=a["subtype"], cid=a["cid"])

    # Anexos opcionais (lista: {filename, content_type, data_b64})
    for att in attachments or []:
        try:
            filename = (att.get("filename") or "anexo").strip()
            ct = att.get("content_type") or mimetypes.guess_type(filename)[0] or "application/octet-stream"
            maintype, subtype = ct.split("/", 1)
            data = base64.b64decode(att.get("data_b64") or "")
            msg.add_attachment(data, maintype=maintype, subtype=subtype, filename=filename)
        except Exception:
            # apenas ignore anexos inválidos
            pass

    return msg

def sse_event(event: str, data: str):
    # Server-Sent Events framing
    safe = str(data).replace("\r", "").replace("\n", "\\n")
    return f"event: {event}\ndata: {safe}\n\n"

@app.get("/health")
def health():
    return jsonify({"ok": True})

@app.post("/smtp-send")
def smtp_send():
    """
    Expecta JSON:
    {
      "smtp": {
        "host": "smtp.gmail.com",
        "port": 465,
        "use_ssl": true,
        "starttls": false,
        "user": "seu@gmail.com",
        "app_pass": "xxxx"
      },
      "from": "seu@gmail.com",
      "to": ["Nome <alvo@dominio>", "outro@dominio"],
      "subject": "Assunto",
      "html": "<h1>Olá</h1><img src='data:image/png;base64,...'>",
      "attachments": [
        {"filename":"arquivo.pdf","content_type":"application/pdf","data_b64":"..."}
      ]
    }
    Resposta: text/event-stream (SSE) com eventos:
      - log: mensagens de progresso
      - ok: envio por destinatário
      - error: erro por destinatário ou geral
      - done: finalização
    """
    try:
        payload = request.get_json(silent=True) or {}
        smtp_cfg = payload.get("smtp") or {}
        smtp_host = (smtp_cfg.get("host") or "smtp.gmail.com").strip()
        smtp_port = int(smtp_cfg.get("port") or 465)
        use_ssl = bool(smtp_cfg.get("use_ssl", True))
        starttls = bool(smtp_cfg.get("starttls", False))
        user = (smtp_cfg.get("user") or "").strip()
        app_pass = (smtp_cfg.get("app_pass") or "").strip()

        from_addr = (payload.get("from") or user or "").strip()
        subject = (payload.get("subject") or "").strip()
        html_in = payload.get("html") or ""
        to_raw = payload.get("to") or []
        attachments = payload.get("attachments") or []

        # validações rápidas
        if not user or not app_pass:
            return jsonify({"error": "smtp.user e smtp.app_pass são obrigatórios"}), 400
        if not to_raw:
            return jsonify({"error": "campo 'to' obrigatório (lista)"}), 400

        # normaliza destinatários (aceita "Nome <email>" ou só email)
        recipients = []
        for x in to_raw:
            s = (x or "").strip()
            m = EMAIL_RE.search(s)
            if not m:
                continue
            recipients.append(m.group(0))
        recipients = list(dict.fromkeys([r.lower() for r in recipients]))  # dedup

        if not recipients:
            return jsonify({"error": "nenhum destinatário válido"}), 400

        # pré-processa HTML -> CID
        new_html, assets = extract_data_images_to_cid(html_in)

        def streamer():
            # cabeçalho inicial
            yield sse_event("log", f"iniciando sessão SMTP em {smtp_host}:{smtp_port} (ssl={use_ssl}, starttls={starttls})")

            # conecta smtp
            try:
                if use_ssl:
                    context = ssl.create_default_context()
                    server = smtplib.SMTP_SSL(smtp_host, smtp_port, timeout=25, context=context)
                else:
                    server = smtplib.SMTP(smtp_host, smtp_port, timeout=25)
                    if starttls:
                        server.starttls(context=ssl.create_default_context())
                server.login(user, app_pass)
                yield sse_event("log", "autenticado com sucesso")
            except Exception as e:
                yield sse_event("error", f"falha ao conectar/autenticar: {e}")
                yield sse_event("done", "fail")
                return

            # envia uma única mensagem com todos em cópia oculta (BCC)
            sent, failed = 0, 0
            try:
                # Cria uma única mensagem
                msg = build_message(from_addr or user, from_addr or user, subject, new_html, assets, attachments)
                msg["Bcc"] = ", ".join(recipients)

                # Envia só uma vez
                server.send_message(msg)
                sent = len(recipients)
                yield sse_event("ok", f"Email enviado para {len(recipients)} destinatários (BCC).")
                yield sse_event("log", f"Todos os destinatários receberam o mesmo e-mail em cópia oculta.")
            except Exception as e:
                failed = len(recipients)
                yield sse_event("error", f"Erro ao enviar email único: {e}")
            finally:
                try:
                    server.quit()
                except Exception:
                    pass


            status = "ok" if sent and failed == 0 else ("partial" if sent else "fail")
            yield sse_event("log", f"concluído: sent={sent}, failed={failed}")
            yield sse_event("done", status)

        return Response(streamer(), mimetype="text/event-stream", headers={
            "Cache-Control": "no-cache, no-transform",
            "X-Accel-Buffering": "no"  # ajuda proxies a não bufferizar
        })

    except Exception as e:
        # Se algo explodir antes do stream, retorna JSON 500
        return jsonify({"error": f"unexpected: {e}"}), 500

"""Local IDE server: the web app, a JSON API, and server-sent events.

Binds loopback. Every API request needs the per-server token (set as a SameSite=Strict cookie by
the launch URL), a loopback Host header, and, for writes, a custom header no cross-site form can send.
The user can turn on a second listener on this computer's home-network IPv4 address (a phone on the
same Wi-Fi): it has its own token, answers private addresses only, and cannot change the network setting.
"""
import base64, collections, concurrent.futures, faulthandler, getpass, hashlib, hmac, http.server, ipaddress, json, os, re, secrets, shlex, shutil, signal, socket, subprocess, sys, threading, time, urllib.parse, webbrowser
from pathlib import Path
from . import store, runtime, channels, overview, transcripts

WEB = Path(__file__).with_name("web")
STATIC = {"/": "index.html", "/app.js": "app.js", "/style.css": "style.css", "/vendor/preact-htm.js": "vendor/preact-htm.js", "/vendor/qrcode.js": "vendor/qrcode.js", "/sw.js": "sw.js", "/manifest.webmanifest": "manifest.webmanifest", **{f"/icon-{n}.png": f"icon-{n}.png" for n in (180, 192, 512)}}
TYPES = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8", ".css": "text/css; charset=utf-8", ".webmanifest": "application/manifest+json", ".png": "image/png"}
SAFE_INLINE = re.compile(r"^(image/(png|jpeg|gif|webp|avif|svg\+xml)|application/pdf|text/plain|text/markdown|text/html|application/json|video/(mp4|webm|ogg|quicktime)|audio/mpeg)$")
# an agent's HTML page runs its own scripts (tooltips, tables) in an opaque origin: no cookie, no API, no other result
PAGE = "sandbox allow-scripts allow-popups allow-popups-to-escape-sandbox"
BODY_LIMIT = 96 << 20  # comment images travel base64-encoded in the request
SERVER = dict(token=None, port=None, boot=secrets.token_hex(4), lan=None, lan_ip=None, lan_on=False, lan_token=None, lan_token_at=0, lan_error=None, host=None, devices={}, seen={}, live=collections.Counter(), shown=set(), fingerprint=None)

def info_path(): return store.root()/"server.json"
# the order you gave the session list; sessions you never moved follow it, oldest first
def order_path(): return store.root()/"order.json"
def order(): return json.loads(order_path().read_text()) if order_path().exists() else []
# groups in the session list are the user's alone: no agent sees them and a group sends nothing. A session's top-level ancestor
# decides its group, so a child stays with its parent. groups.json: {groups: [{id, name}], of: {session: group}}
def groups_path(): return store.root()/"groups.json"
def groups(): return json.loads(groups_path().read_text()) if groups_path().exists() else dict(groups=[], of={})
def set_groups(body):
    names = {g["id"]: " ".join(g["name"].split()) for g in body["groups"]}
    if len(names) != len(body["groups"]) or not all(re.fullmatch(r"g[0-9a-f]{6}", k) and 0 < len(n) <= 60 for k, n in names.items()): raise ValueError("Each group takes its own id and a name of 1 to 60 characters")
    store.core.atomic_json(groups_path(), dict(groups=[dict(id=k, name=n) for k, n in names.items()], of={k: g for k, g in body["of"].items() if re.fullmatch(r"o[0-9a-f]{11}", k) and g in names}))
    return groups()
# what the board shows, the same on every device: the context bar in the session list and in the session's panel, its tick where the
# agent auto-compacts and its dotted one for idle compaction, the usage limits in the top bar (Anthropic is asked for them only while
# this is on), and each session's estimated share of them; and whether orchestrate compacts the idle conversations it started
# (idle_compact), whether it waits while the 5-hour limit is 90 % full (idle_skip_full), and whether a compaction it sends asks Claude
# to keep the open rows in view (compact_focus). settings.json keeps what the user changed.
SETTINGS = dict(list_context=False, panel_context=True, compact_mark=True, idle_mark=False, usage=True, usage_share=False, idle_compact=True, idle_skip_full=True, compact_focus=True)
def settings_path(): return store.root()/"settings.json"
def settings(): return {**SETTINGS, **(json.loads(settings_path().read_text()) if settings_path().exists() else {})}
def set_settings(changes):
    if not changes or not changes.keys() <= SETTINGS.keys() or not all(isinstance(v, bool) for v in changes.values()): raise ValueError(f"Settings are on or off: {', '.join(SETTINGS)}")
    store.core.atomic_json(settings_path(), {k: v for k, v in {**settings(), **changes}.items() if v != SETTINGS[k]})
    return settings()

# the home network: off unless the user turns it on in the IDE, and then an HTTPS listener on the one address this computer uses
# toward its router. Its link only pairs, one device within 15 minutes: that phone gets a device key of its own (the file keeps only
# its hash), so the user sees every device and disconnects one, or all, without touching this computer's tabs.
def net_path(): return store.root()/"network.json"
def net_settings():
    try: return {"devices": {}, "token_at": 0, **json.loads(net_path().read_text())}
    except (OSError, ValueError): return dict(lan=False, token=None, token_at=0, devices={})

def net_save(s):
    store.core.atomic_json(net_path(), s)
    os.chmod(net_path(), 0o600)
    SERVER.update(lan_on=s["lan"], lan_token=s["token"], lan_token_at=s["token_at"], devices=s["devices"])

def digest(secret): return hashlib.sha256(secret.encode()).hexdigest()
UA = (("iPhone", "iPhone"), ("iPad", "iPad"), ("Android", "Android"), ("Macintosh", "Mac"), ("Windows", "Windows"), ("Linux", "Linux"))
BROWSER = (("EdgA", "Edge"), ("Edg/", "Edge"), ("SamsungBrowser", "Samsung Internet"), ("FxiOS", "Firefox"), ("Firefox", "Firefox"), ("CriOS", "Chrome"), ("Chrome", "Chrome"), ("Safari", "Safari"))
def device_name(ua): return f"{next((n for k, n in UA if k in ua), 'Device')} ({next((n for k, n in BROWSER if k in ua), 'browser')})"

NET_FILE, LINK_TTL = threading.Lock(), 900
def fresh(s): return {**s, "token": secrets.token_urlsafe(24), "token_at": time.time()}
def pair(token, ua, ip):
    """A device opened a pairing link. The current link, under 15 minutes old, pairs it: it gets its own key, returned as its cookie
    value, and the link is used up (the dialog shows the next). A used, replaced or stale link pairs nobody: None."""
    with NET_FILE:
        if not (SERVER["lan_token"] and time.time() - SERVER["lan_token_at"] < LINK_TTL and hmac.compare_digest(token, SERVER["lan_token"])): return None
        did, secret, s = secrets.token_hex(6), secrets.token_urlsafe(24), net_settings()
        net_save(fresh({**s, "devices": {**s["devices"], did: dict(hash=digest(secret), name=device_name(ua), ip=ip, paired=store.now())}}))
        return f"{did}.{secret}"

PRIVATE = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
def tls_context(ip):
    """HTTPS for the LAN: a certificate for this address (ECDSA P-256, SHA-256, serverAuth, 397 days, as iOS demands), made once per
    address and renewed a month before it ends. This computer's own small CA signs it: a phone warns once, or trusts it for good once
    the CA is installed there, which Web Push needs (a browser refuses a service worker behind a certificate warning). The CA may
    vouch for private addresses only, so its key can never stand in for a real website. The IDE shows the fingerprint to check."""
    import datetime, ssl
    from cryptography import x509
    from cryptography.x509.oid import NameOID, ExtendedKeyUsageOID
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    tls, now = store.root()/"tls", datetime.datetime.now(datetime.timezone.utc)
    def make(name, issuer, key, sign, days, *extensions):
        b = x509.CertificateBuilder().subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)])).issuer_name(issuer).public_key(key.public_key()).serial_number(x509.random_serial_number())
        b = b.not_valid_before(now - datetime.timedelta(minutes=5)).not_valid_after(now + datetime.timedelta(days=days)).add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        for ext, critical in extensions: b = b.add_extension(ext, critical=critical)
        return b.sign(sign, hashes.SHA256())
    def save(stem, key, cert):
        store.core.secure_dir(tls)
        (tls/f"{stem}key.pem").write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
        os.chmod(tls/f"{stem}key.pem", 0o600)
        (tls/f"{stem}cert.pem").write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    usage = lambda ca: x509.KeyUsage(digital_signature=True, content_commitment=False, key_encipherment=False, data_encipherment=False, key_agreement=False, key_cert_sign=ca, crl_sign=ca, encipher_only=False, decipher_only=False)
    try: ca, ca_key = x509.load_pem_x509_certificate((tls/"ca-cert.pem").read_bytes()), serialization.load_pem_private_key((tls/"ca-key.pem").read_bytes(), None)
    except (OSError, ValueError): ca = None
    # a name constraint binds only the kinds of name it lists: one that lists no domain lets the CA vouch for any website, so a CA
    # made before domains were barred (permitted to the reserved .invalid only) is replaced, and phones install the new one
    if ca and not any(isinstance(n, x509.DNSName) for n in ca.extensions.get_extension_for_class(x509.NameConstraints).value.permitted_subtrees): ca = None
    if not ca:
        ca_key = ec.generate_private_key(ec.SECP256R1())
        ca = make("Convos Orchestrate local CA", x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Convos Orchestrate local CA")]), ca_key, ca_key, 3650, (x509.BasicConstraints(ca=True, path_length=0), True), (usage(True), True),
                  (x509.NameConstraints(permitted_subtrees=[*(x509.IPAddress(ipaddress.ip_network(n)) for n in PRIVATE), x509.DNSName("invalid")], excluded_subtrees=None), True))
        save("ca-", ca_key, ca)
    try: cert = x509.load_pem_x509_certificate((tls/"cert.pem").read_bytes())
    except (OSError, ValueError): cert = None
    if not cert or cert.issuer != ca.subject or cert.extensions.get_extension_for_class(x509.AuthorityKeyIdentifier).value.key_identifier != ca.extensions.get_extension_for_class(x509.SubjectKeyIdentifier).value.digest \
            or ipaddress.ip_address(ip) not in cert.extensions.get_extension_for_class(x509.SubjectAlternativeName).value.get_values_for_type(x509.IPAddress) or cert.not_valid_after_utc - now < datetime.timedelta(days=30):
        key = ec.generate_private_key(ec.SECP256R1())
        cert = make(f"Convos Orchestrate {ip}", ca.subject, key, ca_key, 397, (x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address(ip))]), False), (x509.BasicConstraints(ca=False, path_length=None), True), (usage(False), True),
                    (x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), False), (x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), False))
        save("", key, cert)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(tls/"cert.pem", tls/"key.pem")
    SERVER.update(fingerprint=cert.fingerprint(hashes.SHA256()).hex(":").upper(), ca=ca.public_bytes(serialization.Encoding.DER), ca_fingerprint=ca.fingerprint(hashes.SHA256()).hex(":").upper())
    return ctx

def lan_address():
    """This computer's IPv4 address toward its default route, if it is a private one (a home network). A UDP connect sends nothing."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        try: probe.connect(("192.0.2.1", 9))
        except OSError: return None
        ip = probe.getsockname()[0]
    return ip if (a := ipaddress.ip_address(ip)).is_private and not a.is_loopback and not a.is_link_local else None

NET_LOCK = threading.Lock()
def lan_listen():
    with NET_LOCK: return lan_switch()

def lan_switch():
    """Start, move (the address changed, e.g. a new DHCP lease) or stop the LAN listener to match the setting."""
    ip = lan_address() if SERVER["lan_on"] else None
    if SERVER["lan"] and SERVER["lan_ip"] == ip: return
    if old := SERVER["lan"]: (old.shutdown(), old.server_close())
    SERVER.update(lan=None, lan_ip=None, lan_error=None if ip or not SERVER["lan_on"] else "This computer has no home-network IPv4 address right now")
    if not ip: return
    try: httpd = http.server.ThreadingHTTPServer((ip, SERVER["port"]), Handler)
    except OSError as error: return SERVER.update(lan_error=f"Cannot listen on {ip}:{SERVER['port']}: {error.strerror}")
    # the TLS handshake runs in each connection's own thread (Handler.setup), so a slow or refusing client never holds up the rest;
    # a phone that has not yet accepted the certificate, or a plain-HTTP request, just ends its own connection, without a log
    httpd.socket = tls_context(ip).wrap_socket(httpd.socket, server_side=True, do_handshake_on_connect=False)
    httpd.daemon_threads, httpd.lan, httpd.handle_error = True, True, lambda request, address: None
    threading.Thread(target=httpd.serve_forever, daemon=True, name="orchestrate-lan").start()
    SERVER.update(lan=httpd, lan_ip=ip)

def network(local, device=None):
    """The network setting as the IDE shows it. Only this computer's own tabs get the pairing link and the devices, never the LAN."""
    on, ip, port, now = SERVER["lan_on"], SERVER["lan_ip"], SERVER["port"], time.time()
    if local and on and now - SERVER["lan_token_at"] > LINK_TTL - 60:  # the link shown has a minute left at least
        with NET_FILE: net_save(fresh(net_settings()))
    devices = [dict(id=did, name=d["name"], ip=SERVER["seen"].get(did, (0, d["ip"]))[1], paired=d["paired"], seen=SERVER["seen"].get(did, (None,))[0], live=SERVER["live"][did]) for did, d in SERVER["devices"].items()]
    return dict(lan=on, ip=ip, port=port, client="local" if local else "lan", host=SERVER["host"], error=SERVER["lan_error"], secure=True, ca=SERVER.get("ca_fingerprint")) | ({"device": {k: SERVER["devices"][device][k] for k in ("name", "paired")}} if device in SERVER["devices"] else {}) | (dict(url=ip and f"https://{ip}:{port}/?t={SERVER['lan_token']}", fingerprint=ip and SERVER["fingerprint"], devices=sorted(devices, key=lambda d: d["paired"]), tabs=SERVER["live"]["local"], now=now) if local else {})

def set_network(body):
    """Turn the LAN on or off, make a new pairing link, or disconnect one device or all (which also makes a new link, as turning it on does)."""
    with NET_FILE:
        s, off = net_settings(), body.get("disconnect")
        new = {**s, "lan": bool(body.get("lan", s["lan"])), "devices": {} if off == "all" else {k: v for k, v in s["devices"].items() if k != off}}
        net_save(fresh(new) if body.get("rotate") or off == "all" or not s["token"] or new["lan"] > s["lan"] else new)
    lan_listen()

# credentials: a card's values go straight into this computer's login keychain, as the generic password a tool reads with
# `security find-generic-password -a $USER -s NAME -w`. security takes the command on stdin, so a value is never on a command line,
# and the item lets /usr/bin/security read it, so a tool on a headless Mac meets no dialog. Only names, who set them and when are kept
# (credentials.json); no event, answer, log or archive row holds a value.
def cred_path(): return store.root()/"credentials.json"
def creds(): return json.loads(cred_path().read_text()) if cred_path().exists() else {}
def in_keychain(name): return subprocess.run(["security", "find-generic-password", "-a", getpass.getuser(), "-s", name, *store.keychain()], capture_output=True).returncode == 0

def set_credentials(values, by, sid=None, ask=None):
    """Save credentials, from their card (sid, ask: the agent then hears only that they are set) or the Credentials page."""
    if not values or not all(store.CRED_NAME.fullmatch(n) and v for n, v in values.items()): raise ValueError("Each credential needs a value and a name of letters, digits, . _ -")
    if ask and ((a := store.load(sid)["asks"][ask])["kind"] != "secret" or a["answer"] or a["cancelled"] or set(values) != set(a["options"])): raise ValueError(f"{ask} is not an open request for exactly these credentials")
    user, kc = getpass.getuser(), "".join(f" {k}" for k in store.keychain())
    refused = [n for n, v in values.items() if subprocess.run(["security", "-i"], input=f"add-generic-password -U -a {user} -s {n} -T /usr/bin/security -X {v.encode().hex()}{kc}\n", capture_output=True, text=True, timeout=30).returncode or not in_keychain(n)]
    if refused: raise ValueError(f"The keychain did not take {', '.join(refused)}; is it unlocked?")
    store.core.atomic_json(cred_path(), {**creds(), **{n: dict(set=store.now(), by=by, session=sid, ask=ask) for n in values}})
    if ask: (store.emit(sid, "answer", "user", f"Saved in this computer's login keychain (account {user}, service = each name). A tool reads one at the moment of use, or takes it in its environment: convos orchestrate secret-run --env VAR=NAME -- COMMAND. Never print or log a value.", ask=ask, choices=sorted(values)), background(runtime.deliver, sid))
    return sorted(values)

def forget_credential(name):
    if name not in creds(): raise ValueError(f"{name} is not a credential orchestrate saved")
    subprocess.run(["security", "delete-generic-password", "-a", getpass.getuser(), "-s", name, *store.keychain()], capture_output=True)
    store.core.atomic_json(cred_path(), {k: v for k, v in creds().items() if k != name})
    return True

# logins that need a browser, finished from any device: the CLI runs here, with no browser to open, and the board relays its link and
# code (and, for Claude, the code its page shows, back to the CLI). The token stays wherever that CLI keeps it on this computer.
LOGIN = dict(claude=dict(name="Claude Code", start=["claude", "auth", "login"], status=["claude", "auth", "status", "--json"], paste=True),
             codex=dict(name="Codex", start=["codex", "login", "--device-auth"], status=["codex", "login", "status"]),
             github=dict(name="GitHub", start=["gh", "auth", "login", "--web", "--clipboard=false", "--hostname", "github.com", "--git-protocol", "https", "--skip-ssh-key"], status=["gh", "auth", "status", "--hostname", "github.com"]))
FLOWS, ANSI = {}, re.compile(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b\[[0-9;?]*[A-Za-z]")  # escapes, and OSC 8 links (their text stays)

def login_status(k):
    try: r = subprocess.run(LOGIN[k]["status"], capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL)
    except OSError: return dict(ok=False, text=f"{LOGIN[k]['start'][0]} is not installed here")
    if k == "claude": return dict(ok=(d := json.loads(r.stdout or "{}")).get("loggedIn", False), text=f"Logged in with {d['authMethod']}" if d.get("loggedIn") else "Not logged in")
    line = next((l.strip(" \u2713-") for l in (r.stdout + r.stderr).splitlines() if "Logged in" in l), None)
    return dict(ok=not r.returncode and bool(line), text=line if not r.returncode and line else "Not logged in")

def logins(status):
    """Each login with its live status (when asked: the CLIs take a second each, so in parallel) and the flow under way, if any."""
    with concurrent.futures.ThreadPoolExecutor(3) as pool: st = dict(zip(LOGIN, pool.map(login_status, LOGIN))) if status else {}
    return [dict(id=k, name=v["name"], status=st.get(k), flow=f and {x: f[x] for x in ("state", "url", "code", "paste", "started")} | dict(said=f["out"][-1:] if f["state"] == "failed" else [])) for k, v in LOGIN.items() for f in [FLOWS.get(k)]]

def login(body):
    """Start a login, pass it the code the user pasted, or cancel it. One flow per CLI; a new start replaces a finished one."""
    k = body.get("start") or body.get("code") or body["cancel"]
    if k not in LOGIN: raise ValueError(f"No login named {k}")
    if (f := FLOWS.get(k)) and f["state"] == "waiting":
        if "cancel" in body: (f.update(state="cancelled"), os.killpg(f["proc"].pid, signal.SIGTERM))
        if "code" in body:
            if not LOGIN[k].get("paste") or not 0 < len(v := body["value"].strip()) < 4096 or "\n" in v: raise ValueError("Paste the code the sign-in page shows")
            (f["proc"].stdin.write(v + "\n"), f["proc"].stdin.flush())
        return True
    if "start" not in body: raise ValueError(f"No {LOGIN[k]['name']} login is waiting")
    proc = subprocess.Popen(LOGIN[k]["start"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True, env={**os.environ, "BROWSER": "/usr/bin/true", "GH_BROWSER": "/usr/bin/true", "NO_COLOR": "1"})
    f = FLOWS[k] = dict(proc=proc, state="waiting", url=None, code=None, paste=LOGIN[k].get("paste", False), started=store.now(), out=[])
    def follow():
        for line in map(lambda l: ANSI.sub("", l).strip(), proc.stdout):
            f["out"] = [*f["out"][-20:], line.rpartition("> ")[2]]  # a prompt without a newline ("Paste code here if prompted > ") leads the next line
            f["url"] = f["url"] or ((m := re.search(r"https://\S+", line)) and m[0])
            f["code"] = f["code"] or ((m := re.search(r"\b[A-Z0-9]{4}-[A-Z0-9]{4,6}\b", line)) and m[0])
        f["state"] = "done" if proc.wait() == 0 else "failed" if f["state"] == "waiting" else f["state"]
    threading.Thread(target=follow, daemon=True).start()
    (t := threading.Timer(900, lambda: f["state"] == "waiting" and (f.update(state="expired"), os.killpg(proc.pid, signal.SIGTERM)))).daemon = True  # codes last 15 minutes
    t.start()
    if k == "github": (proc.stdin.write("\n"), proc.stdin.flush())  # gh waits for Enter before it polls
    return True

# phone notifications: Web Push (RFC 8030) signed with this server's VAPID key (RFC 8292). A push carries only the word "needs",
# encrypted for the subscribing browser (RFC 8291): Firefox for Android drops a push without a body, and the push service (FCM for
# Chrome, Mozilla's for Firefox) reads nothing. It wakes the service worker, which shows "Something needs you" and opens /#needs.
# Each subscription belongs to the device that made it, and is dropped once that device is disconnected.
def b64u(data): return base64.urlsafe_b64encode(data).rstrip(b"=").decode()
PUSH_LOCK, JWTS = threading.RLock(), {}  # audience -> (token, made): Apple asks for a new token at most once an hour
def push_state():
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    with PUSH_LOCK:  # the key is saved the moment it is made: every subscription is bound to it
        try: p = json.loads((store.root()/"push.json").read_text())
        except (OSError, ValueError): push_save(p := dict(key=ec.generate_private_key(ec.SECP256R1()).private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode(), subs={}))
    key = serialization.load_pem_private_key(p["key"].encode(), None)
    return p, key, b64u(key.public_key().public_bytes(serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint))

def push_save(p):
    store.core.atomic_json(store.root()/"push.json", p)
    os.chmod(store.root()/"push.json", 0o600)

def subscribe(device, body):
    if urllib.parse.urlparse(endpoint := body["endpoint"]).scheme != "https": raise ValueError("A push endpoint is an https URL")
    with PUSH_LOCK:
        p, _, _ = push_state()
        push_save({**p, "subs": {**{k: v for k, v in p["subs"].items() if k != endpoint}, **({endpoint: dict(device=device, at=store.now(), keys=body.get("keys"))} if body.get("on") else {})}})

def seal(keys, text):
    """RFC 8291 aes128gcm: one record for the browser's key (p256dh) and secret (auth), from a fresh key pair and salt."""
    from cryptography.hazmat.primitives import hashes, hmac as mac, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    d = lambda v: base64.urlsafe_b64decode(v + "=" * (-len(v) % 4))
    h = lambda key, data: (m := mac.HMAC(key, hashes.SHA256()), m.update(data), m.finalize())[-1]
    ua, eph, salt = d(keys["p256dh"]), ec.generate_private_key(ec.SECP256R1()), os.urandom(16)
    me = eph.public_key().public_bytes(serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint)
    ikm = h(h(d(keys["auth"]), eph.exchange(ec.ECDH(), ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), ua))), b"WebPush: info\0" + ua + me + b"\1")
    prk = h(salt, ikm)
    return salt + (4096).to_bytes(4, "big") + bytes([len(me)]) + me + AESGCM(h(prk, b"Content-Encoding: aes128gcm\0\1")[:16]).encrypt(h(prk, b"Content-Encoding: nonce\0\1")[:12], text.encode() + b"\2", None)

def push_all(device=None):
    """Wake every subscribed browser of a device that is still allowed in (or only those of one device, for a test). A gone
    subscription (404, 410) is forgotten."""
    import urllib.request
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ec, utils
    with PUSH_LOCK:
        p, key, pub = push_state()
        subs, gone = {k: v for k, v in p["subs"].items() if v["device"] == "local" or v["device"] in SERVER["devices"]}, set()
        # a device showing orchestrate right now has the question on screen (and its toast): it gets no push, except a test
        for endpoint in [k for k, v in subs.items() if (v["device"] == device if device else v["device"] not in {who for who, _ in SERVER["shown"]})]:
            aud = "{0.scheme}://{0.netloc}".format(urllib.parse.urlparse(endpoint))
            if time.time() - JWTS.get((aud, pub), ("", 0))[1] > 3600:
                claims = f"{b64u(json.dumps(dict(typ='JWT', alg='ES256')).encode())}.{b64u(json.dumps(dict(aud=aud, exp=int(time.time())+43200, sub='https://github.com/RobertBiehl/convos')).encode())}"
                r, s = utils.decode_dss_signature(key.sign(claims.encode(), ec.ECDSA(hashes.SHA256())))
                JWTS[aud, pub] = (f"{claims}.{b64u(r.to_bytes(32, 'big') + s.to_bytes(32, 'big'))}", time.time())
            keys = subs[endpoint].get("keys")
            req = urllib.request.Request(endpoint, seal(keys, "needs") if keys else b"", {"Authorization": f"vapid t={JWTS[aud, pub][0]}, k={pub}", "TTL": "3600", "Urgency": "high", **({"Content-Encoding": "aes128gcm", "Content-Type": "application/octet-stream"} if keys else {})}, method="POST")
            try: (urllib.request.urlopen(req, timeout=15).close(), print(f"orchestrate: push sent to {SERVER['devices'].get(subs[endpoint]['device'], {}).get('name', subs[endpoint]['device'])}", file=sys.stderr))
            except urllib.error.HTTPError as error: (gone.add(endpoint) if error.code in (404, 410) else print(f"orchestrate: push failed: {error.code} {error.read()[:200]!r}", file=sys.stderr))
            except OSError as error: print(f"orchestrate: push failed: {error}", file=sys.stderr)
        if subs.keys() - gone != p["subs"].keys(): push_save({**p, "subs": {k: v for k, v in subs.items() if k not in gone}})

def version():
    """Changes when the server restarts or the web app's files change and have settled for 2s: open tabs reload in place, never mid-edit."""
    stats = [(p.name, (st := p.stat()).st_mtime_ns, st.st_size) for p in sorted(WEB.rglob("*")) if p.is_file()]
    if SERVER.get("version") and time.time() - max(m for _, m, _ in stats)/1e9 < 2: return SERVER["version"]
    SERVER["version"] = SERVER["boot"] + "-" + hashlib.sha256(json.dumps(stats).encode()).hexdigest()[:12]
    return SERVER["version"]

def summary(s):
    meta, eff = s["session"], store.effective(s)
    return dict(id=meta["id"], title=meta["title"], named=meta.get("named"), provider=meta["provider"], provider_session=meta.get("provider_session"), model=meta.get("model"), effort=meta.get("effort"), permission=meta.get("permission"), switching=runtime.switching(meta["id"], meta), agent=runtime.agent(meta["id"], meta), cwd=meta["cwd"], origin=meta["origin"], moved=meta.get("moved"), parent=meta.get("parent"), skills=meta.get("skills", []),
                status=store.status(s), counts=dict(collections.Counter(eff.values())), items=len(s["items"]), asks=len(store.open_asks(s)), pending=len(store.pending(s)),
                activity=s["activity"], runtime=s["runtime"], live=runtime.alive(meta["id"]) or channels.reachable(s), busy=runtime.busy(meta["id"]), closed=s["closed"], created=meta["created"], updated=s["updated"], seq=s["seq"], limit=transcripts.limit(meta), context=idle_view(meta), heard=len(transcripts.arrived(meta) or ()), unheard=runtime.unheard(meta["id"]), wake=channels.waking(meta),
                why=next((x["why"] for x in sorted(s["items"].values(), key=lambda x: x["updated"], reverse=True) if x["status"] == "blocked" and x.get("why") and not x.get("archived")), None))

def detail(s): return dict(s, attachments={k: store.typed(a) for k, a in s["attachments"].items() if not a["hash"] or store.body_path(a["hash"]).is_file()}, summary=summary(s), effective=store.effective(s), pending_ids=[p["id"] for p in store.pending(s)], received=None if (heard := transcripts.arrived(s["session"])) is None else sorted(heard), unread=sorted(store.unread(s, store.seen(s["session"]["id"]))))

def skills(cwd, provider="claude-code"):
    # Codex reads its own skills; Antigravity reads ~/.gemini/config/skills + .agents/skills; Claude Code's are also what Muse loads
    if provider == "antigravity":
        home = Path(os.environ.get("ANTIGRAVITY_CONFIG_DIR", Path.home()/".gemini"/"config"))
        cli_home = Path(os.environ.get("ANTIGRAVITY_APP_DATA_DIR", Path.home()/".gemini"/"antigravity-cli"))
        roots = [home/"skills", cli_home/"skills", *([Path(cwd)/".agents"/"skills", Path(cwd)/".agent"/"skills"] if cwd else [])]
        user_roots = (home/"skills", cli_home/"skills")
    else:
        home, project = (Path(os.environ.get("CODEX_HOME", Path.home()/".codex")), ".codex") if provider == "codex" else (Path(os.environ.get("CLAUDE_CONFIG_DIR", Path.home()/".claude")), ".claude")
        roots, user_roots = [home/"skills", *([Path(cwd)/project/"skills"] if cwd else [])], (home/"skills",)
    def meta(path):
        head = path.read_text(errors="replace")[:2000].split("---")
        fields = dict(re.findall(r"^(name|description):\s*(.+)$", head[1], re.M)) if len(head) > 2 else {}
        return dict(name=fields.get("name", path.parent.name).strip(), description=fields.get("description", "").strip()[:240], scope="user" if any(u in path.parents for u in user_roots) else "project")
    found = {m["name"]: m for r in roots if r.is_dir() for p in sorted(r.glob("*/SKILL.md")) for m in [meta(p)]}
    return sorted(found.values(), key=lambda m: (m["name"] != "orchestrate", m["name"]))

def dirs(prefix):
    path = Path(prefix or "~").expanduser()
    base, stem = (path, "") if prefix.endswith("/") or not prefix else (path.parent, path.name)
    if not base.is_dir(): return []
    try: return [str(p) for p in sorted(base.iterdir()) if p.is_dir() and not p.name.startswith(".") and p.name.lower().startswith(stem.lower())][:40]
    except OSError: return []

def collab():
    try: import ai_convos_collab as c
    except ImportError: return dict(available=False, rooms=[])
    bound, rooms = store.bindings(), []
    for room in c.config()["rooms"].values():
        try: state = c.snapshot(room)
        except (ValueError, OSError) as error:
            rooms.append(dict(id=room["id"], name=room["name"], scope=room["scope"], error=str(error)))
            continue
        members = [dict(name=m["name"], focus=m.get("focus"), active=m["active"], provider=m.get("provider"), report=m.get("report"), runtime=m.get("runtime"), orchestrate=bound.get(f"{m.get('provider')}:{m.get('session')}")) for m in state["members"].values() if m["name"] != "user"]
        recent = sorted(state["messages"].values(), key=lambda m: m["seq"])[-25:]
        rooms.append(dict(id=room["id"], name=room["name"], scope=room["scope"], goal=state["goal"], paused=state["paused"], direction=(state["direction"] or {}).get("summary"), members=members,
                          messages=[dict(id=m["id"], kind=m["kind"], sender=m["sender"], target=m.get("target"), summary=m.get("summary"), at=m["at"], request=m.get("request"), responses=m.get("responses")) for m in recent]))
    return dict(available=True, rooms=rooms)

def background(fn, *args):
    def run():
        try: fn(*args)
        except (ValueError, OSError, subprocess.SubprocessError, store.core.LockBusy) as error: print(f"orchestrate: {fn.__name__} {args[:1]}: {error}", file=sys.stderr)
    threading.Thread(target=run, daemon=True).start()

def image(f):
    """An image pasted or dropped into a comment: stored as a content-addressed archive body."""
    if not re.fullmatch(r"image/(png|jpeg|gif|webp|avif)", f["mime"]): raise ValueError(f"Only images can be attached to comments, not {f['mime'] or 'this file'}")
    blob, size = store.store_bytes(base64.b64decode(f["data"], validate=True))
    return dict(kind="image", name=re.sub(r"[^A-Za-z0-9._ -]", "_", f["name"])[:120] or "image", mime=f["mime"], size=size, hash=blob.name, url=None)

def act(body):
    sid, kind = body["session"], body["kind"]
    if kind == "comment":
        text, files = body["text"].strip(), [image(f) for f in body.get("files", [])]
        if not text and not files: raise ValueError("Write something or attach an image")
        s, e = store.emit(sid, "comment", "user", text, target=body.get("target"), reply_to=body.get("reply_to"), **({"files": files} if files else {}))
        if body.get("target"): store.mark_seen(sid, [body["target"]])
        background(runtime.deliver, sid)
        return dict(comment=e["comment"])
    if kind == "rename":
        if not 0 < len(title := " ".join(body["title"].split())) <= 200: raise ValueError("A session's name takes 1 to 200 characters")
        return (store.emit(sid, "meta", "user", changes=dict(title=title, named=store.now())), dict(ok=True, title=title))[1]
    if kind == "answer":
        if store.load(sid)["asks"][body["ask"]]["kind"] == "secret": raise ValueError("Enter credentials in their card: the values go to the keychain, never to the agent")
        s, e = store.emit(sid, "answer", "user", body.get("text", "").strip(), ask=body["ask"], choices=body.get("choices", []))
        if t := s["asks"][body["ask"]]["target"]: store.mark_seen(sid, [t])
        if s["asks"][body["ask"]]["kind"] != "permission": background(runtime.deliver, sid)
        return dict(ask=body["ask"])
    if kind == "dismiss":
        if store.load(sid)["asks"][body["ask"]]["kind"] == "permission": raise ValueError("Answer a permission request with Allow or Deny")
        s, e = store.emit(sid, "cancel", "user", ask=body["ask"])
        if t := s["asks"][body["ask"]]["target"]: store.mark_seen(sid, [t])
        background(runtime.deliver, sid)
        return dict(ask=body["ask"])
    if kind == "set":
        store.emit(sid, "update", "user", "", item=body["item"], changes=dict(status=body["status"]), description=False)
        store.mark_seen(sid, [body["item"]])
        return dict(item=body["item"])
    if kind == "archive":
        store.emit(sid, "archive", "user", items=body["items"], archived=bool(body["archived"]))
        return dict(items=body["items"])
    if kind in ("close", "reopen"):
        if kind == "close" and runtime.alive(sid): runtime.stop(sid)
        was = store.load(sid)["closed"]
        return dict(ok=True, **store.suspense(store.emit(sid, kind, "user")[0], was))
    # the follow-ups a close suspended, one row's or every one still ahead
    if kind == "restore":
        s = store.load(sid)
        for i in [body["item"]] if body.get("item") else [i for i, x in s["items"].items() if x.get("suspended")]: store.emit(sid, "update", "user", item=i, changes=dict(wake=store.restorable(s, i)), description=False)
        return dict(ok=True)
    if kind == "stop": return (runtime.stop(sid), dict(ok=True))[1]
    if kind == "compact": return (runtime.compact(sid, compact_order(sid)), dict(ok=True))[1]
    if kind == "resume":
        # a stopped agent cut off mid-turn is told to go on; one that ended between turns comes back idle without words (after a
        # reboot, say). A live agent (a lifted usage limit) and a Codex or Muse session, which runs only for words, always get them
        s = store.load(sid)
        rt, told = s["runtime"] or {}, "[orchestrate] The user resumed this session. Check your board (convos orchestrate show) and continue where you left off."
        background(runtime.start, sid, told if runtime.alive(sid) or s["session"]["provider"] in runtime.TURNS or rt.get("mid") or rt.get("state") == "working" else None)
        return dict(ok=True)
    if kind == "deliver": return dict(channel=runtime.deliver(sid))
    if kind == "launch": return dict(ok=start_result(sid, store.load(sid)["attachments"][body["attachment"]]))
    if kind == "permission": return dict(applies=runtime.permit(sid, body["permission"], bool(body.get("confirm"))))
    if kind == "tune": return dict(applies=runtime.tune(sid, body["model"], body.get("effort")))
    if kind == "restart": return dict(applies=runtime.restart(sid))
    if kind == "move": return (runtime.move(sid), dict(ok=True))[1]
    # a reset covers the user's whole Codex account; the deliver loop then sends what every Codex session held for the limit
    if kind == "codex_reset":
        if (outcome := runtime.use_codex_reset()) in ("reset", "nothingToReset"): carry_on("codex")
        return dict(outcome=outcome)
    # the user lifted a limit where orchestrate cannot (Claude has no reset it can redeem): that provider's held words go out
    if kind == "lifted":
        transcripts.release(provider := store.load(sid)["session"]["provider"])
        carry_on(provider)
        return dict(ok=True)
    raise ValueError(f"Unknown action {kind}")

def carry_on(provider):
    """After a reset of the provider's limit, each of its sessions started here whose last turn the limit stopped continues; one
    with words held for the limit gets those instead, from the deliver loop."""
    for sid in store.session_ids():
        if (s := store.peek(sid)) and not s["closed"] and (m := s["session"])["origin"] == "gui" and m["provider"] == provider and (transcripts.limit(m) or {}).get("released") and not runtime.alive(sid) and not store.pending(s):
            background(runtime.start, sid, "[orchestrate] The usage limit that stopped your last turn is lifted. Continue where you left off.")

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args): pass

    def handle(self):
        try: super().handle()
        except (ConnectionResetError, BrokenPipeError, TimeoutError): pass

    def send(self, code, body=b"", ctype="application/json", headers=()):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=True, separators=(",", ":")).encode()
        self.send_response(code)
        for k, v in [("Content-Type", ctype), ("Content-Length", str(len(data))), ("Cache-Control", "no-store"), ("X-Content-Type-Options", "nosniff"), ("Referrer-Policy", "no-referrer"), *headers]: self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def setup(self):
        if getattr(self.server, "lan", False):
            self.request.settimeout(15)
            self.request.do_handshake()
            self.request.settimeout(None)
        super().setup()

    @property
    def lan(self): return getattr(self.server, "lan", False)

    def cookie(self): return dict(p.strip().split("=", 1) for p in (self.headers.get("Cookie") or "").split(";") if "=" in p).get("orchestrate", "")

    def device(self):
        """The paired device a LAN request comes from, by its own key, or None (never paired, or disconnected since)."""
        did, _, secret = self.cookie().partition(".")
        d = SERVER["devices"].get(did)
        return did if d and secret and hmac.compare_digest(d["hash"], digest(secret)) else None

    def hosts(self):
        """The Host values this listener answers: loopback names, or the LAN address while the user keeps the LAN on, to private peers.
        A connection kept open from before the LAN was turned off or moved gets nothing."""
        if not self.lan: return {f"127.0.0.1:{SERVER['port']}", f"localhost:{SERVER['port']}"}
        return {f"{SERVER['lan_ip']}:{SERVER['port']}"} if SERVER["lan"] is self.server and ipaddress.ip_address(self.client_address[0]).is_private else set()

    def token(self): return (SERVER["lan_token"] if self.lan else SERVER["token"]) or ""

    def trusted(self):
        origin, hosts = self.headers.get("Origin"), self.hosts()
        if self.headers.get("Host") not in hosts or not (origin is None or origin in {f"{'https' if self.lan else 'http'}://{h}" for h in hosts}): return False
        if not self.lan: return bool(self.token()) and hmac.compare_digest(self.cookie(), self.token())
        if did := self.device(): SERVER["seen"][did] = (time.time(), self.client_address[0])
        return bool(did)

    def do_GET(self):
        url = urllib.parse.urlparse(self.path)
        query = dict(urllib.parse.parse_qsl(url.query))
        if self.headers.get("Host") not in self.hosts(): return self.send(421, {"error": "wrong host"})
        if url.path == "/" and "t" in query:
            # on the LAN a link pairs this device (one already paired keeps its key, whatever link it opens); here it is the session token
            if not self.lan: value = self.token() if self.token() and hmac.compare_digest(query["t"], self.token()) else None
            else: value = self.cookie() if self.device() else pair(query["t"], self.headers.get("User-Agent", ""), self.client_address[0])
            if not value: return self.send(403, b"This pairing link was used already, or is older than 15 minutes. On the computer, open Phones and tablets and scan the code it shows now.\n", "text/plain; charset=utf-8") if self.lan else self.send(403, {"error": "bad token"})
            return self.send(303, b"", "text/plain", [("Location", "/"), ("Set-Cookie", f"orchestrate={value}; HttpOnly; SameSite=Strict; Path=/; Max-Age=31536000{'; Secure' if self.lan else ''}")])
        if url.path in STATIC:
            path = WEB/STATIC[url.path]
            return self.send(200, path.read_bytes(), TYPES[path.suffix], [("Content-Security-Policy", "default-src 'self'; img-src 'self' data: blob:; style-src 'self' 'unsafe-inline'; frame-src 'self'; object-src 'self'")])
        if not self.trusted(): return self.send(401, {"error": "Open orchestrate with: convos orchestrate open"})
        try: self.route_get(url.path, query)
        except (BrokenPipeError, ConnectionResetError): pass
        except (ValueError, KeyError, OSError) as error: self.send(400, {"error": str(error)})

    def route_get(self, path, query):
        if path == "/api/sessions": return self.send(200, [summary(s) for sid in store.session_ids() if (s := store.peek(sid) or store.load(sid))])
        if m := re.fullmatch(r"/api/session/(o[0-9a-f]{11})", path): return self.send(200, detail(store.load(m[1])))
        if m := re.fullmatch(r"/api/session/(o[0-9a-f]{11})/move", path): return self.send(200, runtime.plan_move(store.load(m[1])))
        if m := re.fullmatch(r"/api/blob/([0-9a-f]{64})", path):
            blob = store.body_path(m[1])
            mime = query.get("mime", "")
            safe = SAFE_INLINE.match(mime)
            name = re.sub(r"[^A-Za-z0-9._ -]", "_", query.get("name", m[1]))[:120]
            ctype, size = mime if safe else "application/octet-stream", blob.stat().st_size
            headers = [("Content-Security-Policy", PAGE if mime == "text/html" else "sandbox"), ("Content-Disposition", f"{'inline' if safe else 'attachment'}; filename=\"{name}\""), ("Accept-Ranges", "bytes")]
            # byte ranges, so videos can seek and start before the whole file is read
            if not (r := re.fullmatch(r"bytes=(\d*)-(\d*)", self.headers.get("Range", ""))): return self.send(200, blob.read_bytes(), ctype, headers)
            start, end = (int(r[1]), min(int(r[2] or size-1), size-1)) if r[1] else (max(0, size-int(r[2])), size-1)
            if start > end: return self.send(416, b"", "text/plain", [("Content-Range", f"bytes */{size}")])
            with blob.open("rb") as f:
                f.seek(start)
                data = f.read(end-start+1)
            return self.send(206, data, ctype, [*headers, ("Content-Range", f"bytes {start}-{end}/{size}")])
        if path == "/api/meta": return self.send(200, dict(providers=runtime.providers(), home=str(Path.home()), image_limit=store.core.ATTACHMENT_LIMIT, body_limit=BODY_LIMIT, recent=sorted({store.peek(i)["session"]["cwd"] for i in store.session_ids() if store.peek(i)})[:30], order=order(), groups=groups(), settings=settings()))
        if path == "/api/skills": return self.send(200, skills(query.get("cwd"), query.get("provider") or "claude-code"))
        if path == "/api/dirs": return self.send(200, dirs(query.get("prefix", "")))
        if path == "/api/collab": return self.send(200, collab())
        if path == "/api/convos": return self.send(200, overview.overview(query.get("fresh") == "1"))
        if path == "/api/codex/resets": return self.send(200, runtime.codex_resets())
        if path == "/api/network": return self.send(200, network(not self.lan, self.lan and self.device()))
        if path == "/api/push": return self.send(200, dict(key=push_state()[2]))
        if path == "/ca.crt": return self.send(200, SERVER["ca"], "application/x-x509-ca-cert", [("Content-Disposition", 'attachment; filename="orchestrate-ca.crt"')]) if SERVER.get("ca") else self.send(404, {"error": "Turn on LAN first"})
        if path == "/api/logins": return self.send(200, dict(host=SERVER["host"], items=logins(query.get("status") == "1")))
        if path == "/api/credentials": return self.send(200, dict(account=getpass.getuser(), items=[dict(name=n, present=in_keychain(n), **m) for n, m in sorted(creds().items())]))
        if path == "/api/usage": return self.send(200, transcripts.usage(c["usage_share"]) if (c := settings())["usage"] else dict(limits=[], error=None))
        if path == "/api/stream": return self.stream(query.get("tab"))
        self.send(404, {"error": "not found"})

    def stream(self, tab):
        self.send_response(200)
        for k, v in (("Content-Type", "text/event-stream"), ("Cache-Control", "no-store"), ("Connection", "keep-alive")): self.send_header(k, v)
        self.end_headers()
        # an open stream is a connected client: the IDE counts this computer's tabs and shows each device as live
        who = self.device() if self.lan else "local"
        SERVER["live"][who] += 1
        try: self.events()
        finally: (SERVER["live"].subtract([who]), SERVER["shown"].discard((who, tab)))

    def events(self):
        seen, metas, beat, current, tick, sorted_as, grouped, spend, chosen = {}, {}, time.monotonic(), None, 0, None, None, None, None
        while True:
            events = []
            # a device's stream ends once the user disconnects it or turns the LAN off
            if tick % 4 == 0 and self.lan and not self.trusted(): return setattr(self, "close_connection", True)
            if tick % 4 == 0 and (v := version()) != current: (events.append(("version", v)), current := v)
            if (o := order()) != sorted_as: (events.append(("order", o)), sorted_as := o)
            if (g := groups()) != grouped: (events.append(("groups", g)), grouped := g)
            if tick % 4 == 0 and (c := settings()) != chosen: (events.append(("settings", c)), chosen := c)
            # the account's usage limits and each session's share of them, every 5s once they change (every second until they first arrive)
            if chosen["usage"] and tick % (20 if spend and spend["limits"] else 4) == 0 and (u := transcripts.usage(chosen["usage_share"])) != spend: (events.append(("usage", u)), spend := u)
            tick += 1
            for sid in store.session_ids():
                try: mtime = (store.sdir(sid)/"view.json").stat().st_mtime_ns
                except OSError: continue
                # a session changes with its board, when its provider's usage limit stops or releases it, and when its agent
                # receives the user's words (its transcript shows them), or turns out not to take them, and as its context fills
                meta = metas.get(sid)
                if seen.get(sid) != (mtime, meta and transcripts.limit(meta), meta and len(transcripts.arrived(meta) or ()), runtime.unheard(sid), meta and transcripts.context(meta)) and (s := store.peek(sid)):
                    metas[sid] = s["session"]
                    events.append(("session", out := summary(s)))
                    seen[sid] = (mtime, out["limit"], out["heard"], out["unheard"], out["context"])
            if not events and time.monotonic()-beat > 15: events.append(("ping", {}))
            if events:
                self.wfile.write("".join(f"event: {k}\ndata: {json.dumps(v, separators=(',', ':'))}\n\n" for k, v in events).encode())
                self.wfile.flush()
                beat = time.monotonic()
            time.sleep(0.25)

    def do_POST(self):
        if not self.trusted() or self.headers.get("X-Orchestrate") != "1": return self.send(401, {"error": "unauthorized"})
        try:
            if (n := int(self.headers.get("Content-Length", 0))) > BODY_LIMIT: return self.send(413, {"error": f"Too large: at most {BODY_LIMIT >> 20} MB per message"})
            body = json.loads(self.rfile.read(n) or b"{}")
            path = urllib.parse.urlparse(self.path).path
            if path == "/api/act": return self.send(200, act(body))
            if path == "/api/order":
                store.core.atomic_json(order_path(), [i for i in body["order"] if re.fullmatch(r"o[0-9a-f]{11}", i)])
                return self.send(200, dict(ok=True))
            if path == "/api/settings": return self.send(200, set_settings(body))
            if path == "/api/groups": return self.send(200, set_groups(body))
            if path == "/api/convos/sync": return self.send(200, overview.start_sync(bool(body.get("local_only"))))
            # who may reach this server is decided at the computer, never from the network it would open to
            if path == "/api/network": return self.send(403, {"error": "Change the network setting on the computer itself"}) if self.lan else (set_network(body), self.send(200, network(True)))[1]
            if path == "/api/credentials":
                by = SERVER["devices"].get(self.device(), {}).get("name", "a paired device") if self.lan else "this computer"
                return self.send(200, dict(ok=forget_credential(body["delete"])) if "delete" in body else dict(set=set_credentials(body["set"], by, body.get("session"), body.get("ask"))))
            if path == "/api/logins": return self.send(200, dict(ok=login(body)))
            # a test push to this device only, after a few seconds, so the user can leave the page before it arrives
            if path == "/api/push" and "report" in body: return (print(f"orchestrate: push on {SERVER['devices'].get(self.device(), {}).get('name', 'this computer')}: {str(body['report'])[:160]}", file=sys.stderr), self.send(200, dict(ok=True)))[1]
            # each tab says whether it is on screen, so a device looking at orchestrate is not woken by a push
            if path == "/api/push" and "visible" in body: return ((SERVER["shown"].add if body["visible"] else SERVER["shown"].discard)((self.device() if self.lan else "local", str(body["tab"]))), self.send(200, dict(ok=True)))[1]
            if path == "/api/push" and body.get("test"): return (threading.Timer(6, push_all, [self.device() if self.lan else "local"]).start(), self.send(200, dict(ok=True)))[1]
            if path == "/api/push": return (subscribe(self.device() if self.lan else "local", body), self.send(200, dict(ok=True)))[1]
            if path == "/api/seen":
                store.mark_seen(body["session"], [i for i in body["items"] if i in store.load(body["session"])["items"]])
                return self.send(200, dict(ok=True))
            if path == "/api/spawn": return self.send(200, dict(session=runtime.spawn(body.get("title", ""), body["cwd"], body["prompt"], body.get("model"), body.get("effort"), body.get("skills", []), body.get("permission"), body.get("parent"), body.get("provider") or "claude-code")))
            self.send(404, {"error": "not found"})
        except store.core.LockBusy as error:
            # another process has the archive open (DuckDB lets one writer in, and a reader blocks it): name it, keep serving
            pid = m[1] if (m := re.search(r"PID (\d+)", str(error))) else None
            what = subprocess.run(["ps", "-o", "command=", "-p", pid], capture_output=True, text=True).stdout.strip()[:90] if pid else ""
            self.send(503, {"error": f"Nothing was saved: another process has the Convos archive open{f' (PID {pid}: {what})' if what else ''}. Try again once it finishes."})
        except (ValueError, KeyError, OSError) as error: self.send(400, {"error": str(error)})

NOTIFY = ("input", "done", "failed", "closed")

def notify_parent(s, state):
    """A child session reached a state its parent should know about: say so in the parent's item thread."""
    meta = s["session"]
    psid, _, item = meta["parent"].partition(":")
    if psid not in store.session_ids(): return
    parent = store.load(psid)
    target = item if item in parent["items"] else None
    text = f"Child session {meta['id']} ({meta['title']!r}) is now {store.STATUS_LABEL.get(state, state)}. Inspect it with: convos orchestrate -s {meta['id']} show"
    store.emit(psid, "comment", "orchestrate", text, target=target, reply_to=None)
    background(runtime.deliver, psid)

def start_result(sid, a):
    """Start what an agent attached for the user: an app (or file) with open (xdg-open on Linux), a command in a new terminal
    window, run by the user's shell in the folder it was attached from. On macOS a .command file needs no permission to control
    Terminal; on Linux the script goes straight to a terminal emulator, since xdg-open would hand it to a text editor."""
    if a["kind"] != "app": raise ValueError(f"{a['id']} is not an app or command")
    if a["path"] and not Path(a["path"]).exists(): raise ValueError(f"{a['path']} no longer exists")
    shell = os.environ.get("SHELL", "/bin/zsh")
    if not a["path"]:
        store.core.secure_dir((path := store.sdir(sid)/"launch"/f"{a['id']}.command").parent)
        # macOS Terminal keeps the window after the command ends; a Linux terminal closes it, so hand over to an interactive shell
        tail = "" if sys.platform == "darwin" else f"exec {shlex.quote(shell)} -i\n"
        path.write_text(f"#!{shell} -il\ncd {shlex.quote(a['cwd'])} && {a['run']}\n{tail}")
        path.chmod(0o700)
    if not a["path"] and sys.platform != "darwin":
        # xdg-open hands a script to its text editor, so start it in a terminal instead
        if not (argv := linux_terminal(str(path))): raise ValueError("No terminal emulator found (tried xdg-terminal-exec, x-terminal-emulator, gnome-terminal, konsole, xterm)")
        subprocess.Popen(argv, cwd=a["cwd"] if Path(a["cwd"]).is_dir() else None, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        return True
    opener = "open" if sys.platform == "darwin" else "xdg-open"
    if (done := subprocess.run([opener, a["path"] or str(path)], capture_output=True, text=True, timeout=30)).returncode: raise ValueError(f"{opener} failed: {done.stderr.strip()}")
    return True

def linux_terminal(script):
    """The command line that runs script in a new terminal window, from the first terminal emulator installed."""
    for name, *flags in (["xdg-terminal-exec"], ["x-terminal-emulator", "-e"], ["gnome-terminal", "--"], ["konsole", "-e"], ["xterm", "-e"]):
        if exe := shutil.which(name): return [exe, *flags, script]
    return None

NUDGED, IDLED = set(), set()

# Claude Code compacts a conversation left idle only in its own terminal, never in the sessions started here (claude -p, entrypoint
# sdk-cli), so the pump sends their /compact itself: once per idle spell, from minute IDLE after the last reply until the one-hour
# prompt cache that reply wrote expires (later the compaction would cost what the next message costs), never while a usage limit holds,
# nor (idle_skip_full) while the 5-hour limit is 90 % full: Anthropic is asked for that only with the usage limits on
def full():
    if not (on := settings())["idle_skip_full"] or not on["usage"]: return False
    return any(l["group"] == "session" and l["percent"] >= 90 and l["resets"] and store.secs(l["resets"]) < 0 for l in transcripts.usage(False)["limits"] or [])

def idle_due(sid, s):
    meta = s["session"]
    if s["closed"] or meta["origin"] != "gui" or meta["provider"] != "claude-code" or not settings()["idle_compact"]: return False
    if not (c := transcripts.context(meta)) or not c.get("hour") or c["used"] is None or c["idle"] is None or c["compacts"] is None or c["used"] < c["idle"]: return False
    return c["idle_after"] <= store.secs(c["at"]) < 3600 and (sid, c["at"]) not in IDLED and not runtime.busy(sid) and not transcripts.holding(meta) and not transcripts.limit(meta) and not full()

def idle_compact(sid, at):
    IDLED.add((sid, at))  # one try per idle spell: a refusal is printed once, never retried in a loop
    runtime.compact(sid, compact_order(sid))
    print(f"orchestrate: {sid} compacts, idle since {at} with its prompt cache about to expire", file=sys.stderr)

def compact_order(sid):
    """/compact, with a focus line naming the board's open rows and questions (compact_focus): Claude writes the summary as ever,
    and the work still to do survives it with its ids."""
    s = store.load(sid)
    if not settings()["compact_focus"]: return "/compact"
    eff, top = store.effective(s), lambda i: top(s["items"][i["parent"]]) if i["parent"] else i
    rows = [i for i in s["items"].values() if eff[i["id"]] not in ("done", "skipped") and not top(i).get("archived")]
    if not rows: return "/compact"
    asks = [a["id"] for a in store.open_asks(s)]
    return ("/compact Keep in view what the open rows on this session's orchestrate board need (what is left, decisions, ids): "
            + "; ".join(f'{i["id"]} "{" ".join(i["title"].split())[:80]}"' for i in rows[:15]) + (f" and {len(rows)-15} more" if len(rows) > 15 else "")
            + (f". Open questions: {', '.join(asks)}" if asks else "") + ". Finished work may be summarized briefly.")

def idle_view(meta):
    """The context bar's view: a session started here is compacted when idle only while idle_compact is on and its last request
    wrote the one-hour cache, so otherwise its bar shows no idle compaction."""
    c = transcripts.context(meta)
    return c if not c or meta["origin"] != "gui" or (settings()["idle_compact"] and c.get("hour")) else {**c, "idle": None}

def nudge(sid, items):
    """An agent learns of a lapsed ETA on its next command; one sitting idle past it gets this notice, once per ETA, like the user's words."""
    s = store.load(sid)
    for i in [i for i in items if i in store.lapsed(s)]:
        x = s["items"][i]
        text = f"{i} ({x['title']!r}) passed its ETA ({store.clock(x['eta'])}). Finish it, or give it a new one: convos orchestrate set {i} --eta 30m"
        store.emit(sid, "comment", "orchestrate", text, target=i, reply_to=None, notice=f"eta:{i}:{x['eta']}")
    runtime.deliver(sid)

def wake_items(sid, due):
    for i, w in due:
        store.emit(sid, "comment", "orchestrate", f"Scheduled follow-up for {i} ({w['at']}). Recheck what changed.", target=i, reply_to=None, wake=w, notice=f"wake:{i}:{w['at']}")

# an owner action given --expires closes at that time if still open, in a closed session too, without a turn of its agent; the agent is
# told with a notice on its row, and nothing brings the action back
def expire(sid, asks):
    for q in asks:
        a = store.load(sid)["asks"][q]
        store.emit(sid, "cancel", "orchestrate", ask=q, expired=True)
        store.emit(sid, "comment", "orchestrate", f"{q} expired at {store.clock(a['expires'])} before the user marked it Done ({a['text']!r}). It is closed and cannot be done any more; ask again with a new deadline only if it still matters.", target=a["target"], reply_to=None, notice=f"expired:{q}")
    if not store.load(sid)["closed"]: runtime.deliver(sid)

def expiring(s): return [a["id"] for a in s["asks"].values() if a["answer"] is None and a["cancelled"] is None and a.get("expires") and a["expires"] <= store.now()]

def due_wakes(s):
    return [(i, w) for i, x in s["items"].items() if (w := x.get("wake")) and "at" in w and w["at"] <= store.now()]

def retry_delivery(sid, s):
    if not (pending := store.pending(s)) or transcripts.holding(s["session"]): return False
    if s["session"]["origin"] != "gui": return channels.reachable(s)
    # A local signal can arrive with the server down. Route it here, never from a producer process.
    follow = any((p.get("notice") or "").startswith(("signal:", "wake:")) for p in pending)
    # an agent that could not start tries again once its tool and folder are there, and not before
    if (s["runtime"] or {}).get("error") and not runtime.alive(sid): return runtime.startable(s["session"])
    return transcripts.limit(s["session"]) or (follow and not runtime.busy(sid))

def pump():
    """Retry delivery to joined sessions, tell parents about their children, and keep managed runtime truthful."""
    last, recover_at, net_at = {sid: store.status(s) for sid in store.session_ids() if (s := store.peek(sid))}, 0, 0
    asked = {(sid, a["id"]) for sid in store.session_ids() if (s := store.peek(sid)) for a in store.open_asks(s)}
    while True:
        # the LAN listener follows this computer's address: a new Wi-Fi or DHCP lease moves it, losing the network stops it
        if time.monotonic() >= net_at: (net_at := time.monotonic()+15, lan_listen())
        # startup's archive work runs here, so the IDE serves even while another process holds the archive;
        # a held archive makes each try wait 30 s, so retry once a minute rather than starve the IDE's own writes
        if recover_at is not None and time.monotonic() >= recover_at:
            try:
                store.recover()
                recover_at = None
            except store.core.LockBusy as error:
                recover_at = time.monotonic()+60
                print(f"orchestrate: startup waits for the archive: {str(error)[:200]}", file=sys.stderr)
        # agents outlive a server restart: pick them up again, and record the ones that ended. Whatever may wait (on the archive,
        # on an agent) runs in the background, one run at a time per job, so this loop never stops for one session
        runtime.once("reconcile", runtime.reconcile)
        runtime.stuck()
        time.sleep(3)
        # a new question or request for the user wakes their phones; one already open never does again
        now_asked = {(sid, a["id"]) for sid in store.session_ids() if (s := store.peek(sid)) and not s["closed"] for a in store.open_asks(s)}
        if now_asked - asked: background(push_all)
        asked = now_asked
        for sid in store.session_ids():
            s = store.peek(sid)
            if s and (state := store.status(s)) != last.get(sid):
                if s["session"].get("parent") and state in NOTIFY and sid in last: background(notify_parent, s, state)
                last[sid] = state
            if s and s["closed"] and runtime.alive(sid) and not runtime.busy(sid): runtime.once(f"stop {sid}", runtime.stop, sid)
            if s: runtime.listen(sid, s["session"])
            if s and not s["closed"] and (due := due_wakes(s)): runtime.once(f"wake {sid}", wake_items, sid, due)
            if s and idle_due(sid, s): runtime.once(f"idle compact {sid}", idle_compact, sid, transcripts.context(s["session"])["at"])
            if s and (gone := expiring(s)): runtime.once(f"expire {sid}", expire, sid, gone)
            if s and not s["closed"] and (late := [i for i in store.lapsed(s) if (sid, i, s["items"][i]["eta"]) not in NUDGED]):
                NUDGED.update((sid, i, s["items"][i]["eta"]) for i in late)
                background(nudge, sid, late)
            # Anthropic reports a Claude limit lifted before its notice's time (asked only with Settings > Usage limits on): held words go out
            if s and not s["closed"] and s["session"]["provider"] == "claude-code" and store.pending(s) and transcripts.holding(s["session"]) and settings()["usage"] and transcripts.lifted(s["session"]):
                transcripts.release("claude-code")
                print(f"orchestrate: Anthropic reports the Claude usage limit lifted; {sid}'s held words go out", file=sys.stderr)
            # words held for a usage limit go out once it resets; joined sessions get every word their channel can take
            if s and not s["closed"] and retry_delivery(sid, s):
                runtime.once(f"deliver {sid}", runtime.deliver, sid)

def free_port(preferred, wait=6):
    """The preferred port keeps open tabs working across restarts; wait briefly for a predecessor to release it."""
    deadline = time.monotonic()+wait
    while True:
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                probe.bind(("127.0.0.1", preferred))
                return preferred
            except OSError:
                if time.monotonic() > deadline:
                    probe.bind(("127.0.0.1", 0))
                    return probe.getsockname()[1]
        time.sleep(0.25)

def serve(port=7311, open_browser=True):
    runtime.login_path()
    store.core.secure_dir(store.root())
    try: token = json.loads(info_path().read_text())["token"]
    except (OSError, ValueError, KeyError): token = secrets.token_urlsafe(24)
    SERVER.update(token=token, port=free_port(port))
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", SERVER["port"]), Handler)
    httpd.daemon_threads = True
    store.core.atomic_json(info_path(), dict(pid=os.getpid(), port=SERVER["port"], token=SERVER["token"]))
    os.chmod(info_path(), 0o600)
    SERVER.update(lan_on=(net := net_settings())["lan"], lan_token=net["token"], lan_token_at=net["token_at"], devices=net["devices"], host=subprocess.run(["scutil", "--get", "ComputerName"], capture_output=True, text=True).stdout.strip() or socket.gethostname())
    lan_listen()
    if SERVER["lan_ip"]: print(f"Orchestrate also on the home network at https://{SERVER['lan_ip']}:{SERVER['port']}/ (pair a phone from the IDE)", flush=True)
    # `kill -USR1 PID` prints every thread's stack to the server log: what a stalled server waits on
    faulthandler.register(signal.SIGUSR1, all_threads=True)
    threading.Thread(target=pump, daemon=True, name="orchestrate-pump").start()
    url = f"http://127.0.0.1:{SERVER['port']}/?t={SERVER['token']}"
    print(f"Orchestrate at {url}", flush=True)
    if open_browser: webbrowser.open(url)
    try: httpd.serve_forever()
    finally:
        for sid in list(runtime.PROCS): runtime.stop(sid)

def running():
    try: data = json.loads(info_path().read_text())
    except (OSError, ValueError): return None
    try:
        with socket.create_connection(("127.0.0.1", data["port"]), timeout=0.5): return data
    except OSError: return None

def launch(port=7311):
    """Open the IDE, starting a detached server when none is running."""
    if not (data := running()):
        log = open(store.core.secure_dir(store.root())/"server.log", "ab")  # first launch: the root does not exist yet
        subprocess.Popen([sys.executable, "-m", "ai_convos_orchestrate.server", str(port)], stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
        deadline = time.monotonic()+20
        while not (data := running()) and time.monotonic() < deadline: time.sleep(0.2)
        if not data: raise ValueError(f"The orchestrate server did not start; see {store.root()/'server.log'}")
    url = f"http://127.0.0.1:{data['port']}/?t={data['token']}"
    webbrowser.open(url)
    return url

def request(path, body):
    """Agents use the running server for actions that need the runtime (spawning child sessions)."""
    import urllib.request
    if not (data := running()): raise ValueError("The orchestrate IDE server is not running; ask the user to run: convos orchestrate open")
    req = urllib.request.Request(f"http://127.0.0.1:{data['port']}{path}", json.dumps(body).encode(), {"Content-Type": "application/json", "X-Orchestrate": "1", "Cookie": f"orchestrate={data['token']}", "Host": f"127.0.0.1:{data['port']}"})
    try:
        with urllib.request.urlopen(req, timeout=30) as response: return json.loads(response.read())
    except urllib.error.HTTPError as error: raise ValueError(json.loads(error.read()).get("error", str(error)))

if __name__ == "__main__":
    from ai_convos import cli
    serve(int(sys.argv[1]) if len(sys.argv) > 1 else 7311, open_browser=False)

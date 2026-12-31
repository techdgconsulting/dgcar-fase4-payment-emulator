"""Provedor de pagamentos simulado. Não realiza transações financeiras."""
import hashlib
import hmac
import json
import os
import sqlite3
import threading
import time
import urllib.error
import urllib.request
import uuid
import psycopg
from psycopg.rows import tuple_row
from decimal import Decimal, InvalidOperation
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


class Store:
    def __init__(self, path):
        self.path = path
        if self.is_postgres:
            with self.connect() as db:
                db.execute('''CREATE TABLE IF NOT EXISTS payments (
                    id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE,
                    request TEXT NOT NULL, response TEXT NOT NULL)''')
                db.execute('''CREATE TABLE IF NOT EXISTS outbox (
                    id TEXT PRIMARY KEY, payment_id TEXT NOT NULL UNIQUE,
                    payload TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt DOUBLE PRECISION NOT NULL DEFAULT 0,
                    delivered BOOLEAN NOT NULL DEFAULT FALSE,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
                    FOREIGN KEY(payment_id) REFERENCES payments(id))''')
        else:
            with self.connect() as db:
                db.executescript('''
                  PRAGMA journal_mode=WAL;
                  CREATE TABLE IF NOT EXISTS payments (
                    id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL UNIQUE,
                    request TEXT NOT NULL, response TEXT NOT NULL);
                  CREATE TABLE IF NOT EXISTS outbox (
                    id TEXT PRIMARY KEY, payment_id TEXT NOT NULL UNIQUE,
                    payload TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt REAL NOT NULL DEFAULT 0, delivered INTEGER NOT NULL DEFAULT 0,
                    FOREIGN KEY(payment_id) REFERENCES payments(id));
                ''')

    @property
    def is_postgres(self):
        return self.path.startswith(('postgres://', 'postgresql://'))

    @contextmanager
    def connect(self):
        if self.is_postgres:
            with psycopg.connect(self.path, row_factory=tuple_row) as db:
                yield PostgresConnection(db)
            return
        db = sqlite3.connect(self.path, timeout=10)
        try:
            db.execute('PRAGMA foreign_keys=ON')
            with db:
                yield db
        finally:
            db.close()

    def create(self, key, data):
        if not isinstance(key, str) or not 1 <= len(key) <= 64:
            raise ValueError('Chave de idempotência inválida')
        if not isinstance(data, dict) or set(data) != {'external_reference', 'transaction_amount', 'simulation_result'}:
            raise ValueError('Corpo inválido')
        reference = str(uuid.UUID(data['external_reference']))
        if isinstance(data['transaction_amount'], bool):
            raise ValueError('Valor inválido')
        try:
            amount = Decimal(str(data['transaction_amount']))
            if not amount.is_finite() or amount <= 0 or amount > Decimal('999999999999.99') or amount.as_tuple().exponent < -2:
                raise ValueError('Valor inválido')
            amount = str(amount.quantize(Decimal('0.01')))
        except (InvalidOperation, TypeError):
            raise ValueError('Valor inválido')
        result = data['simulation_result']
        if result not in ('approved', 'rejected'):
            raise ValueError('Resultado inválido')
        normalized = json.dumps({'external_reference': reference, 'transaction_amount': amount, 'simulation_result': result}, sort_keys=True, separators=(',', ':'))
        with self.connect() as db:
            if self.is_postgres:
                db.execute('SELECT pg_advisory_xact_lock(hashtext(?))', (key,))
            else:
                db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT request,response FROM payments WHERE idempotency_key=?', (key,)).fetchone()
            if row:
                if row[0] != normalized:
                    raise Conflict('Chave já usada com outro pagamento')
                return False, json.loads(row[1])
            payment_id, event_id = str(uuid.uuid4()), str(uuid.uuid4())
            response = {'id': payment_id, 'external_reference': reference, 'transaction_amount': amount, 'status': result}
            payload = {'id': event_id, 'type': 'payment', 'action': 'payment.updated', 'data': {'id': payment_id}, 'external_reference': reference, 'transaction_amount': amount, 'status': result}
            db.execute('INSERT INTO payments VALUES (?,?,?,?)', (payment_id, key, normalized, json.dumps(response)))
            db.execute('INSERT INTO outbox(id,payment_id,payload) VALUES (?,?,?)', (event_id, payment_id, json.dumps(payload, separators=(',', ':'))))
            return True, response

    def get(self, payment_id):
        with self.connect() as db:
            row = db.execute('SELECT response FROM payments WHERE id=?', (payment_id,)).fetchone()
            return json.loads(row[0]) if row else None

    def deliver_one(self, url, secret):
        # BEGIN IMMEDIATE serializa entregas; a transação é mantida durante a chamada.
        with self.connect() as db:
            if self.is_postgres:
                row = db.execute('''SELECT id,payload,attempts FROM outbox
                    WHERE delivered=FALSE AND next_attempt<=?
                    ORDER BY created_at,id LIMIT 1 FOR UPDATE SKIP LOCKED''', (time.time(),)).fetchone()
            else:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute('SELECT id,payload,attempts FROM outbox WHERE delivered=0 AND next_attempt<=? ORDER BY rowid LIMIT 1', (time.time(),)).fetchone()
            if not row:
                return False
            event_id, payload, attempts = row
            raw = payload.encode('utf-8')
            signature = hmac.new(secret.encode('utf-8'), raw, hashlib.sha256).hexdigest()
            request = urllib.request.Request(url, data=raw, method='POST', headers={'Content-Type': 'application/json', 'X-DGCar-Event-Id': event_id, 'X-DGCar-Signature': 'sha256=' + signature})
            try:
                opener = urllib.request.build_opener(NoRedirect())
                with opener.open(request, timeout=3) as response:
                    success = 200 <= response.status < 300
            except (OSError, urllib.error.URLError, ValueError):
                success = False
            db.execute('UPDATE outbox SET attempts=?,delivered=?,next_attempt=? WHERE id=?', (attempts + 1, success, time.time() + min(2 ** min(attempts, 6), 60), event_id))
            return True


class PostgresConnection:
    def __init__(self, connection):
        self.connection = connection

    def execute(self, query, parameters=()):
        return self.connection.execute(query.replace('?', '%s'), parameters)


class Conflict(Exception):
    pass


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def handler(store, token, worker=None):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def reply(self, code, payload):
            raw = json.dumps(payload).encode('utf-8')
            self.send_response(code)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Cache-Control', 'no-store')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def authenticated(self):
            authorization = self.headers.get('Authorization', '')
            return hmac.compare_digest(authorization.encode(), ('Bearer ' + token).encode())

        def do_POST(self):
            if not self.authenticated():
                return self.reply(401, {'error': 'unauthorized'})
            if self.path != '/v1/payments':
                return self.reply(404, {'error': 'not_found'})
            try:
                if self.headers.get_content_type() != 'application/json':
                    return self.reply(415, {'error': 'invalid_content_type'})
                if len(self.headers.get_all('X-Idempotency-Key', [])) != 1:
                    raise ValueError('Chave inválida')
                length = int(self.headers.get('Content-Length', '-1'))
                if length < 0 or length > 4096:
                    raise ValueError('Tamanho inválido')
                def pairs(items):
                    result = {}
                    for key, value in items:
                        if key in result:
                            raise ValueError('Campo repetido')
                        result[key] = value
                    return result
                data = json.loads(self.rfile.read(length), object_pairs_hook=pairs)
                created, payment = store.create(self.headers.get('X-Idempotency-Key'), data)
                return self.reply(201 if created else 200, payment)
            except Conflict:
                return self.reply(409, {'error': 'idempotency_key_already_used'})
            except (ValueError, TypeError, KeyError, AttributeError):
                return self.reply(400, {'error': 'invalid_request'})
            except (sqlite3.Error, psycopg.Error):
                return self.reply(503, {'error': 'unavailable'})

        def do_GET(self):
            if self.path in ('/live', '/ready'):
                alive = worker is not None and worker.is_alive()
                if alive and self.path == '/ready':
                    try:
                        with store.connect() as db:
                            db.execute('SELECT 1 FROM payments LIMIT 1').fetchone()
                            db.execute('SELECT 1 FROM outbox LIMIT 1').fetchone()
                    except (sqlite3.Error, psycopg.Error):
                        alive = False
                return self.reply(200 if alive else 503, {'status': 'ok' if alive else 'unavailable'})
            if not self.authenticated():
                return self.reply(401, {'error': 'unauthorized'})
            if not self.path.startswith('/v1/payments/'):
                return self.reply(404, {'error': 'not_found'})
            payment = store.get(self.path[len('/v1/payments/'):])
            return self.reply(200, payment) if payment else self.reply(404, {'error': 'not_found'})
    return Handler


def main():
    token, secret = os.environ['PAYMENT_API_TOKEN'], os.environ['PAYMENT_WEBHOOK_SECRET']
    url = os.environ['PAYMENT_WEBHOOK_URL']
    parsed = urlparse(url)
    if len(token) < 32 or len(secret) < 32 or parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password or parsed.fragment:
        raise ValueError('Configuração inválida')
    store = Store(os.environ.get('PAYMENT_DATABASE_URL', os.environ.get('PAYMENT_DB', 'payments.sqlite3')))
    def worker():
        while True:
            try:
                if not store.deliver_one(url, secret):
                    time.sleep(1)
            except (sqlite3.Error, psycopg.Error):
                time.sleep(1)
    worker_thread = threading.Thread(target=worker, daemon=True)
    worker_thread.start()
    ThreadingHTTPServer((os.environ.get('PAYMENT_BIND', '127.0.0.1'), int(os.environ.get('PAYMENT_PORT', '8090'))), handler(store, token, worker_thread)).serve_forever()


if __name__ == '__main__':
    main()

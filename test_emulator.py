import hashlib
import hmac
import json
import os
import sqlite3
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
import uuid
import psycopg
from psycopg import sql
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

import emulator
from emulator import PostgresConnection, Store, handler


class PostgresAdapterTest(unittest.TestCase):
    def test_dsn_selects_postgres_and_adapter_translates_placeholders(self):
        postgres_store = Store.__new__(Store)
        postgres_store.path = 'postgresql://user:password@localhost/payments'
        sqlite_store = Store.__new__(Store)
        sqlite_store.path = 'payments.sqlite3'
        self.assertTrue(postgres_store.is_postgres)
        self.assertFalse(sqlite_store.is_postgres)

        connection = mock.Mock()
        adapter = PostgresConnection(connection)
        adapter.execute('SELECT id FROM payments WHERE idempotency_key=?', ('key',))
        connection.execute.assert_called_once_with(
            'SELECT id FROM payments WHERE idempotency_key=%s', ('key',))


class EmulatorTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(os.path.join(self.tmp.name, 'test.sqlite3'))
        self.token = 't' * 32
        self.secret = 's' * 32
        self.default_key = str(uuid.uuid4())
        self.api = ThreadingHTTPServer(('127.0.0.1', 0), handler(self.store, self.token))
        self.thread = threading.Thread(target=self.api.serve_forever, daemon=True)
        self.thread.start()
        self.url = 'http://127.0.0.1:' + str(self.api.server_port) + '/v1/payments'
        self.data = {'external_reference': str(uuid.uuid4()), 'transaction_amount': '100.50', 'simulation_result': 'approved'}

    def tearDown(self):
        self.api.shutdown()
        self.api.server_close()
        self.thread.join()
        self.tmp.cleanup()

    def post(self, body, key=None, token=None):
        key = key or self.default_key
        req = urllib.request.Request(self.url, data=json.dumps(body).encode(), method='POST', headers={'Authorization': 'Bearer ' + (token or self.token), 'Content-Type': 'application/json', 'X-Idempotency-Key': key})
        try:
            with urllib.request.urlopen(req) as r:
                return r.status, json.load(r)
        except urllib.error.HTTPError as r:
            return r.code, json.load(r)

    def test_idempotency_and_authentication(self):
        status, first = self.post(self.data)
        self.assertEqual(status, 201)
        status, second = self.post(self.data)
        self.assertEqual((status, second), (200, first))
        self.assertEqual(self.post({**self.data, 'transaction_amount': '1.00'})[0], 409)
        self.assertEqual(self.post(self.data, token='incorrect')[0], 401)
        with self.store.connect() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM payments').fetchone()[0], 1)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 1)

    def test_health_distinguishes_worker_and_database(self):
        worker = mock.Mock()
        worker.is_alive.return_value = True
        server = ThreadingHTTPServer(('127.0.0.1', 0), handler(self.store, self.token, worker))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = 'http://127.0.0.1:' + str(server.server_port)
        def status(path):
            try:
                with urllib.request.urlopen(base + path) as response:
                    return response.status
            except urllib.error.HTTPError as error:
                return error.code
        try:
            self.assertEqual(status('/live'), 200)
            self.assertEqual(status('/ready'), 200)
            with mock.patch.object(self.store, 'connect', side_effect=sqlite3.OperationalError('test')):
                self.assertEqual(status('/live'), 200)
                self.assertEqual(status('/ready'), 503)
            worker.is_alive.return_value = False
            self.assertEqual(status('/live'), 503)
            self.assertEqual(status('/ready'), 503)
            self.assertEqual(status('/v1/payments/test'), 401)
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_webhook_retry_and_signature(self):
        received = []
        secret = self.secret
        class Receiver(BaseHTTPRequestHandler):
            def do_POST(self):
                raw = self.rfile.read(int(self.headers['Content-Length']))
                received.append((raw, self.headers['X-DGCar-Signature'], self.headers['X-DGCar-Event-Id']))
                self.send_response(503 if len(received) == 1 else 204)
                self.end_headers()
            def log_message(self, fmt, *args):
                pass
        receiver = ThreadingHTTPServer(('127.0.0.1', 0), Receiver)
        thread = threading.Thread(target=receiver.serve_forever, daemon=True)
        thread.start()
        try:
            status, payment = self.post({**self.data, 'simulation_result': 'rejected'})
            self.assertEqual((status, payment['status']), (201, 'rejected'))
            url = 'http://127.0.0.1:' + str(receiver.server_port) + '/webhook'
            self.assertTrue(self.store.deliver_one(url, secret))
            with self.store.connect() as db:
                db.execute('UPDATE outbox SET next_attempt=0')
            self.assertTrue(self.store.deliver_one(url, secret))
            self.assertFalse(self.store.deliver_one(url, secret))
            self.assertEqual(received[0], received[1])
            raw, signature, event_id = received[0]
            self.assertEqual(signature, 'sha256=' + hmac.new(secret.encode(), raw, hashlib.sha256).hexdigest())
            self.assertEqual(json.loads(raw)['data']['id'], payment['id'])
            self.assertEqual(json.loads(raw)['id'], event_id)
        finally:
            receiver.shutdown()
            receiver.server_close()
            thread.join()

    def test_invalid_values(self):
        for amount in ('0', '-1', 'NaN', '1.001', 'Infinity'):
            self.assertEqual(self.post({**self.data, 'transaction_amount': amount}, key=str(uuid.uuid4()))[0], 400)

    def test_validacao_de_dados_e_persistencia_apos_rejeicao(self):
        invalidos = [
            ('', self.data), ('x' * 65, self.data), ('chave', []),
            ('chave', {**self.data, 'extra': True}),
            ('chave', {**self.data, 'transaction_amount': True}),
            ('chave', {**self.data, 'transaction_amount': 'inválido'}),
            ('chave', {**self.data, 'simulation_result': 'pending'}),
            ('chave', {**self.data, 'external_reference': 'não-é-uuid'}),
        ]
        for chave, corpo in invalidos:
            with self.subTest(chave=chave, corpo=corpo):
                with self.assertRaises((ValueError, TypeError, AttributeError)):
                    self.store.create(chave, corpo)
        with self.store.connect() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM payments').fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM outbox').fetchone()[0], 0)

    def test_consulta_e_erros_da_api(self):
        status, payment = self.post(self.data)
        self.assertEqual(status, 201)

        def requisicao(url, token=None, method='GET', body=None, headers=None):
            cabecalhos = dict(headers or {})
            if token is not None:
                cabecalhos['Authorization'] = 'Bearer ' + token
            req = urllib.request.Request(url, data=body, method=method, headers=cabecalhos)
            try:
                with urllib.request.urlopen(req) as response:
                    return response.status, json.load(response)
            except urllib.error.HTTPError as response:
                return response.code, json.load(response)

        self.assertEqual(requisicao(self.url + '/' + payment['id'], self.token), (200, payment))
        self.assertEqual(requisicao(self.url + '/inexistente', self.token)[0], 404)
        self.assertEqual(requisicao(self.url + '/' + payment['id'])[0], 401)
        self.assertEqual(requisicao(self.url, self.token)[0], 404)
        self.assertEqual(requisicao(self.url + '/outra', self.token, 'POST', b'{}')[0], 404)
        self.assertEqual(requisicao(self.url, self.token, 'POST', b'{}', {'Content-Type': 'text/plain'})[0], 415)
        self.assertEqual(requisicao(self.url, self.token, 'POST', b'{}', {'Content-Type': 'application/json'})[0], 400)
        repetido = b'{"external_reference":"a","external_reference":"b"}'
        self.assertEqual(requisicao(self.url, self.token, 'POST', repetido, {'Content-Type': 'application/json', 'X-Idempotency-Key': 'outra'})[0], 400)
        with mock.patch.object(self.store, 'create', side_effect=sqlite3.OperationalError('banco indisponível')):
            self.assertEqual(self.post(self.data, key='nova')[0], 503)

    def test_webhook_nao_segue_redirecionamento_e_mantem_pendente(self):
        visitas = []
        class Receiver(BaseHTTPRequestHandler):
            def do_POST(self):
                visitas.append(self.path)
                self.send_response(302)
                self.send_header('Location', '/destino')
                self.end_headers()
            def log_message(self, fmt, *args):
                pass
        receiver = ThreadingHTTPServer(('127.0.0.1', 0), Receiver)
        thread = threading.Thread(target=receiver.serve_forever, daemon=True)
        thread.start()
        try:
            self.post(self.data)
            url = 'http://127.0.0.1:' + str(receiver.server_port) + '/webhook'
            with mock.patch.object(emulator.time, 'time', return_value=1000):
                self.assertTrue(self.store.deliver_one(url, self.secret))
                self.assertFalse(self.store.deliver_one(url, self.secret))
            self.assertEqual(visitas, ['/webhook'])
            with self.store.connect() as db:
                self.assertEqual(db.execute('SELECT attempts, delivered FROM outbox').fetchone(), (1, 0))
        finally:
            receiver.shutdown()
            receiver.server_close()
            thread.join()

    def test_inicializacao_valida_configuracao_e_inicia_worker(self):
        ambiente = {'PAYMENT_API_TOKEN': self.token, 'PAYMENT_WEBHOOK_SECRET': self.secret,
                    'PAYMENT_WEBHOOK_URL': 'http://127.0.0.1:8080/webhook',
                    'PAYMENT_DB': os.path.join(self.tmp.name, 'startup.sqlite3'), 'PAYMENT_PORT': '8099'}
        for alteracao in ({'PAYMENT_API_TOKEN': 'curto'}, {'PAYMENT_WEBHOOK_SECRET': 'curto'},
                          {'PAYMENT_WEBHOOK_URL': 'ftp://example.com/x'},
                          {'PAYMENT_WEBHOOK_URL': 'http://user:password@example.com/x'},
                          {'PAYMENT_WEBHOOK_URL': 'http://example.com/x#fragmento'}):
            with self.subTest(alteracao=alteracao), mock.patch.dict(os.environ, {**ambiente, **alteracao}, clear=True):
                with self.assertRaises(ValueError):
                    emulator.main()
        with mock.patch.dict(os.environ, ambiente, clear=True), \
             mock.patch.object(emulator.threading, 'Thread') as thread, \
             mock.patch.object(emulator, 'ThreadingHTTPServer') as servidor:
            emulator.main()
            thread.assert_called_once()
            thread.return_value.start.assert_called_once()
            self.assertEqual(servidor.call_args.args[0], ('127.0.0.1', 8099))
            servidor.return_value.serve_forever.assert_called_once()
            self.assertTrue(os.path.isfile(ambiente['PAYMENT_DB']))

    def test_worker_aguarda_ao_nao_haver_evento_e_apos_falha_do_banco(self):
        class EncerrarTeste(Exception):
            pass
        ambiente = {'PAYMENT_API_TOKEN': self.token, 'PAYMENT_WEBHOOK_SECRET': self.secret,
                    'PAYMENT_WEBHOOK_URL': 'http://127.0.0.1/webhook'}
        with mock.patch.dict(os.environ, ambiente, clear=True), \
             mock.patch.object(emulator, 'Store') as store, \
             mock.patch.object(emulator.threading, 'Thread') as thread, \
             mock.patch.object(emulator, 'ThreadingHTTPServer'), \
             mock.patch.object(emulator.time, 'sleep') as sleep:
            store.return_value.deliver_one.side_effect = [False, sqlite3.OperationalError('falha temporária'), EncerrarTeste()]
            emulator.main()
            worker = thread.call_args.kwargs['target']
            with self.assertRaises(EncerrarTeste):
                worker()
            self.assertEqual(store.return_value.deliver_one.call_count, 3)
            self.assertEqual(sleep.call_args_list, [mock.call(1), mock.call(1)])


@unittest.skipUnless(os.environ.get('PAYMENT_TEST_DATABASE_URL'), 'PostgreSQL integration URL not configured')
class PostgresIntegrationTest(EmulatorTest):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.database_url = os.environ['PAYMENT_TEST_DATABASE_URL']
        self.schema = 'payment_test_' + uuid.uuid4().hex
        with psycopg.connect(self.database_url, autocommit=True) as db:
            db.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(self.schema)))
        options = f'options=-csearch_path%3D{self.schema}'
        separator = '&' if '?' in self.database_url else '?'
        self.store = Store(self.database_url + separator + options)
        self.token = 't' * 32
        self.secret = 's' * 32
        self.default_key = str(uuid.uuid4())
        self.api = ThreadingHTTPServer(('127.0.0.1', 0), handler(self.store, self.token))
        self.thread = threading.Thread(target=self.api.serve_forever, daemon=True)
        self.thread.start()
        self.url = 'http://127.0.0.1:' + str(self.api.server_port) + '/v1/payments'
        self.data = {'external_reference': str(uuid.uuid4()), 'transaction_amount': '100.50', 'simulation_result': 'approved'}

    def tearDown(self):
        super().tearDown()
        with psycopg.connect(self.database_url, autocommit=True) as db:
            db.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(self.schema)))


if __name__ == '__main__':
    unittest.main()

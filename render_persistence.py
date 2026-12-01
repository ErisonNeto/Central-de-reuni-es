"""Espelho transacional da Central no PostgreSQL gerenciado pelo Render.

O aplicativo continua usando SQLite como cache de execução por compatibilidade.
Cada gravação é confirmada no PostgreSQL antes do commit local; no boot, o estado
persistido no PostgreSQL é restaurado para o SQLite efêmero do serviço.
"""
import os
import re

import psycopg
from psycopg.rows import dict_row


TABLES = (
    ('users', ('id',)), ('goals', ('id',)), ('results', ('goal_id',)),
    ('result_history', ('id',)), ('justifications', ('id',)),
    ('offending_bases', ('id',)), ('base_justifications', ('id',)),
    ('base_reviews', ('id',)), ('reviews', ('id',)), ('meetings', ('id',)),
    ('audit', ('id',)), ('sync_log', ('id',)), ('clarifications', ('id',)),
    ('base_limits', ('metric', 'since')),
    ('weekly_actions', ('uid', 'metric', 'code', 'reviewed')),
    ('daily_notes', ('day',)), ('sheet_notes', ('day', 'uid')),
    ('attendance_jt', ('day', 'uid')),
    ('meeting_reasons', ('week', 'metric', 'uid', 'code')),
    ('operational_cache', ('metric',)),
)
PREFIX = 'jpm_central_app_'
IDENTIFIER = re.compile(r'^[a-z][a-z0-9_]*$')


def _dsn():
    value = (os.environ.get('DATABASE_URL') or os.environ.get('RENDER_DATABASE_URL') or '').strip()
    if not value:
        raise RuntimeError('Configure DATABASE_URL com a URL interna do PostgreSQL do Render.')
    if value.startswith('postgres://'):
        value = 'postgresql://' + value[len('postgres://'):]
    if not value.startswith('postgresql://'):
        raise RuntimeError('DATABASE_URL precisa ser uma URL PostgreSQL.')
    return value


def _ident(value):
    if not IDENTIFIER.fullmatch(value):
        raise ValueError('Identificador SQL inválido na persistência da Central.')
    return '"' + value + '"'


def _local_columns(sqlite_conn, table):
    if not IDENTIFIER.fullmatch(table):
        raise ValueError('Tabela local inválida na persistência da Central.')
    return [dict(row) for row in sqlite_conn.execute('PRAGMA table_info(' + table + ')')]


def _pg_type(sqlite_type):
    declared = (sqlite_type or '').upper()
    if 'INT' in declared:
        return 'BIGINT'
    if any(token in declared for token in ('REAL', 'FLOA', 'DOUB')):
        return 'DOUBLE PRECISION'
    if 'BLOB' in declared:
        return 'BYTEA'
    return 'TEXT'


def _ensure_schema(sqlite_conn, pg_conn):
    for table, keys in TABLES:
        columns = _local_columns(sqlite_conn, table)
        if not columns:
            continue
        remote = PREFIX + table
        col_defs = []
        for col in columns:
            name = _ident(col['name'])
            sql_type = _pg_type(col['type'])
            col_defs.append(name + ' ' + sql_type)
        primary = ', '.join(_ident(k) for k in keys)
        pg_conn.execute(
            'CREATE TABLE IF NOT EXISTS public.' + _ident(remote) +
            ' (' + ', '.join(col_defs) + ', PRIMARY KEY (' + primary + '))'
        )
        for col in columns:
            pg_conn.execute(
                'ALTER TABLE public.' + _ident(remote) + ' ADD COLUMN IF NOT EXISTS ' +
                _ident(col['name']) + ' ' + _pg_type(col['type'])
            )


def restore(sqlite_conn):
    """Restora as tabelas do app após a inicialização do esquema SQLite."""
    with psycopg.connect(_dsn(), connect_timeout=8, row_factory=dict_row) as pg:
        _ensure_schema(sqlite_conn, pg)
        for table, _keys in TABLES:
            columns = _local_columns(sqlite_conn, table)
            if not columns:
                continue
            remote = PREFIX + table
            names = [col['name'] for col in columns]
            rows = pg.execute(
                'SELECT ' + ', '.join(_ident(name) for name in names) +
                ' FROM public.' + _ident(remote)
            ).fetchall()
            if not rows:
                continue
            marks = ','.join('?' for _ in names)
            sql = 'INSERT OR REPLACE INTO ' + _ident(table) + '(' + ','.join(
                _ident(name) for name in names
            ) + ') VALUES (' + marks + ')'
            sqlite_conn.executemany(sql, [tuple(row.get(name) for name in names) for row in rows])


def sync(sqlite_conn, changed_tables):
    """Grava tabelas alteradas no Render Postgres, numa única transação."""
    changed = {str(name).lower() for name in changed_tables}
    if not changed:
        return
    with psycopg.connect(_dsn(), connect_timeout=8, row_factory=dict_row) as pg:
        _ensure_schema(sqlite_conn, pg)
        for table, keys in TABLES:
            if table not in changed:
                continue
            columns = _local_columns(sqlite_conn, table)
            if not columns:
                continue
            names = [col['name'] for col in columns]
            remote = PREFIX + table
            rows = sqlite_conn.execute('SELECT * FROM ' + _ident(table)).fetchall()
            if not rows:
                continue
            column_sql = ', '.join(_ident(name) for name in names)
            marks = ', '.join('%s' for _ in names)
            key_sql = ', '.join(_ident(name) for name in keys)
            mutable = [name for name in names if name not in keys]
            if mutable:
                updates = ', '.join(_ident(name) + '=EXCLUDED.' + _ident(name) for name in mutable)
                conflict = ' DO UPDATE SET ' + updates
            else:
                conflict = ' DO NOTHING'
            statement = (
                'INSERT INTO public.' + _ident(remote) + ' (' + column_sql + ') VALUES (' + marks +
                ') ON CONFLICT (' + key_sql + ')' + conflict
            )
            with pg.cursor() as cursor:
                cursor.executemany(statement, [tuple(row) for row in rows])

# Central de Reuniões J&T

Plataforma da regional para acompanhar os indicadores e conduzir as reuniões diárias de segunda a sexta.

## Persistência e dados

- O serviço usa o PostgreSQL gerenciado pelo Render para persistir contas, metas, resultados, justificativas, presença, auditoria e cache de indicadores.
- `DATABASE_URL` deve apontar para a URL interna da base vinculada ao serviço. O SQLite em `/tmp/jpm.sqlite3` é um cache local recriado no deploy; os dados voltam do PostgreSQL na inicialização e as alterações são sincronizadas antes do commit local.
- A JT API continua sendo a origem dos indicadores operacionais ao vivo. Configure `JT_API_URL` e `JT_API_KEY` como segredos no Render; não coloque a chave no repositório.
- A base `jt-central-reunioes-test` é temporária e expira em 31/12/2026. Exporte ou migre os dados antes dessa data.

## Execução local

Use a pasta que contém `jpm.sqlite3`, `CentralSemanal.py` e `ReunioesJT_R6.pyz`. Configure `JT_API_KEY` e `JT_API_URL` no `.env` e execute:

```powershell
python .\CentralSemanal.py
```

## Render

Comando de build: `pip install -r requirements.txt`

Comando de início: `python CentralSemanal.py`

Variáveis necessárias: `JPM_RENDER_PERSISTENCE=1`, `DATABASE_URL` (URL interna do PostgreSQL), `JPM_DB_PATH=/tmp/jpm.sqlite3`, `JT_API_URL`, `JT_API_KEY`, `INITIAL_ADMIN_NAME` e `INITIAL_ADMIN_PASSWORD`.

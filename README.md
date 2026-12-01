# Central de Reuniões

Versão atualizada da Central de Reuniões da regional Orlean.

Inclui Visão geral, Reunião diária e Presença de segunda a sexta, com as agendas de indicadores definidas para cada dia.

## Arquivos

- `CentralSemanal.py` e `CentralSemanal_nova.py`: aplicação da Central e integração da reunião.
- `ReunioesJT_R6.pyz`: motor da plataforma.
- `LEIA-ME.txt`: instruções para execução local.

## Deploy

O deploy público depende da migração do armazenamento local SQLite para PostgreSQL. Não publique um serviço de testes antes dessa migração: reuniões, usuários e justificativas precisam sobreviver a reinícios e ser compartilhados pelos três testadores.

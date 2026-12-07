from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlencode, urlsplit, parse_qs
import hmac
import json
import math
import os
import urllib.error
import urllib.parse
import urllib.request
import sys
import sqlite3
import threading
import zipfile
from collections import OrderedDict

ROOT = Path(__file__).resolve().parent
ENGINE = ROOT / "ReunioesJT_R6.pyz"
if not ENGINE.exists():
    choices = sorted((Path.home() / "Downloads").glob("Reunioes_JT_R6*.zip"),key=lambda p:p.stat().st_mtime,reverse=True)
    if not choices: sys.exit("Salve o ZIP da R6 em Downloads para instalar o acesso aos dados.")
    with zipfile.ZipFile(choices[0]) as z: ENGINE.write_bytes(z.read(ENGINE.name))
REMOTE_PERSISTENCE=os.environ.get('JPM_REMOTE_PERSISTENCE')=='1'
RENDER_PERSISTENCE=os.environ.get('JPM_RENDER_PERSISTENCE')=='1' or bool(os.environ.get('DATABASE_URL') or os.environ.get('RENDER_DATABASE_URL'))
LOCAL_DB=Path(os.environ.get('JPM_DB_PATH',str(ROOT/'jpm.sqlite3')))
if not (REMOTE_PERSISTENCE or RENDER_PERSISTENCE) and not LOCAL_DB.exists(): sys.exit("Execute na pasta que contém jpm.sqlite3 ou configure a persistência PostgreSQL.")
sys.path.insert(0,str(ENGINE))
if (ROOT/".env").exists(): os.environ.setdefault("JPM_ENV_FILE",str(ROOT/".env"))
# O código operacional antigo usa JPM_API_URL; o Render normalmente guarda JT_API_URL.
if os.environ.get('JT_API_URL') and not os.environ.get('JPM_API_URL'):
    os.environ['JPM_API_URL']=os.environ['JT_API_URL']

import app, ficha, operacional, apresentacao
import persistencia
from indicadores import METRICS, fmt, e, week, today
from reuniao_diaria import week_goals, number, raw

operacional.SQL['CSAT'] = f'''SELECT r.data_avaliacao::text AS dia,r.semana_id::text AS semana_id,
    r.sc AS sc,{operacional.code('r')} AS base,SUM(r.avaliacao)::float8 AS n,COUNT(*)::float8 AS d
    FROM public.jt_csat_registros r
    WHERE r.data_avaliacao BETWEEN %s AND %s AND upper(trim(r.rm))=%s
      AND COALESCE(r.sc,'') !~* 'darley[[:space:]]+wallace'
    GROUP BY 1,2,3,4'''

# O indicador oficial atribui o SLA pela gestão da base; r.sc pode estar vazio/desatualizado em semanas anteriores.
operacional.SQL['SLA'] = f'''SELECT r.data_sla::text AS dia,g.sc AS sc,
    TRIM(r.codigo_base::text) AS base,
    SUM(r.qtd_no_prazo)::float8 AS n,SUM(r.qtd_a_entregar)::float8 AS d
    FROM public.sla_resumo_diario r
    JOIN public.jt_gestao_bases g ON TRIM(r.codigo_base::text)=TRIM(g.base_codigo::text)
    WHERE r.data_sla BETWEEN %s AND %s AND upper(trim(g.rm))=%s
      AND {operacional.scope('g')}
    GROUP BY 1,2,3 HAVING SUM(r.qtd_a_entregar)>0'''

UNIQUE_PACKAGE_METRICS={'SEM MOV','Retidos'}
CLAIM_METRICS={'Avaria','Extravio','PNR'}
CLAIM_CACHE_SOURCE='j-t-arbitragem-monthly-snapshot-v1'

def _claim_source_rows(metric,start,end):
    """Agrega arbitragens a partir do mesmo snapshot oficial usado pelo painel de qualidade."""
    base_url=(os.environ.get('JPM_AVARIA_URL') or os.environ.get('JT_AVARIA_URL') or
              'https://j-t-avaria-extravio-pnr.onrender.com').strip().rstrip('/')
    parsed=urllib.parse.urlparse(base_url)
    if parsed.scheme!='https' or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError('URL da fonte oficial de arbitragem inválida.')
    req=urllib.request.Request(base_url+'/api/dados',headers={'Accept':'application/json'},method='GET')
    with urllib.request.urlopen(req,timeout=90) as response:payload=json.load(response)
    if not isinstance(payload,dict) or not isinstance(payload.get('rows'),list):
        raise ValueError('Resposta inválida da fonte oficial de arbitragem.')
    first=date.fromisoformat(str(start)[:10]);last=date.fromisoformat(str(end)[:10])
    final={'PROCESSO ENCERRADO','ARBITRAGEM FINALIZADA'}
    totals={}
    for item in payload['rows']:
        if not isinstance(item,dict) or item.get('tipo')!=metric:continue
        raw_day=str(item.get('fechada_em') or item.get('data') or '')[:10]
        try:day=date.fromisoformat(raw_day)
        except ValueError:continue
        if day<first or day>last:continue
        status=str(item.get('status') or '').strip().upper()
        if status not in final:continue
        financial=str(item.get('situacao_financeira') or '').strip().upper()
        if financial not in ('','FINALIZADO'):continue
        code=str(item.get('codigo_base') or '').strip()
        if not code:continue
        amount=int(item.get('valor_centavos') or 0)
        owners={app.norm(str(item.get(field) or '')) for field in ('coordenador','supervisor')}
        owners.discard('')
        for owner in owners:
            key=(day.isoformat(),owner,code)
            slot=totals.setdefault(key,[0,0])
            slot[0]+=amount
            slot[1]+=1
    rows=[{'dia':day,'semana_id':'','sc':owner,'base':code,
           'n':centavos/100.0,'d':quantidade,'_source':CLAIM_CACHE_SOURCE}
          for (day,owner,code),(centavos,quantidade) in totals.items()]
    # A sentinel makes a legitimate zero-period cache distinguishable from an old SQL cache.
    if not rows:
        rows=[{'dia':first.isoformat(),'semana_id':'','sc':'','base':'','n':0.0,'d':0,
               '_source':CLAIM_CACHE_SOURCE}]
    return rows

_operacional_fetch_original=operacional.fetch
def _operacional_fetch_mesma_fonte(metric,start,end,loader=None):
    if metric in CLAIM_METRICS:return _claim_source_rows(metric,start,end)
    if loader is None:return _operacional_fetch_original(metric,start,end)
    return _operacional_fetch_original(metric,start,end,loader)
operacional.fetch=_operacional_fetch_mesma_fonte

INCREASE_ONLY_METRICS=UNIQUE_PACKAGE_METRICS|{'5CD'}|CLAIM_METRICS
_original_meeting_metric_snapshot=app.meeting_metric_snapshot
_UNIQUE_ID_KEYS=("remessa","numero_remessa","codigo_remessa","num_remessa","shipment_id","waybill")
_UNIQUE_CACHE_LOCK=threading.Lock();_UNIQUE_REFRESHING=set();_UNIQUE_REFRESH_TTL=300

def _remessa_identifier(alias):
    return "COALESCE("+','.join("NULLIF(to_jsonb("+alias+")->>'"+key+"','')" for key in _UNIQUE_ID_KEYS)+")"

def _claim_exclusion_sql():
    ident=_remessa_identifier('r');claim_ident=_remessa_identifier('a')
    return ("NOT EXISTS (SELECT 1 FROM public.jt_arbitragem_ocorrencias a WHERE "+claim_ident+"="+ident+
            " AND upper(trim(COALESCE(a.tipo,''))) IN ('AVARIA','EXTRAVIO','PNR'))")

for _metric in UNIQUE_PACKAGE_METRICS:
    _sql=operacional.SQL.get(_metric,'')
    _group_marker='GROUP BY 1,2,3'
    if _group_marker in _sql and 'jt_arbitragem_ocorrencias' not in _sql:
        operacional.SQL[_metric]=_sql.replace(_group_marker,'AND '+_claim_exclusion_sql()+' '+_group_marker,1)

def _unique_sql(metric):
    ident=_remessa_identifier('r')
    return f'''SELECT r.sc AS sc, {operacional.code('r')} AS base,
        COUNT(DISTINCT {ident})::float8 AS unique_remessas,
        COUNT({ident})::float8 AS identifiable_rows
        FROM public.sem_mov_retidos_detalhe r
        WHERE r.data BETWEEN %s AND %s AND upper(trim(r.rm))=%s
          AND COALESCE(r.sc,'') !~* 'darley[[:space:]]+wallace'
          AND r.indicador=%s AND r.aging_valor>3 AND {ident} IS NOT NULL
          AND {_claim_exclusion_sql()}
        GROUP BY 1,2'''

def _unique_counts(c,metric,start,end):
    c.execute('''CREATE TABLE IF NOT EXISTS operational_unique_cache(
        metric TEXT NOT NULL,start TEXT NOT NULL,end TEXT NOT NULL,rows_json TEXT NOT NULL,
        checked_at TEXT NOT NULL,error TEXT NOT NULL DEFAULT '',PRIMARY KEY(metric,start,end))''')
    return c.execute('SELECT * FROM operational_unique_cache WHERE metric=? AND start=? AND end=?',
                      (metric,iso(start),iso(end))).fetchone()

def _start_unique_refresh(metric,start,end):
    key=(metric,iso(start),iso(end))
    with _UNIQUE_CACHE_LOCK:
        if key in _UNIQUE_REFRESHING:return
        _UNIQUE_REFRESHING.add(key)
    def worker():
        from datetime import datetime
        try:
            rows=operacional.request_rows(_unique_sql(metric),[iso(start),iso(end),operacional.RM,
                'sem_mov' if metric=='SEM MOV' else 'retidos'],('sc','base','unique_remessas','identifiable_rows'))
            if rows and not any(float(x.get('identifiable_rows') or 0)>0 for x in rows):
                raise ValueError('A fonte não retornou identificadores de remessa reconhecidos.')
            stamp=datetime.now().astimezone().isoformat(timespec='seconds')
            with app.db() as c:
                _unique_counts(c,metric,start,end)
                c.execute('''INSERT INTO operational_unique_cache(metric,start,end,rows_json,checked_at,error)
                    VALUES(?,?,?,?,?, '') ON CONFLICT(metric,start,end) DO UPDATE SET
                    rows_json=excluded.rows_json,checked_at=excluded.checked_at,error='' ''',
                    (metric,iso(start),iso(end),json.dumps(rows,ensure_ascii=False),stamp))
        except Exception as exc:
            stamp=datetime.now().astimezone().isoformat(timespec='seconds')
            try:
                with app.db() as c:
                    _unique_counts(c,metric,start,end)
                    c.execute('''INSERT INTO operational_unique_cache(metric,start,end,rows_json,checked_at,error)
                        VALUES(?,?,?,?,?,?) ON CONFLICT(metric,start,end) DO UPDATE SET
                        checked_at=excluded.checked_at,error=excluded.error''',
                        (metric,iso(start),iso(end),'[]',stamp,str(exc)[:500]))
            except Exception:pass
        finally:
            with _UNIQUE_CACHE_LOCK:_UNIQUE_REFRESHING.discard(key)
    threading.Thread(target=worker,name='unique-remessas-'+metric,daemon=True).start()

def _date_value(value):
    return value if isinstance(value,date) else date.fromisoformat(str(value)[:10])

def _snapshot_with_unique_remessas(c,u,metric,period_start,period_end,goal=None,cached=None):
    if metric=='CSAT' and _is_full_week(period_start,period_end):
        result=_csat_official_week_snapshot(c,u,period_start,period_end,goal,cached)
    else:
        result=_original_meeting_metric_snapshot(c,u,metric,period_start,period_end,goal,cached)
    if metric not in UNIQUE_PACKAGE_METRICS:return result
    result['unique_remessas']=None
    for item in result.get('bases',{}).values():item['unique_remessas']=None
    try:
        start=_date_value(period_start)
        end=min(_date_value(period_end),today()-timedelta(days=METRICS[metric][2]))
        if end<start:return result
        unique_row=_unique_counts(c,metric,start,end)
        stale=not unique_row or not unique_row['checked_at']
        if unique_row and unique_row['checked_at']:
            from datetime import datetime
            try:stale=__import__('time').time()-datetime.fromisoformat(unique_row['checked_at']).timestamp()>=_UNIQUE_REFRESH_TTL
            except (ValueError,TypeError):stale=True
        if stale or (unique_row and unique_row['error']):_start_unique_refresh(metric,start,end)
        if not unique_row or unique_row['error'] or stale:return result
        unique_rows=json.loads(unique_row['rows_json'] or '[]')
        source=goal['source_snapshot'] if goal else (u['source_name'] or u['name'])
        base_text=goal['bases_snapshot'] if goal else u['bases']
        codes={b.strip().split(' · ',1)[0]:b.strip() for b in base_text.split(',') if b.strip()}
        owner=app.norm(source);total_unique=0;by_base={code:0 for code in codes};found_counts=False
        for row in unique_rows:
            if app.norm(str(row.get('sc') or ''))!=owner:continue
            code=str(row.get('base') or '').strip()
            if code and code not in codes:continue
            count=row.get('unique_remessas')
            if count is None:continue
            count=max(0,int(float(count)));found_counts=True;total_unique+=count
            if code in by_base:by_base[code]+=count
        if found_counts:
            result['unique_remessas']=total_unique
            for code,item in result.get('bases',{}).items():item['unique_remessas']=by_base.get(code,0)
    except (KeyError,TypeError,ValueError,sqlite3.Error):pass
    return result

def _is_full_week(start,end):
    try:
        start=_date_value(start);end=_date_value(end)
        return start==week(start) and end==start+timedelta(days=6)
    except (TypeError,ValueError):return False

def _csat_official_week_snapshot(c,u,start,end,goal,cached=None):
    """Weekly CSAT must follow source semana_id; daily dates are only a trend axis."""
    base=_original_meeting_metric_snapshot(c,u,'CSAT',start,end,goal,cached)
    cache_row,rows=cached if cached is not None else operacional.cache(c,'CSAT')
    if not cache_row or cache_row['error']:
        return base
    week_start=_date_value(start)
    wanted=f'{week_start.isocalendar().year}-W{week_start.isocalendar().week:02d}'
    source=goal['source_snapshot'] if goal else (u['source_name'] or u['name'])
    base_text=goal['bases_snapshot'] if goal else u['bases']
    codes={b.strip().split(' · ',1)[0]:b.strip() for b in base_text.split(',') if b.strip()}
    owner=app.norm(source);n=d=0.0;dates=set();by_base={code:[0.0,0.0,set()] for code in codes}
    has_week_key=any('semana_id' in row for row in rows)
    if not has_week_key:
        base['message']='CSAT sem semana oficial na carga; aguardando atualização da fonte.'
        return base
    for row in rows:
        if str(row.get('semana_id') or '').strip()!=wanted:continue
        if app.norm(str(row.get('sc') or ''))!=owner:continue
        code=str(row.get('base') or '').strip()
        if code and code not in codes:continue
        rn=float(row.get('n') or 0);rd=float(row.get('d') or 0)
        n+=rn;d+=rd
        if row.get('dia'):dates.add(str(row['dia'])[:10])
        if code in by_base:
            by_base[code][0]+=rn;by_base[code][1]+=rd
            if row.get('dia'):by_base[code][2].add(str(row['dia'])[:10])
    value=100*n/d if d else None
    bases={}
    for code,label in codes.items():
        bn,bd,bdays=by_base[code]
        bases[code]={'label':label,'value':100*bn/bd if bd else None,
                     'last':max(bdays) if bdays else None,'days':len(bdays)}
    return {'value':value,'last':max(dates) if dates else None,'days':len(dates),
            'bases':bases,'message':f'{len(dates)} dia(s) com avaliações na semana oficial {wanted}.'}

app.meeting_metric_snapshot=_snapshot_with_unique_remessas

original = app.Handler
def iso(d): return d.isoformat()
WEEKDAY_METRICS={
    'seg':('Segunda-feira',('SLA','T0')),
    'ter':('Terça-feira',('SEM MOV','Retidos')),
    'qua':('Quarta-feira',('1BD','5CD','CSAT')),
    'qui':('Quinta-feira',('Avaria','Extravio','PNR')),
    'sex':('Sexta-feira',('C2C','Custo')),
}
METRIC_WEEKDAY={metric:day for day,(_,metrics) in WEEKDAY_METRICS.items() for metric in metrics}
def seal(k,v): return f'<input type="hidden" name="{k}" value="{e(v)}">'
def options(rows,sel):
    return ''.join(f'<option value="{e(v)}" {"selected" if str(v)==str(sel) else ""}>{e(label)}</option>' for v,label in rows)
def link(**q): return '/?'+e(urlencode(q))
def delta(v,p,m,current_count=None,previous_count=None):
    if m in CLAIM_METRICS:
        if current_count is None or previous_count is None:return '<span class="amber" title="Período anterior sem cobertura">Sem referência</span>'
        value_change=(v or 0)-(p or 0);count_change=current_count-previous_count
        tone='bad' if value_change>0 or count_change>0 else ('good' if value_change<0 or count_change<0 else 'amber')
        count_sign='+' if count_change>0 else ('−' if count_change<0 else '')
        money_sign='+' if value_change>0 else ('−' if value_change<0 else '')
        count_text=f'{count_sign}{abs(count_change)} ocorrência(s)'
        money_text=money_sign+fmt(abs(value_change),"Avaria") if value_change else 'R$ 0,00'
        return f'<span class="{tone}">{count_text} · {money_text}</span>'
    if v is None:return '<span class="amber" title="Sem resultado no período">—</span>'
    if p is None:return '<span class="amber" title="Período anterior sem resultado">Sem referência</span>'
    if m=='5CD':
        change=v-p;tone='amber' if abs(change)<1e-9 else ('bad' if change>0 else 'good')
        sign='+' if change>0 else ('−' if change<0 else '')
        amount=sign+fmt(abs(change),'5CD')
        percent=f'{(100*change/abs(p)):+.1f}%'.replace('.',',') if p else ('novo' if change else '0,0%')
        return f'<span class="{tone}">{amount} pacotes/dia · {percent}</span>'
    if p==0:
        if v==0:return '<span class="amber">0,0%</span>'
        improved=(METRICS[m][1]=='>=' and v>p) or (METRICS[m][1]=='<=' and v<p)
        tone='good' if improved else 'bad'
        return f'<span class="{tone}" title="Período anterior zerado">Novo · {fmt(v,m)} vs 0</span>'
    d=100*(v-p)/abs(p)
    good=d>0 if METRICS[m][1]=='>=' else d<0
    tone='amber' if abs(d)<1e-9 else ('good' if good else 'bad')
    return f'<span class="{tone}">{d:+.1f}%</span>'.replace('.',',')
def valid_day(value):
    day=date.fromisoformat(str(value))
    if day>today():raise ValueError('A data final não pode estar no futuro.')
    return day
def valid_week(s):
    w=date.fromisoformat(s)
    if w!=week(w) or w>week(today()):raise ValueError('Escolha uma semana iniciada.')
    return w
def period_label(start,end):return f'{start:%d/%m/%Y} a {end:%d/%m/%Y}'
def period_key(start,end):
    return iso(start) if start==week(start) and end==start+timedelta(days=6) else iso(start)+'..'+iso(end)
def next_period(start,end,metric):
    if metric=='Custo':
        first=date(start.year,start.month,1)
        following=date(first.year+(first.month==12),1 if first.month==12 else first.month+1,1)
        after_following=date(following.year+(following.month==12),1 if following.month==12 else following.month+1,1)
        return following,after_following-timedelta(days=1)
    duration=end-start+timedelta(days=1)
    following=end+timedelta(days=1)
    return following,following+duration-timedelta(days=1)
def scope_date(scope):return str(scope).split('..',1)[0]
def snap(c,u,m,start,goal,cache,end=None):
    finish=end or (start+timedelta(days=6))
    # O SLA oficial atribui cada base ao S/C da gestão vigente. Metas antigas
    # guardam um retrato do perfil, que não deve filtrar a comparação histórica.
    if m=='SLA' and goal:
        goal=dict(goal)
        goal['source_snapshot']=u['source_name'] or u['name']
        goal['bases_snapshot']=u['bases']
    return cached_snapshot(c,u,m,start,finish,goal,cache)
def month_period(start,m,end=None):
    if m=='Custo':
        first=date(start.year,start.month,1)
        next_month=date(first.year+(first.month==12),1 if first.month==12 else first.month+1,1)
        return first,next_month-timedelta(days=1)
    finish=end or (start+timedelta(days=6))
    finish=min(finish,today()-timedelta(days=METRICS[m][2]))
    return date(finish.year,finish.month,1),finish
def period_snap(c,u,m,start,end,cache):
    return cached_snapshot(c,u,m,start,end,None,cache)
def cached_snapshot(c,u,m,start,end,goal,cache):
    items=getattr(REQUEST_SNAPSHOT_CACHE,'items',None)
    if items is None:items={};REQUEST_SNAPSHOT_CACHE.items=items
    goal_key=json.dumps(goal,sort_keys=True,ensure_ascii=False,default=str) if goal is not None else ''
    cache_row=cache[0] if cache else None
    data_key=tuple(str(cache_row[k] or '') for k in ('start','end','checked_at','error')) if cache_row else ('','','','')
    key=(str(u['id']),str(u['source_name'] or u['name'] or ''),str(u['bases'] or ''),m,iso(start),iso(end),goal_key,data_key)
    if key in items:return items[key]
    now=__import__('time').monotonic()
    with INDICATOR_SNAPSHOT_LOCK:
        entry=INDICATOR_SNAPSHOT_CACHE.get(key)
        if entry and now-entry[0]<INDICATOR_SNAPSHOT_TTL:
            INDICATOR_SNAPSHOT_CACHE.move_to_end(key)
            items[key]=entry[1]
            return entry[1]
        INDICATOR_SNAPSHOT_CACHE.pop(key,None)
    result=app.meeting_metric_snapshot(c,u,m,iso(start),iso(end),goal,cached=cache)
    with INDICATOR_SNAPSHOT_LOCK:
        INDICATOR_SNAPSHOT_CACHE[key]=(now,result)
        INDICATOR_SNAPSHOT_CACHE.move_to_end(key)
        while len(INDICATOR_SNAPSHOT_CACHE)>3000:INDICATOR_SNAPSHOT_CACHE.popitem(last=False)
    items[key]=result
    return result
def total(s,g):
    if g and g['value'] is not None and (g['complete'] or g['source']=='Informado na reunião' or s['value'] is None):return g['value']
    return s['value']
KPI_TARGETS={'SLA':97.0,'T0':70.0,'1BD':85.0,'Shipping Time':15.5,'C2C':100.0}
KPI_MINIMUMS={'SLA':95.0,'T0':70.0,'1BD':80.0,'Shipping Time':16.5,'C2C':66.7}
def pg_minimum(c,m,w):
    global PG_GOAL_ERROR
    if RENDER_PERSISTENCE:return ficha.limits(c,m,w)
    try:
        rows=pg_read_goals(w)
        remote=next((r for r in rows if str(r.get('uid'))=='0' and str(r.get('metric'))==m and r.get('target')!=''),None)
        if remote:
            PG_GOAL_ERROR='';return float(remote['target'])
    except (ValueError,OSError,RuntimeError) as ex:PG_GOAL_ERROR=str(ex)
    local=ficha.limits(c,m,w)
    if local is not None and not PG_GOAL_ERROR:
        try:save_pg_goal(w,m,0,local,0)
        except (ValueError,OSError,RuntimeError) as ex:PG_GOAL_ERROR=str(ex)
    return local

def performance_limits(c,g,m,w):
    target=(g['target'] if g and g['target'] is not None else KPI_TARGETS.get(m))
    minimum=pg_minimum(c,m,w)
    if minimum is None:minimum=KPI_MINIMUMS.get(m)
    if target is None and minimum is not None:target=minimum
    if minimum is None and target is not None:minimum=target
    source='Meta pactuada para o período' if g and g['target'] is not None else ('KPI regional' if m in KPI_TARGETS else 'Sem meta de referência')
    return target,minimum,source
def outside(v,t,m):
    return v is not None and t is not None and (v<t if METRICS[m][1]=='>=' else v>t)
def base_is_offender(value,previous,target,m,current_count=None,previous_count=None):
    """Volumes e perdas exigem justificativa quando quantidade ou valor aumentam."""
    if m in CLAIM_METRICS:
        value_up=current_count is not None and previous_count is not None and (value or 0)>(previous or 0)
        count_up=current_count is not None and previous_count is not None and current_count>previous_count
        return value_up or count_up
    if m in INCREASE_ONLY_METRICS:
        return value is not None and previous is not None and value>previous
    return outside(value,target,m)
def base_status_label(value,previous,target,minimum,m,current_count=None,previous_count=None):
    if m in INCREASE_ONLY_METRICS:
        if m in CLAIM_METRICS and current_count is not None and previous_count is not None:
            return 'Aumentou · justificar' if ((value or 0)>(previous or 0) or current_count>previous_count) else 'Manteve ou reduziu'
        if value is None:return 'Sem resultado'
        if previous is None:return 'Sem referência'
        return 'Aumentou · justificar' if value>previous else 'Manteve ou reduziu'
    return status_label(value,target,minimum,m)
def status_code(v,target,minimum,m):
    if v is None or target is None:return 'flat'
    if not outside(v,target,m):return 'good'
    if minimum is not None and not outside(v,minimum,m):return 'amber'
    return 'bad'
def metric_components_by_base(u,m,start,end,cache,goal=None):
    """Aggregate the same source rows by base for visible counts and increase checks."""
    if m not in {'1BD','CSAT','5CD'}|CLAIM_METRICS or not cache or not cache[0] or cache[0]['error']:return {}
    row,rows=cache
    try:
        period_start=start if isinstance(start,date) else date.fromisoformat(str(start)[:10])
        period_end=end if isinstance(end,date) else date.fromisoformat(str(end)[:10])
        cache_start=date.fromisoformat(str(row['start'])[:10]);cache_end=date.fromisoformat(str(row['end'])[:10])
        eligible_end=min(period_end,today()-timedelta(days=METRICS[m][2]))
        first=max(period_start,cache_start);last=min(eligible_end,cache_end)
        if last<first:return {}
        complete_period=cache_start<=period_start and cache_end>=eligible_end
        source=(goal.get('source_snapshot') if goal else None) or u['source_name'] or u['name']
        base_text=(goal.get('bases_snapshot') if goal else None) or u['bases'] or ''
        allowed={x.strip().split(' · ',1)[0] for x in str(base_text).split(',') if x.strip()}
        owner=app.norm(str(source));raw={}
        for item in rows:
            day=date.fromisoformat(str(item.get('dia') or '')[:10]);code=str(item.get('base') or '').strip()
            if not first<=day<=last or app.norm(str(item.get('sc') or ''))!=owner:continue
            if code and code not in allowed:continue
            slot=raw.setdefault(code,[0.0,0.0]);slot[0]+=float(item.get('n') or 0);slot[1]+=float(item.get('d') or 0)
        if m in CLAIM_METRICS and complete_period:
            for code in allowed:raw.setdefault(code,[0.0,0.0])
        out={}
        for code,(n,d) in raw.items():
            if m=='5CD':out[code]={'snapshots':int(round(n)),'n':n,'d':d}
            elif m in CLAIM_METRICS:out[code]={'count':int(round(d)),'value':n,'n':n,'d':d}
            else:out[code]={'positive':int(round(n)),'total':int(round(d)),'negative':max(0,int(round(d-n))),'n':n,'d':d}
        return out
    except (KeyError,TypeError,ValueError):return {}
def metric_components(u,m,start,end,cache,goal=None,base=None):
    grouped=metric_components_by_base(u,m,start,end,cache,goal)
    if base is None:
        parts={'n':sum(x['n'] for x in grouped.values()),'d':sum(x['d'] for x in grouped.values())}
    else:parts=grouped.get(str(base))
    if not parts:return None
    if m=='5CD':return {'snapshots':int(round(parts['n'])),'n':parts['n'],'d':parts['d']}
    if m in CLAIM_METRICS:return {'count':int(round(parts['d'])),'value':parts['n'],'n':parts['n'],'d':parts['d']}
    return {'positive':int(round(parts['n'])),'total':int(round(parts['d'])),'negative':max(0,int(round(parts['d']-parts['n']))),'n':parts['n'],'d':parts['d']}
def metric_detail(m,parts):
    if not parts:return ''
    if m=='1BD':
        return '<span class="metric-detail-label">Entregues</span><b class="metric-detail-value">'+e(fmt(parts["positive"],"5CD"))+'</b><span class="metric-detail-label">Não entregues</span><b class="metric-detail-value">'+e(fmt(parts["negative"],"5CD"))+'</b>'
    if m=='CSAT':
        return '<span class="metric-detail-label">Positivas</span><b class="metric-detail-value">'+e(fmt(parts["positive"],"5CD"))+'</b><span class="metric-detail-label">Negativas</span><b class="metric-detail-value">'+e(fmt(parts["negative"],"5CD"))+'</b>'
    if m in CLAIM_METRICS:
        return '<span class="metric-detail-label">Ocorrências</span><b class="metric-detail-value">'+e(str(parts["count"]))+'</b>'
    return ''
def value_html(v,m,target,minimum,unique_remessas=None,previous=None,detail=''):
    tone=status_code(v,target,minimum,m)
    if m in INCREASE_ONLY_METRICS:
        tone=delta_tone(v,previous,m)
    value=f'<span class="{tone}">{fmt(v,m)}'+(' pacotes' if m in UNIQUE_PACKAGE_METRICS else '')+'</span>'
    if m in UNIQUE_PACKAGE_METRICS:
        count=fmt(unique_remessas,m) if unique_remessas is not None else '—'
        value+='<small class="unique-count">'+count+' remessas únicas</small>'
    if detail:value+='<small class="metric-breakdown">'+detail+'</small>'
    return value
def delta_tone(v,p,m):
    if v is None or p is None:return 'amber'
    if v==p:return 'amber'
    improved=(v>p) if METRICS[m][1]=='>=' else (v<p)
    return 'good' if improved else 'bad'
def status_label(v,target,minimum,m):
    tone=status_code(v,target,minimum,m)
    return {'good':'Meta atingida','amber':'Abaixo da meta · dentro do mínimo','bad':('Abaixo do mínimo' if METRICS[m][1]=='>=' else 'Acima do máximo')}.get(tone,'Sem resultado' if v is None else 'Sem meta')

# Justificativas e metas da reunião são persistidas no PostgreSQL da JT API.
PG_TABLE='jpm_meeting_reasons'
PG_GOALS='jpm_meeting_goals'
PG_COLUMNS=('id','week','metric','uid','code','weekly_value','monthly_value','target','minimum','status','sc_reason','manager_reason','sc_actor','manager_actor','updated_at')
PG_GOAL_COLUMNS=('id','week','metric','uid','target','direction','actor','updated_at')
PG_ATT_TABLE='jpm_meeting_attendance'
PG_ATT_COLUMNS=('id','day','uid','status','reason','actor','updated_at')
PG_ERROR=''
PG_GOAL_ERROR=''
PG_REQUEST_CACHE=threading.local()
INDICATOR_REFRESH_LOCK=threading.Lock()
INDICATOR_REFRESHING=set()
INDICATOR_REFRESH_TTL=300
REQUEST_SNAPSHOT_CACHE=threading.local()
INDICATOR_SNAPSHOT_LOCK=threading.Lock()
INDICATOR_SNAPSHOT_CACHE=OrderedDict()
INDICATOR_SNAPSHOT_TTL=120
PG_SHARED_CACHE={};PG_SHARED_LOCK=threading.Lock();PG_CACHE_TTL=120
def shared_get(key):
    now=__import__('time').monotonic()
    with PG_SHARED_LOCK:
        item=PG_SHARED_CACHE.get(key)
        if item and now-item[0]<PG_CACHE_TTL:return item[1]
        PG_SHARED_CACHE.pop(key,None)
    return None
def shared_set(key,value):
    with PG_SHARED_LOCK:PG_SHARED_CACHE[key]=(__import__('time').monotonic(),value)
def shared_drop(key):
    with PG_SHARED_LOCK:PG_SHARED_CACHE.pop(key,None)
def reset_pg_request_cache():
    PG_REQUEST_CACHE.goals={}
    REQUEST_SNAPSHOT_CACHE.items={}
def pg_credentials():
    envfile=Path(os.environ.get('JPM_ENV_FILE',str(ROOT/'.env')))
    env=operacional.load_env(envfile) if envfile.is_file() else {}
    key=os.environ.get('JT_API_KEY') or env.get('JT_API_KEY')
    url=(os.environ.get('JPM_API_URL') or os.environ.get('JT_API_URL') or env.get('JPM_API_URL') or env.get('JT_API_URL') or 'http://192.168.56.10:8000').strip().rstrip('/')
    parsed=urllib.parse.urlparse(url)
    if not key:raise ValueError('JT_API_KEY ausente no .env da pasta JT-Performance.')
    if parsed.scheme not in ('http','https') or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment or (parsed.scheme=='http' and parsed.hostname not in ('192.168.56.10','127.0.0.1','localhost')):raise ValueError('JPM_API_URL inválida para acesso autenticado.')
    return url,key
def pg_call(endpoint,body):
    url,key=pg_credentials()
    req=urllib.request.Request(url+'/'+endpoint,data=json.dumps(body,ensure_ascii=False).encode(),headers={'X-API-Key':key,'Content-Type':'application/json','User-Agent':'JT-Performance-Central/1.0'},method='POST')
    try:
        with urllib.request.build_opener(operacional.NoRedirect()).open(req,timeout=45) as response:return json.load(response)
    except urllib.error.HTTPError as ex:raise ValueError(f'JT API /{endpoint}: HTTP {ex.code}. Confira a tabela e a permissão de importação.') from None
    except (urllib.error.URLError,OSError,TimeoutError):raise ValueError('JT API indisponível: justificativa não salva no PostgreSQL.') from None
def pg_import(table,key,records,create=False):
    return pg_call('import',{'tabela':table,'chave':key,'registros':records,'criar_tabela':create,'adicionar_colunas':create})
def pg_select_reasons(w,m):
    key=str(w) if isinstance(w,str) else iso(w)
    cache_key=('reasons',key,m);cached=shared_get(cache_key)
    if cached is not None:return cached
    sql='SELECT '+','.join(PG_COLUMNS)+' FROM public.'+PG_TABLE+' WHERE week=%s AND metric=%s AND id<>%s'
    db_week=scope_date(key)
    try:rows=operacional.request_rows(sql,[db_week,m,'__schema__'],('id','uid','code','sc_reason','manager_reason'))
    except ValueError:
        # Bootstraps the table once through the API's supported /import endpoint.
        sample={k:'' for k in PG_COLUMNS};sample.update(id='__schema__',week='',metric='',uid='0',code='',weekly_value='',monthly_value='',target='',minimum='',status='',sc_reason='',manager_reason='',sc_actor='',manager_actor='',updated_at='')
        pg_import(PG_TABLE,'id',[sample],True)
        rows=operacional.request_rows(sql,[db_week,m,'__schema__'],('id','uid','code','sc_reason','manager_reason'))
    rows=[r for r in rows if str(r.get('id','')).startswith(key+'|')]
    shared_set(cache_key,rows);return rows
def pg_read_goals(w):
    cache=getattr(PG_REQUEST_CACHE,'goals',None)
    key=str(w) if isinstance(w,str) else iso(w)
    if cache is not None and key in cache:return cache[key]
    shared=shared_get(('goals',key))
    if shared is not None:
        if cache is not None:cache[key]=shared
        return shared
    db_week=scope_date(key)
    sql='SELECT '+','.join(PG_GOAL_COLUMNS)+' FROM public.'+PG_GOALS+' WHERE week=%s AND id<>%s'
    try:rows=operacional.request_rows(sql,[db_week,'__schema__'],('id','week','metric','uid','target','direction'))
    except ValueError:
        sample={k:'' for k in PG_GOAL_COLUMNS};sample.update(id='__schema__',week='',metric='',uid='0',target='',direction='>=',actor='',updated_at='')
        pg_import(PG_GOALS,'id',[sample],True)
        rows=operacional.request_rows(sql,[db_week,'__schema__'],('id','week','metric','uid','target','direction'))
    rows=[r for r in rows if str(r.get('id','')).startswith(key+'|')]
    if cache is not None:cache[key]=rows
    shared_set(('goals',key),rows)
    return rows

def ensure_vm_goal_reason_tables():
    """Create/upgrade the two VM tables through the authenticated JT API before serving the UI."""
    goal_sample={k:'' for k in PG_GOAL_COLUMNS}
    goal_sample.update(id='__schema__',week='',metric='',uid='0',target='',direction='>=',actor='',updated_at='')
    reason_sample={k:'' for k in PG_COLUMNS}
    reason_sample.update(id='__schema__',week='',metric='',uid='0',code='',weekly_value='',monthly_value='',target='',minimum='',status='',sc_reason='',manager_reason='',sc_actor='',manager_actor='',updated_at='')
    pg_import(PG_GOALS,'id',[goal_sample],True)
    pg_import(PG_TABLE,'id',[reason_sample],True)
    scope=iso(week(today()))
    pg_read_goals(scope)
    pg_select_reasons(scope,'SLA')
    return True
def pg_record_id(w,m,uid,code):return f'{str(w) if isinstance(w,str) else iso(w)}|{m}|{uid}|{code}'
def read_reasons(c,w,m):
    global PG_ERROR
    key=str(w) if isinstance(w,str) else iso(w)
    rows=pg_select_reasons(key,m)
    remote={(int(r['uid']),str(r['code'])):r for r in rows}
    # Import only matching legacy records that do not already exist in the VM.
    with app.db() as local:
        legacy=local.execute('SELECT week,metric,uid,code,sc_reason,manager_reason,actor FROM meeting_reasons WHERE week=? AND metric=?',(key,m)).fetchall()
        batch=[]
        for r in legacy:
            ident=pg_record_id(key,m,r['uid'],r['code'])
            if ident in {str(row.get('id','')) for row in rows}:continue
            batch.append(dict(zip(PG_COLUMNS,[ident,scope_date(key),m,str(r['uid']),r['code'],'','','','','',r['sc_reason'] or '',r['manager_reason'] or '',str(r['actor'] or ''),'',''])))
        if batch:
            pg_import(PG_TABLE,'id',batch)
            shared_drop(('reasons',key,m))
            rows=pg_select_reasons(key,m)
    PG_ERROR=''
    return {(int(r['uid']),str(r['code'])):r for r in rows}
def goals_for(c,start,end=None):
    global PG_GOAL_ERROR
    scope=period_key(start,end) if end is not None else iso(week(start))
    full_week=end is None or (start==week(start) and end==start+timedelta(days=6))
    goals={k:dict(v) for k,v in week_goals(c,start).items()} if full_week else {}
    try:
        rows=pg_read_goals(scope);PG_GOAL_ERROR=''
        remote_ids={str(r['id']) for r in rows}
        missing=[]
        for (uid,metric),goal in goals.items():
            ident=f'{scope}|{metric}|{uid}'
            if ident not in remote_ids:
                missing.append(dict(zip(PG_GOAL_COLUMNS,[ident,scope_date(scope),metric,str(uid),str(goal['target']),goal.get('direction') or METRICS[metric][1],'0',__import__('datetime').datetime.now().astimezone().isoformat(timespec='seconds')])))
        if missing:
            pg_import(PG_GOALS,'id',missing)
            rows.extend(missing)
            cache=getattr(PG_REQUEST_CACHE,'goals',None)
            if cache is not None:cache[scope]=rows
    except (ValueError,OSError,RuntimeError) as ex:
        PG_GOAL_ERROR=str(ex);return goals
    for r in rows:
        uid=int(r['uid']);metric=str(r['metric'])
        if uid<=0:continue
        if r['target']!='':
            key=(uid,metric)
            if key in goals:
                goals[key]['target']=float(r['target'])
            else:
                goals[key]={'id':r['id'],'user_id':uid,'metric':metric,'target':float(r['target']),'direction':r['direction'] or METRICS[metric][1],'value':None,'complete':0,'source':'Meta semanal PostgreSQL'}
    return goals
def pg_read_attendance(day):
    if RENDER_PERSISTENCE:
        with app.db() as c:return [dict(r) for r in c.execute('SELECT day,uid,status,reason,actor FROM attendance_jt WHERE day=?',(iso(day),)).fetchall()]
    sql='SELECT '+','.join(PG_ATT_COLUMNS)+' FROM public.'+PG_ATT_TABLE+' WHERE day=%s AND id<>%s'
    try:return operacional.request_rows(sql,[iso(day),'__schema__'],('id','day','uid','status','reason'))
    except ValueError:
        sample={k:'' for k in PG_ATT_COLUMNS};sample.update(id='__schema__',day='',uid='0',status='',reason='',actor='',updated_at='')
        pg_import(PG_ATT_TABLE,'id',[sample],True)
        return operacional.request_rows(sql,[iso(day),'__schema__'],('id','day','uid','status','reason'))
def read_attendance(c,day):
    if RENDER_PERSISTENCE:
        return {int(r['uid']):r for r in pg_read_attendance(day)}
    rows=pg_read_attendance(day)
    with app.db() as local:
        local.execute('CREATE TABLE IF NOT EXISTS central_sync(name TEXT PRIMARY KEY,done INTEGER NOT NULL DEFAULT 0)')
        marker=local.execute("SELECT done FROM central_sync WHERE name='attendance_to_postgres'").fetchone()
        if not marker or not marker[0]:
            old=local.execute('SELECT day,uid,status,reason,actor FROM attendance_jt').fetchall()
            if old:
                batch=[]
                for r in old:
                    ident=f'{r["day"]}|{r["uid"]}'
                    batch.append(dict(zip(PG_ATT_COLUMNS,[ident,r['day'],str(r['uid']),r['status'],r['reason'] or '',str(r['actor'] or ''),__import__('datetime').datetime.now().astimezone().isoformat(timespec='seconds')])))
                pg_import(PG_ATT_TABLE,'id',batch)
            local.execute("INSERT INTO central_sync(name,done) VALUES('attendance_to_postgres',1) ON CONFLICT(name) DO UPDATE SET done=1")
    return {int(r['uid']):r for r in pg_read_attendance(day)}
def save_pg_attendance(day,uid,status,reason,actor,old_status,old_reason):
    if RENDER_PERSISTENCE:
        current=next((r for r in pg_read_attendance(day) if int(r['uid'])==uid),None)
        prior_status=str(current.get('status','') if current else '')
        prior_reason=str(current.get('reason','') if current else '')
        if (prior_status,prior_reason)!=(old_status,old_reason):raise ValueError('Presença já alterada no PostgreSQL. Atualize a tela e tente novamente.')
        return
    rows=pg_read_attendance(day);current=next((r for r in rows if int(r['uid'])==uid),None)
    prior_status=str(current.get('status','') if current else '');prior_reason=str(current.get('reason','') if current else '')
    if (prior_status,prior_reason)!=(old_status,old_reason):raise ValueError('Presença já alterada no PostgreSQL. Atualize a tela e tente novamente.')
    ident=f'{iso(day)}|{uid}'
    rec=dict(zip(PG_ATT_COLUMNS,[ident,iso(day),str(uid),status,reason,str(actor),__import__('datetime').datetime.now().astimezone().isoformat(timespec='seconds')]))
    try:pg_import(PG_ATT_TABLE,'id',[rec])
    except ValueError:
        sample={k:'' for k in PG_ATT_COLUMNS};sample.update(id='__schema__',day='',uid='0',status='',reason='',actor='',updated_at='')
        pg_import(PG_ATT_TABLE,'id',[sample],True);pg_import(PG_ATT_TABLE,'id',[rec])
    verify=next((r for r in pg_read_attendance(day) if int(r['uid'])==uid),None)
    if not verify or str(verify.get('status',''))!=status or str(verify.get('reason',''))!=reason:raise ValueError('PostgreSQL não confirmou a presença. Atualize e tente novamente.')

def save_pg_goal(w,m,uid,target,actor):
    key=str(w) if isinstance(w,str) else iso(w)
    rec=dict(zip(PG_GOAL_COLUMNS,[f'{key}|{m}|{uid}',scope_date(key),m,str(uid),str(target),METRICS[m][1],str(actor),__import__('datetime').datetime.now().astimezone().isoformat(timespec='seconds')]))
    try:pg_import(PG_GOALS,'id',[rec])
    except ValueError:
        sample={k:'' for k in PG_GOAL_COLUMNS};sample.update(id='__schema__',week='',metric='',uid='0',target='',direction='>=',actor='',updated_at='')
        pg_import(PG_GOALS,'id',[sample],True);pg_import(PG_GOALS,'id',[rec])
    cache=getattr(PG_REQUEST_CACHE,'goals',None)
    shared_drop(('goals',key))
    if cache is not None:
        rows=cache.setdefault(key,[])
        existing=next((i for i,row in enumerate(rows) if row.get('id')==rec['id']),None)
        if existing is None:rows.append(rec)
        else:rows[existing]=rec
def save_pg_reason(c,w,m,uid,code,reason,admin,actor,weekly,monthly,target,minimum,status,expected):
    key=str(w) if isinstance(w,str) else iso(w)
    rows=pg_select_reasons(w,m);current=next((r for r in rows if int(r['uid'])==uid and str(r['code'])==code),None)
    field='manager_reason' if admin else 'sc_reason';old=str(current.get(field,'') if current else '')
    if old!=expected:raise ValueError('Justificativa já alterada no PostgreSQL. Atualize a tela e tente novamente.')
    rec={k:str(current.get(k,'') if current else '') for k in PG_COLUMNS}
    rec.update(id=pg_record_id(key,m,uid,code),week=scope_date(key),metric=m,uid=str(uid),code=code,weekly_value='' if weekly is None else str(weekly),monthly_value='' if monthly is None else str(monthly),target='' if target is None else str(target),minimum='' if minimum is None else str(minimum),status=status,updated_at=__import__('datetime').datetime.now().astimezone().isoformat(timespec='seconds'))
    rec[field]=reason;rec['manager_actor' if admin else 'sc_actor']=str(actor)
    try:pg_import(PG_TABLE,'id',[rec])
    except ValueError:
        sample={k:'' for k in PG_COLUMNS};sample.update(id='__schema__',week='',metric='',uid='0',code='',weekly_value='',monthly_value='',target='',minimum='',status='',sc_reason='',manager_reason='',sc_actor='',manager_actor='',updated_at='')
        pg_import(PG_TABLE,'id',[sample],True);pg_import(PG_TABLE,'id',[rec])
    shared_drop(('reasons',key,m))
    verify=next((r for r in pg_select_reasons(key,m) if int(r['uid'])==uid and str(r['code'])==code),None)
    if not verify or str(verify.get(field,''))!=reason:raise ValueError('PostgreSQL não confirmou a gravação. Atualize e tente novamente.')
    shared_drop(('reasons',key,m))
    return old
def byid(users,uid):
    return next((u for u in users if str(u['id'])==str(uid)),None)

def leitura(c,m,start,end,compare_start=None):
    from datetime import datetime
    row,rows=operacional.cache(c,m)
    if m in CLAIM_METRICS and (not rows or any(x.get('_source')!=CLAIM_CACHE_SOURCE for x in rows)):
        # Invalida a antiga série SQL para as reuniões usarem o mesmo snapshot que o painel.
        row,rows=None,[]
    stale_unique=False
    stale_csat_week=m=='CSAT' and bool(rows) and any(not str(r.get('semana_id') or '').strip() for r in rows)
    query_start=min(start,compare_start or start,date(end.year,end.month,1))
    query_end=min(end,today()-timedelta(days=METRICS[m][2]))
    range_available=query_end>=query_start
    try:
        cached_start=_date_value(row['start']) if row and row['start'] else None
        cached_end=_date_value(row['end']) if row and row['end'] else None
        missing_range=range_available and (not row or cached_start is None or cached_start>query_start or cached_end is None or cached_end<query_end)
    except (KeyError,TypeError,ValueError):missing_range=True
    try:age=__import__('time').time()-datetime.fromisoformat(str(row['checked_at'])).timestamp() if row and row['checked_at'] else float('inf')
    except (ValueError,TypeError):age=float('inf')
    needs_refresh=range_available and (stale_unique or stale_csat_week or missing_range or age>=INDICATOR_REFRESH_TTL or not row or bool(row and row['error']))
    if not range_available:
        return ((dict(row,error=''),rows) if row else (None,[])),'Período ainda sem data disponível para este indicador'
    if needs_refresh:
        start_refresh(m,query_start,query_end)
    if row and (rows or not row['error']) and not stale_csat_week:
        stamp=str(row['checked_at'] or 'última carga disponível')
        state=' · atualizando em segundo plano' if needs_refresh else ''
        return (dict(row,error=''),rows),'PostgreSQL · carga '+stamp+state
    if needs_refresh:
        return (None,[]),'Buscando primeira carga em segundo plano'
    try:
        rows=operacional.fetch(m,iso(query_start),iso(end))
        stamp=datetime.now().astimezone().isoformat(timespec='seconds')
        operacional.init(c)
        c.execute('INSERT INTO operational_cache(metric,start,end,rows_json,checked_at,error) VALUES(?,?,?,?,?,?) ON CONFLICT(metric) DO UPDATE SET start=excluded.start,end=excluded.end,rows_json=excluded.rows_json,checked_at=excluded.checked_at,error=excluded.error',(m,iso(query_start),iso(end),json.dumps(rows,ensure_ascii=False),stamp,''))
        return ({'start':iso(query_start),'end':iso(end),'error':'','checked_at':stamp},rows),'PostgreSQL · consulta '+datetime.now().astimezone().strftime('%d/%m %H:%M:%S')
    except (ValueError,OSError,RuntimeError) as ex:
        if row and not stale_unique:
            return (dict(row,error=''),rows),'Consulta indisponível · última carga local: '+str(row['checked_at'])
        return (None,[]),'PostgreSQL indisponível · sem carga válida. '+str(ex)

def start_refresh(metric,query_start,end):
    with INDICATOR_REFRESH_LOCK:
        if metric in INDICATOR_REFRESHING:return
        INDICATOR_REFRESHING.add(metric)
    def worker():
        from datetime import datetime
        try:
            rows=operacional.fetch(metric,iso(query_start),iso(end))
            stamp=datetime.now().astimezone().isoformat(timespec='seconds')
            with app.db() as connection:
                operacional.init(connection)
                connection.execute('INSERT INTO operational_cache(metric,start,end,rows_json,checked_at,error) VALUES(?,?,?,?,?,?) ON CONFLICT(metric) DO UPDATE SET start=excluded.start,end=excluded.end,rows_json=excluded.rows_json,checked_at=excluded.checked_at,error=excluded.error',(metric,iso(query_start),iso(end),json.dumps(rows,ensure_ascii=False),stamp,''))
        except (ValueError,OSError,RuntimeError):
            pass
        finally:
            with INDICATOR_REFRESH_LOCK:INDICATOR_REFRESHING.discard(metric)
    threading.Thread(target=worker,name='indicator-refresh-'+metric.replace(' ','-'),daemon=True).start()

REFRESH = r"""document.addEventListener('DOMContentLoaded',()=>{
  const table=document.querySelector('#bases'), search=document.querySelector('#busca'), filter=document.querySelector('#situacao');
  const rows=table?[...table.querySelectorAll('tr[data-base]')]:[];
  const fold=v=>v.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
  function apply(){
    let visible=0;
    for(const row of rows){
      const match=fold(row.dataset.base).includes(fold(search.value))&&(!filter.value||row.dataset.group===filter.value);
      row.hidden=!match;if(match)visible++;
      const evidence=row.nextElementSibling;if(evidence?.classList.contains('evidence-row'))evidence.hidden=!match;
    }
    document.querySelector('#encontradas').textContent=visible+' de '+rows.length+' bases';
  }
  if(search){search.addEventListener('input',apply);filter.addEventListener('change',apply);apply()}
  for(const select of document.querySelectorAll('select[name=status]')){
    const label=select.form.querySelector('input[name=reason]').closest('label');
    function toggle(){label.hidden=select.value!=='Ausente';label.querySelector('input').required=!label.hidden}
    select.addEventListener('change',toggle);toggle();
  }
  let editing=false;
  const dirty=event=>{if(event.target.closest('form'))editing=true};
  document.addEventListener('input',dirty);document.addEventListener('change',dirty);
  for(const form of document.querySelectorAll('form[method=post]')){
    form.addEventListener('submit',()=>{const b=form.querySelector('button[type=submit],button:not([type])');if(b){b.disabled=true;b.textContent='Salvando…'}});
  }
  for(const details of document.querySelectorAll('details.evidence-loader')){
    details.addEventListener('toggle',async()=>{
      if(!details.open||details.dataset.loaded==='1')return;
      const box=details.querySelector('.evidence-content');box.innerHTML='<p class="muted">Consultando os registros da base…</p>';
      let failure;
      for(let attempt=0;attempt<2;attempt++){
        try{
          const response=await fetch(details.dataset.url,{credentials:'same-origin',cache:'no-store'});
          const html=await response.text();
          if(!response.ok)throw new Error('HTTP '+response.status);
          box.innerHTML=html;details.dataset.loaded='1';return;
        }catch(error){
          failure=error;
          if(attempt===0)await new Promise(resolve=>setTimeout(resolve,700));
        }
      }
      console.error('Falha ao consultar remessas:',failure);
      box.innerHTML='<p class="bad">A conexão caiu durante a consulta. Feche e abra para tentar novamente.</p>'
    });
  }
  const current=document.querySelector('.indicators .on');if(current)current.parentElement.scrollLeft=Math.max(0,current.offsetLeft-current.parentElement.offsetLeft-55);
  const live=document.querySelector('.live');
  const initialLoading=document.body.innerText.includes('Buscando primeira carga em segundo plano');
  const retryKey='indicator-refresh:'+location.pathname+location.search;
  if(!editing&&(initialLoading||live?.dataset.refreshing==='1')){
    const attempts=Number(sessionStorage.getItem(retryKey)||'0');
    if(attempts<30){sessionStorage.setItem(retryKey,String(attempts+1));setTimeout(()=>location.reload(),2000)}
  }else if(!initialLoading&&live?.dataset.refreshing!=='1'){
    sessionStorage.removeItem(retryKey);
  }
  setInterval(()=>{if(document.querySelector('.live')&&!editing&&!document.hidden&&!document.querySelector('details[open]')&&!search?.value&&!filter?.value&&!['INPUT','TEXTAREA','SELECT','BUTTON','A'].includes(document.activeElement.tagName))location.reload()},300000);
});"""

EVIDENCE_CACHE={};EVIDENCE_CACHE_LOCK=threading.Lock();EVIDENCE_CACHE_TTL=180
def _evidence_scope_codes(u):
    return {b.strip().split(' · ',1)[0] for b in str(u['bases'] or '').split(',') if b.strip()}
def fetch_base_evidence(metric,start,end,u,code):
    key=(metric,start,end,str(u['id']),str(code));now=__import__('time').monotonic()
    with EVIDENCE_CACHE_LOCK:
        cached=EVIDENCE_CACHE.get(key)
        if cached and now-cached[0]<EVIDENCE_CACHE_TTL:return cached[1]
    rm=operacional.RM;sc=str(u['source_name'] or u['name']);base=str(code);rows=[]
    if metric in CLAIM_METRICS:
        url=os.environ.get('JPM_AVARIA_URL') or os.environ.get('JT_AVARIA_URL') or 'https://j-t-avaria-extravio-pnr.onrender.com'
        parsed=urllib.parse.urlparse(url)
        if parsed.scheme!='https' or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:raise ValueError('URL da fonte oficial de arbitragem inválida.')
        req=urllib.request.Request(url.rstrip('/')+'/api/dados',headers={'Accept':'application/json'},method='GET')
        with urllib.request.urlopen(req,timeout=90) as response:payload=json.load(response)
        if not isinstance(payload,dict) or not isinstance(payload.get('rows'),list):raise ValueError('Resposta inválida da fonte de arbitragem.')
        def norm(value):return app.norm(str(value or ''))
        final={'PROCESSO ENCERRADO','ARBITRAGEM FINALIZADA'}
        for item in payload['rows']:
            if not isinstance(item,dict) or item.get('tipo')!=metric:continue
            day=str(item.get('fechada_em') or item.get('data') or '')[:10]
            if not day or not start<=day<=end or str(item.get('codigo_base') or item.get('base') or '').strip()!=base:continue
            if norm(item.get('status')) not in final or norm(item.get('situacao_financeira')) not in ('','FINALIZADO'):continue
            owners={norm(item.get(field)) for field in ('coordenador','supervisor') if item.get(field)}
            if norm(sc) not in owners:continue
            rows.append({'dia':day,'base':base,'remessa':str(item.get('remessa') or item.get('numero_remessa') or item.get('tracking') or ''),'detail':item})
    else:
        ident=_remessa_identifier('r')
        common="COALESCE(NULLIF(to_jsonb(r)->>'ticket',''),NULLIF(to_jsonb(r)->>'tracking',''),NULLIF(to_jsonb(r)->>'declaracao',''))"
        if metric in ('1BD','5CD'):
            table='jt_1bd_registros' if metric=='1BD' else 'jt_5cd_registros'
            day='data_avaliacao' if metric=='1BD' else 'data_relatorio'
            sql=f"""SELECT r.{day}::text AS dia,g.codigo::text AS base,COALESCE({ident},'') AS remessa,
                {common} AS referencia,to_jsonb(r)::text AS detalhe
                FROM public.{table} r JOIN public.jt_1bd_gestao g ON g.base_chave=r.base_chave
                WHERE r.{day} BETWEEN %s AND %s AND upper(trim(g.rm))=upper(trim(%s))
                  AND upper(trim(g.sc))=upper(trim(%s)) AND g.codigo::text=%s
                ORDER BY r.{day},remessa LIMIT 201"""
            params=[start,end,rm,sc,base]
        elif metric=='CSAT':
            code_expr=operacional.code('r')
            sql=f"""SELECT r.data_avaliacao::text AS dia,{code_expr} AS base,COALESCE({ident},'') AS remessa,
                {common} AS referencia,to_jsonb(r)::text AS detalhe
                FROM public.jt_csat_registros r WHERE r.data_avaliacao BETWEEN %s AND %s
                  AND upper(trim(r.rm))=upper(trim(%s)) AND upper(trim(r.sc))=upper(trim(%s))
                  AND {code_expr}=%s ORDER BY r.data_avaliacao,remessa LIMIT 201"""
            params=[start,end,rm,sc,base]
        elif metric in UNIQUE_PACKAGE_METRICS:
            code_expr=operacional.code('r');indicator='sem_mov' if metric=='SEM MOV' else 'retidos'
            sql=f"""SELECT r.data::text AS dia,{code_expr} AS base,COALESCE({ident},'') AS remessa,
                {common} AS referencia,to_jsonb(r)::text AS detalhe
                FROM public.sem_mov_retidos_detalhe r WHERE r.data BETWEEN %s AND %s
                  AND upper(trim(r.rm))=upper(trim(%s)) AND upper(trim(r.sc))=upper(trim(%s))
                  AND r.indicador=%s AND r.aging_valor>3 AND {code_expr}=%s
                  AND {_claim_exclusion_sql()} AND {ident} IS NOT NULL
                ORDER BY r.data,remessa LIMIT 201"""
            params=[start,end,rm,sc,indicator,base]
        elif metric=='C2C':
            sql="""SELECT r.data_envio::date::text AS dia,b.codigo_base::text AS base,trim(r.remessa) AS remessa,
                COALESCE(NULLIF(to_jsonb(r)->>'ticket',''),NULLIF(to_jsonb(r)->>'tracking','')) AS referencia,
                to_jsonb(r)::text AS detalhe
                FROM public.c2c_remessas r JOIN public.c2c_bases b ON b.codigo_base=r.base_key
                WHERE r.data_envio::date BETWEEN %s AND %s AND upper(trim(b.rm))=upper(trim(%s))
                  AND upper(trim(b.sc))=upper(trim(%s)) AND b.ativo=TRUE AND b.codigo_base::text=%s
                  AND NULLIF(trim(r.remessa),'') IS NOT NULL ORDER BY r.data_envio,remessa LIMIT 201"""
            params=[start,end,rm,sc,base]
        elif metric in ('T0','Shipping Time'):
            table='t0_diario' if metric=='T0' else 'shipping_time_diario';day='data'
            code_expr=operacional.code('r')
            extra=" AND upper(trim(r.rm))=upper(trim(%s))" if metric=='T0' else ''
            sql=f"""SELECT r.{day}::text AS dia,{code_expr} AS base,COALESCE({ident},'') AS remessa,
                {common} AS referencia,to_jsonb(r)::text AS detalhe
                FROM public.{table} r WHERE r.{day} BETWEEN %s AND %s AND upper(trim(r.sc))=upper(trim(%s))
                  AND {code_expr}=%s{extra} ORDER BY r.{day},remessa LIMIT 201"""
            params=[start,end,sc,base]+([rm] if metric=='T0' else [])
        elif metric=='Custo':
            return {'rows':[],'message':'O Custo é publicado por competência e não possui remessas individuais na fonte.'}
        elif metric=='SLA':
            return {'rows':[],'message':'SLA Resumo: a fonte consultada contém somente totais consolidados, sem remessas individuais.'}
        else:return {'rows':[],'message':'A fonte deste indicador não disponibiliza registros por remessa.'}
        records=operacional.request_rows(sql,params,('dia','base','remessa','detalhe'))
        for record in records:
            detail=record.get('detalhe')
            if isinstance(detail,str):
                try:detail=json.loads(detail)
                except ValueError:detail={}
            rows.append({'dia':record.get('dia'),'base':record.get('base'),'remessa':record.get('remessa') or record.get('referencia') or '','detail':detail if isinstance(detail,dict) else {}})
    result={'rows':rows[:200],'truncated':len(rows)>200,'message':'','metric':metric}
    with EVIDENCE_CACHE_LOCK:EVIDENCE_CACHE[key]=(now,result)
    return result
def render_evidence(data):
    if data.get('message'):return '<p class="muted">'+e(data['message'])+'</p>'
    rows=data.get('rows') or []
    if not rows:return '<p class="muted">Nenhuma remessa ou registro individual nesta base e período.</p>'
    metric=data.get('metric','')
    private_tokens=('cpf','telefone','celular','email','e-mail','endereco','endereço','destinatario','destinatário','cliente_nome','nome_cliente')
    def first(record,keys):
        for key in keys:
            value=record.get(key)
            if value not in (None,''):return str(value)
        return ''
    out=['<div class="evidence-table-wrap"><table class="evidence-table"><tr><th>Data</th><th>Remessa</th><th>Situação</th><th>Valor</th><th>Informações</th></tr>']
    for index,row in enumerate(rows,1):
        detail=row.get('detail') or {}
        day=str(row.get('dia') or first(detail,('data','data_avaliacao','data_relatorio','fechada_em','declarada_em','data_envio')))[:10]
        shipment=str(row.get('remessa') or first(detail,('remessa','numero_remessa','codigo_remessa','num_remessa','shipment_id','waybill','tracking','ticket')) or 'Sem número individual')
        status=first(detail,('status','entregue','avaliacao','situacao_financeira','aging_valor','categoria','tipo'))
        if metric=='1BD':
            flag=str(detail.get('entregue','')).strip().lower()
            if flag:status='Entregue' if flag in ('1','true','t','sim','yes','s','positivo','entregue') else 'Não entregue'
        elif metric=='CSAT':
            flag=str(detail.get('avaliacao','')).strip().lower()
            if flag:status='Positiva' if flag in ('1','true','t','sim','yes','s','positivo') else 'Negativa'
        amount=first(detail,('valor','valor_centavos','valor_arbitrado','custo'))
        if amount and 'centavos' in ' '.join(detail.keys()).lower():
            try:amount=fmt(float(amount)/100,'Avaria')
            except (TypeError,ValueError):pass
        elif amount and any(key in detail for key in ('valor','valor_arbitrado','custo')):
            try:amount=fmt(float(amount),'Avaria')
            except (TypeError,ValueError):pass
        extras=[]
        for key,value in detail.items():
            k=str(key)
            if any(token in k.lower() for token in private_tokens) or value in (None,''):continue
            if k.lower() in {'remessa','numero_remessa','codigo_remessa','num_remessa','shipment_id','waybill','tracking','ticket','status','entregue','avaliacao','situacao_financeira','valor','valor_centavos','valor_arbitrado','custo'}:continue
            text=str(value).strip()
            if text:extras.append((k,text[:240]))
            if len(extras)>=20:break
        info='<details><summary>Ver dados da remessa</summary><dl>'+''.join('<dt>'+e(k)+'</dt><dd>'+e(v)+'</dd>' for k,v in extras)+'</dl></details>' if extras else '—'
        out.append('<tr><td>'+e(day or '—')+'</td><td>'+e(shipment)+'</td><td>'+e(status or '—')+'</td><td>'+e(amount or '—')+'</td><td>'+info+'</td></tr>')
    out.append('</table></div>')
    if data.get('truncated'):out.append('<p class="muted">Exibindo as primeiras 200 remessas; reduza o período para ver o restante.</p>')
    return ''.join(out)

class Portal(original):
    def send_header(self,key,value):
        if key.lower()=='content-security-policy':
            import hashlib,base64
            digest=base64.b64encode(hashlib.sha256(REFRESH.encode()).digest()).decode()
            value=value.replace("script-src ","script-src 'sha256-"+digest+"' ")
        return super().send_header(key,value)
    def do_GET(self):
        reset_pg_request_cache()
        route=urlsplit(self.path)
        if route.path=='/api/remessas':
            self.remessas(route.query);return
        if route.path not in ('/','/meeting'):return super().do_GET()
        self.sid,self.sess,self.u=self.session()
        if not self.u:return self.login_page()
        q={k:v[0] for k,v in parse_qs(route.query).items()}
        try:
            with app.db() as c:self.page('Central de reuniões',self.workspace(c,q))
        except (ValueError,KeyError):self.error('Filtro inválido.')
    def remessas(self,query):
        self.sid,self.sess,self.u=self.session()
        if not self.u:
            body='<p class="bad">Faça login novamente para consultar as remessas.</p>'
        else:
            q={k:v[0] for k,v in parse_qs(query).items()}
            try:
                metric=q.get('m','');start=valid_day(q.get('start',''));end=valid_day(q.get('end',''));uid=int(q.get('uid','0'));code=q.get('base','').strip()
                if metric not in METRICS or metric=='SLA' or not code or end<start or (end-start).days>366:raise ValueError('Filtro de remessas inválido.')
                with app.db() as c:
                    users=ficha.participants(c,self.u);u=byid(users,uid)
                    if not u or (self.u['role']!='admin' and int(u['id'])!=int(self.u['id'])):raise ValueError('Acesso restrito a este S/C.')
                    if code not in _evidence_scope_codes(u):raise ValueError('Base fora da gestão do S/C selecionado.')
                result=fetch_base_evidence(metric,iso(start),iso(end),u,code)
                body=render_evidence(result)
            except (KeyError,ValueError,OSError,RuntimeError,urllib.error.URLError) as exc:
                body='<p class="bad" role="alert">Não foi possível carregar as remessas: '+e(str(exc))+'</p>'
        self.send_response(200)
        self.send_header('Content-Type','text/html; charset=utf-8')
        self.send_header('Cache-Control','no-store')
        self.end_headers()
        self.wfile.write(body.encode('utf-8'))
    def workspace(self,c,q):
        global PG_ERROR,PG_GOAL_ERROR
        admin=self.u['role']=='admin'
        users=ficha.participants(c,self.u)
        if not users:return '<h1>Central de reuniões</h1><a href="/profiles">Cadastrar S/C</a>'
        u=byid(users,q.get('uid')) or users[0]
        uid=u['id']; m=q.get('m','SLA')
        if m not in METRICS:raise ValueError()
        view=q.get('view','geral' if admin else 'reuniao')
        if view not in ('geral','reuniao','presenca'):view='geral' if admin else 'reuniao'
        weekday=q.get('weekday') or METRIC_WEEKDAY.get(m,'seg')
        if weekday not in WEEKDAY_METRICS:weekday='seg'
        if view=='reuniao' and m not in WEEKDAY_METRICS[weekday][1]:m=WEEKDAY_METRICS[weekday][1][0]
        default_start=week(today())-timedelta(days=7)
        start=valid_day(q.get('start',iso(default_start)))
        end=valid_day(q.get('end',iso(start+timedelta(days=6))))
        if end<start:raise ValueError('A data final precisa ser igual ou posterior à data inicial.')
        if (end-start).days>365:raise ValueError('Selecione um período de até 366 dias.')
        if m=='Custo':
            # Custo é publicado por competência mensal; compara mês selecionado com o anterior.
            start=date(start.year,start.month,1)
            next_month=date(start.year+(start.month==12),1 if start.month==12 else start.month+1,1)
            end=next_month-timedelta(days=1)
            prev_end=start-timedelta(days=1)
            prev_start=date(prev_end.year,prev_end.month,1)
            nxt_start,nxt_end=next_period(start,end,m)
        else:
            duration=end-start+timedelta(days=1)
            prev_start=start-duration;prev_end=start-timedelta(days=1)
            nxt_start,nxt_end=next_period(start,end,m)
        w=week(start);meeting_week=w+timedelta(days=7);prev=week(prev_start);nxt=week(nxt_start)
        scope=period_key(start,end);next_scope=period_key(nxt_start,nxt_end)
        ctx=dict(w=iso(w),start=iso(start),end=iso(end),scope=scope,uid=uid,m=m,view=view,weekday=weekday)
        nav=[('geral','Visão geral'),('reuniao','Reunião diária'),('presenca','Presença')]
        out=['<div class="mast"><div><small>Regional Orlean</small><h1>Central de reuniões</h1></div><div class="weekmark">'+e(period_label(start,end))+'</div></div><nav class="primary" aria-label="Navegação principal">'+''.join(f'<a class="{"on" if v==view else ""}" href="{link(**(ctx|{"view":v}))}">{label}</a>' for v,label in nav)+'</nav>']
        if q.get('ok'):
            if q.get('meta_salva'):
                valid_start=valid_day(q.get('vigente_de',''));valid_end=valid_day(q.get('vigente_ate',''))
                out.append('<p role="status">Meta salva. Vigência: '+e(period_label(valid_start,valid_end))+'.</p>')
            else:out.append('<p role="status">Registro salvo.</p>')
        out+=['<form class="filters">'+seal('view',view)+seal('m',m)+seal('weekday',weekday),'<label>Data inicial<input type="date" name="start" value="'+iso(start)+'" required></label>','<label>Data final<input type="date" name="end" value="'+iso(end)+'" required></label>']
        if view=='reuniao':out+=['<label>S/C<select name="uid">'+options([(x['id'],x['name']) for x in users],uid)+'</select></label>']
        out+=['<button>Aplicar</button></form><script>'+REFRESH+'</script>']
        hidden=''.join(seal(k,v) for k,v in ctx.items())
        if view=='presenca':
            meeting_days=[meeting_week+timedelta(days=i) for i in range(5)]
            default_day=min(max(today(),meeting_days[0]),meeting_days[-1])
            try:chosen=date.fromisoformat(q.get('dia',iso(default_day)))
            except ValueError:chosen=default_day
            if chosen not in meeting_days:chosen=default_day
            names=['Segunda','Terça','Quarta','Quinta','Sexta']
            out.append(f'<h2>Presença · {period_label(meeting_days[0],meeting_days[-1])}</h2>')
            out.append('<nav class="weekdays" aria-label="Dias úteis da reunião">'+''.join(f'<a class="{"on" if d==chosen else ""}" href="{link(**ctx,dia=iso(d))}">{names[i]} {d:%d/%m}</a>' for i,d in enumerate(meeting_days))+'</nav>')
            try:attendance=read_attendance(c,chosen);att_error=''
            except (ValueError,OSError,RuntimeError) as ex:attendance={};att_error=str(ex)
            if att_error:out.append('<p class="bad" role="alert">PostgreSQL da presença indisponível: '+e(att_error)+' · registro não confirmado.</p>')
            for user in users:
                r=attendance.get(int(user['id']))
                status,reason=(str(r.get('status','')),str(r.get('reason',''))) if r else ('','')
                out.append('<section class="attendance"><b>'+e(user['name'])+'</b><small>'+e(status or ('Indisponível' if att_error else 'A registrar'))+'</small>')
                if admin and not att_error:
                    fields=hidden+seal('dia',chosen)+seal('person',user['id'])+seal('prior',status)+seal('oldreason',reason)+'<label>Presença<select name="status" required>'+options([('','Selecionar'),('Presente','Presente'),('Ausente','Ausente')],status)+'</select></label><label>Motivo da ausência<input name="reason" value="'+e(reason)+'"></label>'
                    out.append(self.form('/gravar/presenca',fields,'Salvar presença'))
                else:out.append('<p>'+e(status or ('Registro não disponível' if att_error else 'Ainda não registrada'))+' '+e(reason)+'</p>')
                out.append('</section>')
            return ''.join(out)
        if view=='geral':
            out.append('<nav class="indicators all-indicators" aria-label="Todos os indicadores">'+''.join(f'<a class="{"on" if metric==m else ""}" href="{link(**(ctx|{"m":metric,"weekday":METRIC_WEEKDAY.get(metric,weekday)}))}">{e(metric)}</a>' for metric in METRICS)+'</nav>')
        else:
            out.append('<nav class="weekdays" aria-label="Dia da reunião">'+''.join(f'<a class="{"on" if day==weekday else ""}" href="{link(**(ctx|{"weekday":day,"m":metrics[0]}))}">{label}</a>' for day,(label,metrics) in WEEKDAY_METRICS.items())+'</nav>')
            day_metrics=WEEKDAY_METRICS[weekday][1]
            out.append('<nav class="indicators" aria-label="Indicadores de '+e(WEEKDAY_METRICS[weekday][0])+'">'+''.join(f'<a class="{"on" if metric==m else ""}" href="{link(**(ctx|{"m":metric}))}">{e(metric)}</a>' for metric in day_metrics)+'</nav>')
        current=goals_for(c,start,end);past=goals_for(c,prev_start,prev_end);planned=goals_for(c,nxt_start,nxt_end)
        metric_cache,status=leitura(c,m,start,end,prev_start)
        month_bounds=month_period(start,m,end);month_cache=metric_cache;month_error=''
        if not metric_cache or not metric_cache[0]:month_error='Sem carga disponível para o período.'
        refreshing='em segundo plano' in status
        cache_stamp=str(metric_cache[0]['checked_at'] or '') if metric_cache and metric_cache[0] else ''
        out.append('<p class="live" role="status" data-refreshing="'+('1' if refreshing else '0')+'" data-checked-at="'+e(cache_stamp)+'">'+e(status)+'</p>')
        day_heading=f'{e(WEEKDAY_METRICS[weekday][0])} · ' if view=='reuniao' else ''
        cost_note='<p class="muted">Custo: total contábil por S/C e estimativa tarifária parcial por base são exibidos separados; não some os valores das bases ao total do S/C.</p>' if m=='Custo' else ''
        out.append(f'<h2>{day_heading}{e(m)} · {period_label(start,end)}</h2><p>Próximo período {period_label(nxt_start,nxt_end)} · Comparação com {period_label(prev_start,prev_end)}</p>{cost_note}')
        try:replies=read_reasons(c,scope,m)
        except (ValueError,OSError,RuntimeError) as ex:
            replies={};PG_ERROR=str(ex)
        if PG_ERROR or PG_GOAL_ERROR:out.append('<p class="bad" role="alert">PostgreSQL da reunião indisponível: '+e(PG_ERROR or PG_GOAL_ERROR)+' · nenhum salvamento será confirmado sem gravar no banco.</p>')
        if view=='geral':
            ranking=[]
            out.append(f'<div class="scroll"><table><tr><th>S/C</th><th>Acumulado do mês até {month_bounds[1]:%d/%m}</th><th>{period_label(prev_start,prev_end)}</th><th>{period_label(start,end)}</th><th>Variação do período</th><th>Bases fora / justificativas incompletas</th><th>Meta {period_label(nxt_start,nxt_end)}</th></tr>')
            for x in users:
                k=(x['id'],m);g=current.get(k);p=past.get(k)
                s=snap(c,x,m,start,g,metric_cache,end);v=total(s,g);previous_snapshot=snap(c,x,m,prev_start,p,metric_cache,prev_end);before=total(previous_snapshot,p)
                target,minimum,_=performance_limits(c,g,m,w);prev_target,prev_minimum,_=performance_limits(c,p,m,prev);base=s['bases']
                now_parts=metric_components_by_base(x,m,start,end,metric_cache,g)
                past_parts=metric_components_by_base(x,m,prev_start,prev_end,metric_cache,p)
                bad=[b for b,t in base.items() if base_is_offender(t['value'],previous_snapshot['bases'].get(b,{}).get('value'),target,m,now_parts.get(b,{}).get('count'),past_parts.get(b,{}).get('count'))]
                counts=f'{len(bad)} / {sum(not (replies.get((x["id"],b)) and replies[(x["id"],b) ]["sc_reason"].strip() and replies[(x["id"],b)]["manager_reason"].strip()) for b in bad)}' if target is not None and any(t['value'] is not None for t in base.values()) else 'Sem referência'
                goal=planned.get(k)
                sort_value=(v if METRICS[m][1]=='>=' else -v) if v is not None else 0
                month_snapshot=period_snap(c,x,m,month_bounds[0],month_bounds[1],month_cache) if month_cache and month_cache[0] else None
                month_value=month_snapshot.get('value') if month_snapshot else None
                current_parts=metric_components(x,m,start,end,metric_cache,g)
                previous_parts=metric_components(x,m,prev_start,prev_end,metric_cache,p)
                month_parts=metric_components(x,m,month_bounds[0],month_bounds[1],month_cache,g)
                ranking.append(((v is None,sort_value,x['name']),f'<tr><td><a href="{link(**(ctx|{"uid":x["id"],"view":"reuniao"}))}">{e(x["name"])}</a></td><td>{value_html(month_value,m,target,minimum,month_snapshot.get("unique_remessas") if month_snapshot else None,detail=metric_detail(m,month_parts))}</td><td>{value_html(before,m,prev_target,prev_minimum,previous_snapshot.get("unique_remessas"),detail=metric_detail(m,previous_parts))}</td><td>{value_html(v,m,target,minimum,s.get("unique_remessas"),before,metric_detail(m,current_parts))}</td><td>{delta(v,before,m,current_parts.get("count") if current_parts else None,previous_parts.get("count") if previous_parts else None)}</td><td>{counts}</td><td>{fmt(goal["target"] if goal else None,m)}</td></tr>'))
            out.extend(row for _,row in sorted(ranking))
            out.append('</table></div>')
            if not month_cache or not month_cache[0]:out.append('<p class="amber">Acumulado mensal indisponível: '+e(month_error or 'não foi possível consultar o período')+'</p>')
            return ''.join(out)
        key=(uid,m);g=current.get(key);p=past.get(key);future=planned.get(key)
        s=snap(c,u,m,start,g,metric_cache,end);ps=snap(c,u,m,prev_start,p,metric_cache,prev_end)
        v=total(s,g);before=total(ps,p);target,minimum,source=performance_limits(c,g,m,w);prev_target,prev_minimum,_=performance_limits(c,p,m,prev)
        month_snapshot=period_snap(c,u,m,month_bounds[0],month_bounds[1],month_cache) if month_cache and month_cache[0] else None
        month_value=month_snapshot.get('value') if month_snapshot else None
        current_parts=metric_components(u,m,start,end,metric_cache,g);previous_parts=metric_components(u,m,prev_start,prev_end,metric_cache,p)
        month_parts=metric_components(u,m,month_bounds[0],month_bounds[1],month_cache,g)
        month_card=f'<div><small>Acumulado do mês até {month_bounds[1]:%d/%m}</small><b>{value_html(month_value,m,target,minimum,month_snapshot.get("unique_remessas"),detail=metric_detail(m,month_parts))}</b></div>' if month_snapshot else ''
        out.append(f'<section class="performance"><h2>{e(u["name"])}</h2><div class="metrics"><div><small>{period_label(prev_start,prev_end)}</small><b>{value_html(before,m,prev_target,prev_minimum,ps.get("unique_remessas"),detail=metric_detail(m,previous_parts))}</b></div><div><small>{period_label(start,end)}</small><b>{value_html(v,m,target,minimum,s.get("unique_remessas"),before,metric_detail(m,current_parts))}</b></div><div><small>Variação do período</small><b>{delta(v,before,m,current_parts.get("count") if current_parts else None,previous_parts.get("count") if previous_parts else None)}</b></div>{month_card}')
        t=raw(future['target'] if future else None)
        if admin and not (future and future['complete']):
            fields=hidden+seal('old',t)+f'<label>Meta para {period_label(nxt_start,nxt_end)} · {e(METRICS[m][0])}<input type="number" min="0" step="any" name="value" required value="{t}"></label>'
            out.append(self.form('/gravar/meta',fields,'Salvar meta'))
        else:out.append(f'<div><small>Meta {period_label(nxt_start,nxt_end)}</small><b>{fmt(future["target"] if future else None,m)}</b></div>')
        out.append('</div><small>'+e(s['message'])+'</small></section>')
        if not month_cache or not month_cache[0]:out.append('<p class="amber">Acumulado mensal indisponível: '+e(month_error or 'não foi possível consultar o período')+'</p>')
        limit_label='Mínimo aceitável' if METRICS[m][1]=='>=' else 'Máximo aceitável'
        out.append(f'<h2>Bases</h2><p>{e(source)} · Meta {METRICS[m][1]} {fmt(target,m)} · {limit_label} {fmt(minimum,m)}</p>')
        if admin:
            official=raw(ficha.limits(c,m,w))
            out.append('<details><summary>Configurar limite oficial por base</summary>'+self.form('/gravar/limite',hidden+seal('old',official)+f'<label>Vigente desde {period_label(start,end)} · todos os S/C<input type="number" name="value" step="any" min="0" required value="{official}"></label>','Salvar limite')+'</details>')
        present=[t['value'] for t in s['bases'].values() if t['value'] is not None]
        now_by_base=metric_components_by_base(u,m,start,end,metric_cache,g)
        past_by_base=metric_components_by_base(u,m,prev_start,prev_end,metric_cache,p)
        badcodes=[code for code,t in s['bases'].items() if base_is_offender(t['value'],ps['bases'].get(code,{}).get('value'),target,m,now_by_base.get(code,{}).get('count'),past_by_base.get(code,{}).get('count'))]
        pending=sum(not (replies.get((uid,code)) and replies[(uid,code)]['sc_reason'].strip() and replies[(uid,code)]['manager_reason'].strip()) for code in badcodes)
        if present and target is not None:
            out.append(f'<div class="tally"><span><b>{len(present)}</b> com resultado</span><span><b class="bad">{len(badcodes)}</b> fora da meta</span><span><b class="amber">{pending}</b> bases sem as 2 justificativas</span></div>')
        out.append('<div class="tools"><label>Buscar base<input type="search" id="busca" placeholder="Nome ou código"></label><label>Exibir<select id="situacao"><option value="">Todas as bases</option><option value="pendente">Fora · pendentes</option><option value="respondida">Fora · justificadas</option><option value="dentro">Dentro da meta</option><option value="sem">Sem referência</option></select></label><small id="encontradas" aria-live="polite"></small></div>')
        month_snapshot=period_snap(c,u,m,month_bounds[0],month_bounds[1],month_cache) if month_cache and month_cache[0] else None
        month_bases=month_snapshot.get('bases',{}) if month_snapshot else {}
        out.append(f'<div class="scroll"><table id="bases"><tr><th>Base</th><th>Acumulado do mês até {month_bounds[1]:%d/%m}</th><th>{period_label(prev_start,prev_end)}</th><th>{period_label(start,end)}</th><th>Variação do período</th><th>Situação / justificativa</th></tr>')
        codes=set(s['bases'])|set(ps['bases'])|set(month_bases)
        def rank(code):
            x=s['bases'].get(code,{}).get('value')
            y=ps['bases'].get(code,{}).get('value')
            return (not base_is_offender(x,y,target,m,now_by_base.get(code,{}).get('count'),past_by_base.get(code,{}).get('count')), (x if METRICS[m][1]=='>=' else -x) if x is not None else float('inf'),code)
        for code in sorted(codes,key=rank):
            b=s['bases'].get(code,{});old=ps['bases'].get(code,{});mb=month_bases.get(code,{})
            base_label=b.get('label') or old.get('label') or mb.get('label') or code
            monthly_value=mb.get('value');x=b.get('value');y=old.get('value');now_parts=now_by_base.get(code);past_parts=past_by_base.get(code)
            current_count=now_parts.get('count') if now_parts else None;previous_count=past_parts.get('count') if past_parts else None
            bad=base_is_offender(x,y,target,m,current_count,previous_count);entry=replies.get((uid,code));sc_reason=entry['sc_reason'].strip() if entry else '';manager_reason=entry['manager_reason'].strip() if entry else '';complete=bool(sc_reason and manager_reason)
            state=base_status_label(x,y,target,minimum,m,current_count,previous_count)
            group=('respondida' if complete else 'pendente') if bad else ('sem' if target is None or x is None else 'dentro')
            month_base_parts=metric_components(u,m,month_bounds[0],month_bounds[1],month_cache,g,code)
            current_base_parts=metric_components(u,m,start,end,metric_cache,g,code)
            previous_base_parts=metric_components(u,m,prev_start,prev_end,metric_cache,p,code)
            out.append(f'<tr id="base-{e(code)}" data-base="{e(str(code)+" "+base_label)}" data-group="{group}"><td>{e(base_label)}</td><td>{value_html(monthly_value,m,target,minimum,mb.get("unique_remessas"),detail=metric_detail(m,month_base_parts))}</td><td>{value_html(y,m,prev_target,prev_minimum,old.get("unique_remessas"),detail=metric_detail(m,previous_base_parts))}</td><td>{value_html(x,m,target,minimum,b.get("unique_remessas"),y,metric_detail(m,current_base_parts))}</td><td>{delta(x,y,m,current_count,previous_count)}</td><td><strong class="{status_code(x,target,minimum,m)}">{state}</strong>')
            if bad:
                field='manager_reason' if admin else 'sc_reason';value=manager_reason if admin else sc_reason;label='gestor regional' if admin else 'S/C'
                last_label='Última justificativa do S/C' if admin else 'Sua última justificativa'
                last_text=e(sc_reason) if sc_reason else '<span class="amber">Ainda não enviada</span>'
                out.append('<div class="justification-layout"><section class="latest-sc"><strong>'+last_label+'</strong><p>'+last_text+'</p></section><section class="own-justification">')
                if not PG_ERROR:out.append('<details open><summary>'+('Editar' if value else 'Preencher')+' justificativa do '+label+'</summary>'+self.form('/gravar/justificativa',hidden+seal('code',code)+seal('old',value)+'<label>Justificativa do '+label+'<textarea aria-label="Justificativa do '+label+'" name="reason" required>'+e(value)+'</textarea></label>','Salvar justificativa')+'</details>')
                out.append('</section></div>')
            out.append('</td></tr>')
            if m!='SLA':
                evidence_url='/api/remessas?'+urlencode({'m':m,'start':iso(start),'end':iso(end),'uid':uid,'base':code})
                out.append('<tr class="evidence-row"><td colspan="6"><details class="evidence-loader" data-url="'+e(evidence_url)+'"><summary>Ver remessas e informações da base</summary><div class="evidence-content"><p class="muted">Abra para carregar os registros relacionados ao período.</p></div></details></td></tr>')
        if not codes:out.append('<tr><td colspan="6">Sem dados por base disponíveis neste período.</td></tr>')
        return ''.join(out)+'</table></div>'
    def do_POST(self):
        reset_pg_request_cache()
        path=urlsplit(self.path).path
        if not path.startswith('/gravar/'):return super().do_POST()
        self.sid,self.sess,self.u=self.session()
        if not self.u:return self.error('Faça login novamente.',403)
        try:
            size=int(self.headers.get('Content-Length',0))
            if not 0<size<=65536:raise ValueError('Formulário inválido.')
            f={k:v[0].strip() for k,v in parse_qs(self.rfile.read(size).decode(),keep_blank_values=True).items()}
            if not hmac.compare_digest(f.get('csrf',''),self.sess['csrf']):return self.error('Sessão inválida.',403)
            admin=self.u['role']=='admin';w=valid_week(f['w']);m=f['m']
            start=valid_day(f.get('start',iso(w)));end=valid_day(f.get('end',iso(start+timedelta(days=6))))
            if end<start:raise ValueError('A data final precisa ser igual ou posterior à data inicial.')
            scope=period_key(start,end);nxt_start,nxt_end=next_period(start,end,m);next_scope=period_key(nxt_start,nxt_end)
            if m not in METRICS:raise ValueError('Indicador inválido.')
            live=None
            if path=='/gravar/justificativa':
                with app.db() as c:
                    if byid(ficha.participants(c,self.u),int(f['uid'])) is None:return self.error('Acesso restrito.',403)
                    # Salvar usa o snapshot já carregado; não espera a JT API numa requisição de gravação.
                    live=operacional.cache(c,m)
            with app.db() as c:
                c.execute('BEGIN IMMEDIATE')
                uid=int(f['person'] if path=='/gravar/presenca' else f['uid'])
                u=byid(ficha.participants(c,self.u),uid)
                if not u or (path!='/gravar/justificativa' and not admin):return self.error('Acesso restrito.',403)
                ctx=dict(w=iso(w),start=iso(start),end=iso(end),scope=scope,uid=uid,m=m,view='reuniao',weekday=METRIC_WEEKDAY.get(m,'seg'))
                if path=='/gravar/presenca':
                    d=date.fromisoformat(f['dia']);st=f['status'];reason=f['reason'] if st=='Ausente' else ''
                    meeting_days={w+timedelta(days=7+i) for i in range(5)}
                    if d not in meeting_days or st not in ('Presente','Ausente') or (st=='Ausente' and not reason):raise ValueError('Informe o motivo da ausência e selecione uma segunda a sexta da semana da reunião.')
                    r=c.execute('SELECT status,reason FROM attendance_jt WHERE day=? AND uid=?',(iso(d),uid)).fetchone()
                    if (tuple(r) if r else ('',''))!=(f['prior'],f['oldreason']):raise ValueError('Presença já alterada. Atualize a tela.')
                    save_pg_attendance(d,uid,st,reason,self.u['id'],f['prior'],f['oldreason'])
                    c.execute('INSERT INTO attendance_jt(day,uid,status,reason,actor) VALUES(?,?,?,?,?) ON CONFLICT(day,uid) DO UPDATE SET status=excluded.status,reason=excluded.reason,actor=excluded.actor',(iso(d),uid,st,reason,self.u['id']))
                    ctx.update(view='presenca',dia=iso(d))
                elif path=='/gravar/meta':
                    g=goals_for(c,nxt_start,nxt_end).get((uid,m));v=number(f['value'],m)
                    if raw(g['target'] if g else None)!=f['old'] or (g and g['complete']):raise ValueError('Meta alterada ou encerrada. Atualize a tela.')
                    if g and g['target']!=v and isinstance(g.get('id'),int):c.execute("UPDATE goals SET target=?,direction=?,target_mode='absolute',baseline=NULL,baseline_week=NULL,target_change=NULL WHERE id=?",(v,METRICS[m][1],g['id']))
                    if not g and nxt_start==week(nxt_start) and nxt_end==nxt_start+timedelta(days=6):app.add_goal(c,uid,m,v,iso(nxt_start),iso(nxt_end),None,'Pactuada na reunião',self.u['id'])
                    save_pg_goal(next_scope,m,uid,v,self.u['id'])
                elif path=='/gravar/limite':
                    if raw(ficha.limits(c,m,w))!=f['old']:raise ValueError('Limite alterado. Atualize a tela.')
                    c.execute('INSERT INTO base_limits(metric,since,value) VALUES(?,?,?) ON CONFLICT(metric,since) DO UPDATE SET value=excluded.value',(m,iso(w),number(f['value'],m)))
                    if not RENDER_PERSISTENCE:save_pg_goal(w,m,0,number(f['value'],m),self.u['id'])
                elif path=='/gravar/justificativa':
                    code=f['code'];g=goals_for(c,start,end).get((uid,m));s=snap(c,u,m,start,g,live,end);target,minimum,_=performance_limits(c,g,m,w)
                    past_start=start-timedelta(days=7);past_end=end-timedelta(days=7);past_goal=goals_for(c,past_start,past_end).get((uid,m));past_snapshot=snap(c,u,m,past_start,past_goal,live,past_end)
                    current_parts=metric_components(u,m,start,end,live,g,code)
                    previous_parts=metric_components(u,m,past_start,past_end,live,past_goal,code)
                    if not base_is_offender(s['bases'].get(code,{}).get('value'),past_snapshot['bases'].get(code,{}).get('value'),target,m,current_parts.get('count') if current_parts else None,previous_parts.get('count') if previous_parts else None):raise ValueError('Esta base não apresentou aumento de volume ou de valor em relação ao período anterior.')
                    reason=f['reason'];field='manager_reason' if admin else 'sc_reason'
                    if not reason:raise ValueError('A justificativa do seu perfil é obrigatória.')
                    if not reason:raise ValueError('A justificativa do seu perfil é obrigatória.')
                    monthly=period_snap(c,u,m,*month_period(start,m,end),live).get('value') if live else None
                    value=s['bases'].get(code,{}).get('value')
                    reason_status=base_status_label(value,past_snapshot['bases'].get(code,{}).get('value'),target,minimum,m,current_parts.get('count') if current_parts else None,previous_parts.get('count') if previous_parts else None)
                    save_pg_reason(c,scope,m,uid,code,reason,admin,self.u['id'],value,monthly,target,minimum,reason_status,f['old'])
                    c.execute('INSERT OR IGNORE INTO meeting_reasons(week,metric,uid,code,reason,actor,sc_reason,manager_reason) VALUES(?,?,?,?,?,?,?,?)',(scope,m,uid,code,'',self.u['id'],'',''))
                    c.execute(f'UPDATE meeting_reasons SET {field}=?,actor=? WHERE week=? AND metric=? AND uid=? AND code=?',(reason,self.u['id'],scope,m,uid,code))
                else:raise ValueError('Ação inválida.')
                app.audit(c,self.u['id'],path,f'{w} / {uid} / {m}')
            if path=='/gravar/meta':ctx.update(meta_salva=1,vigente_de=iso(nxt_start),vigente_ate=iso(nxt_end))
            self.redirect('/?'+urlencode(ctx|dict(ok=1))+('#base-'+__import__('urllib.parse',fromlist=['quote']).quote(f['code'],safe='') if path=='/gravar/justificativa' else ''))
        except (KeyError,ValueError) as exc:self.error(str(exc))

app.Handler=Portal
app.DB=LOCAL_DB
app.init()
with app.db() as c:operacional.init(c)
if RENDER_PERSISTENCE or REMOTE_PERSISTENCE:
    try:
        ensure_vm_goal_reason_tables()
        print('PostgreSQL da VM: tabelas de metas e justificativas prontas.',flush=True)
    except Exception as exc:
        PG_GOAL_ERROR=str(exc);PG_ERROR=str(exc)
        print(f'PostgreSQL da VM: não foi possível preparar metas/justificativas: {exc}',flush=True)
with app.db() as c:
    c.executescript("""
    CREATE TABLE IF NOT EXISTS attendance_jt(day TEXT, uid INTEGER REFERENCES users(id), status TEXT CHECK(status IN ('Presente','Ausente')), reason TEXT NOT NULL,actor INTEGER,PRIMARY KEY(day,uid),CHECK(status!='Ausente' OR length(trim(reason))>0));
    CREATE TABLE IF NOT EXISTS meeting_reasons(week TEXT,metric TEXT,uid INTEGER REFERENCES users(id),code TEXT,reason TEXT NOT NULL DEFAULT '',actor INTEGER,sc_reason TEXT NOT NULL DEFAULT '',manager_reason TEXT NOT NULL DEFAULT '',PRIMARY KEY(week,metric,uid,code));
    """)
    cols={r['name'] for r in c.execute('PRAGMA table_info(meeting_reasons)')}
    if 'sc_reason' not in cols:c.execute("ALTER TABLE meeting_reasons ADD COLUMN sc_reason TEXT NOT NULL DEFAULT ''")
    if 'manager_reason' not in cols:c.execute("ALTER TABLE meeting_reasons ADD COLUMN manager_reason TEXT NOT NULL DEFAULT ''")
    if 'reason' in cols:
        c.execute("UPDATE meeting_reasons SET manager_reason=reason WHERE manager_reason='' AND actor IN (SELECT id FROM users WHERE role='admin')")
        c.execute("UPDATE meeting_reasons SET sc_reason=reason WHERE sc_reason='' AND manager_reason='' AND reason!=''")
apresentacao.SHELL=apresentacao.Template(apresentacao.SHELL.template.replace("Reuniões JT · R6","Central de reuniões · Regional"))
apresentacao.STYLES['reuniao'] = """:root{--ink:#202831;--line:#dde2e7;--muted:#536375;--red:#c3192e;--green:#14724c}
*{box-sizing:border-box}body{background:#f5f6f8;color:var(--ink);font:15px/1.5 "Segoe UI",Arial,sans-serif}
header{position:static;background:#fff;border:0;border-bottom:1px solid var(--line);padding:12px max(18px,calc((100vw - 1340px)/2));display:flex;align-items:center;gap:12px}
header a{color:var(--ink);font-weight:650;text-decoration:none}header em{font-style:italic;color:var(--red)}header form{margin-left:auto}header button{background:white;color:var(--muted);border:1px solid var(--line)}
main{max-width:1380px;margin:0 auto;padding:26px clamp(16px,3vw,38px) 60px}.mast,.tools,.tally,.filters,nav,.attendance form{display:flex;align-items:center;gap:14px}.mast{justify-content:space-between}.mast small{font-size:12px;color:var(--muted)}h1{font-size:clamp(28px,3.3vw,42px);line-height:1.15;letter-spacing:-.045em;margin:2px 0 10px}h2{font-size:22px;line-height:1.3;margin:18px 0 4px;letter-spacing:-.027em}.weekmark{font-size:14px;font-weight:700;color:var(--muted);font-variant-numeric:tabular-nums}p{color:var(--muted);margin:6px 0 12px}
nav{gap:4px;overflow-x:auto;padding:4px 0;white-space:nowrap;margin:12px 0}nav a{display:block;color:#434e5b;text-decoration:none;padding:8px 13px;border-radius:7px;font-weight:600}nav a.on{color:#9e1428;background:#fff}.primary{border-bottom:1px solid var(--line);padding-bottom:0}.primary a{border-radius:0;border-bottom:3px solid transparent}.primary a.on{background:transparent;border-bottom-color:var(--red)}
.weekdays{gap:7px;margin:16px 0 8px}.weekdays a{background:#fff;border:1px solid var(--line);border-radius:8px}.weekdays a.on{background:#202831;border-color:#202831;color:#fff}.indicators{background:#fff;border:1px solid var(--line);border-radius:10px;padding:5px;scrollbar-width:thin;margin-top:0}.indicators a.on{background:#9f172a;color:white}
.filters,.tools{flex-wrap:wrap;align-items:end;margin:15px 0}.filters label,.tools label{min-width:155px}.live{font-size:12px;color:var(--muted);text-align:right}
section,.scroll{background:#fff;border:1px solid var(--line);border-radius:12px;margin:15px 0}.performance{padding:20px}.performance h2{font-size:17px;margin:0 0 12px}.metrics{display:grid;grid-template-columns:repeat(3,minmax(105px,1fr)) minmax(155px,1.3fr);align-items:center;gap:14px}.metrics>div,.metrics>form{border-left:2px solid var(--line);padding-left:13px}.metrics>div:nth-child(2){border-color:var(--red)}.metrics b,.tally b{display:block;font-size:clamp(21px,2.4vw,33px);font-variant-numeric:tabular-nums}.metrics form button{margin-top:6px}.good{color:#16834b;font-weight:750}.bad{color:#cf2337;font-weight:750}.amber{color:#c27b00;font-weight:750}.flat,small{color:var(--muted)}.unique-count{display:block;font-size:11px;font-weight:550;line-height:1.25;white-space:nowrap}
.justification-layout{display:grid;grid-template-columns:minmax(150px,.9fr) minmax(230px,1.1fr);gap:10px;align-items:start;margin-top:8px}.latest-sc,.own-justification{background:#f8f9fb;border:1px solid var(--line);border-radius:8px;padding:10px;min-width:0}.latest-sc strong{font-size:13px;color:#465261}.latest-sc p{white-space:pre-wrap;overflow-wrap:anywhere;color:var(--ink);margin:6px 0 0}.own-justification details{padding:0}.own-justification summary{margin-bottom:6px}.own-justification form{margin:0}@media(max-width:740px){.justification-layout{grid-template-columns:1fr}}small,label{display:block;font-size:13px}label{font-weight:600}input,textarea,select{font:inherit;color:var(--ink);background:white;max-width:100%;border:1px solid #bcc7d1;border-radius:6px;padding:8px 10px;width:100%;margin:3px 0 0}textarea{min-height:65px;resize:vertical}button,.btn{background:var(--red);color:white;border:0;border-radius:7px;font:inherit;font-weight:650;padding:9px 14px;cursor:pointer}button:disabled{opacity:.65}.tally{background:white;border:1px solid var(--line);border-radius:10px;padding:12px 16px;gap:clamp(16px,5vw,56px);flex-wrap:wrap}.tally span{font-size:13px;color:var(--muted)}.tally b{line-height:1.2}
.scroll{overflow:auto;max-height:68vh}table{width:100%;border-collapse:separate;border-spacing:0;font-variant-numeric:tabular-nums}th,td{padding:11px 14px;text-align:left;border-bottom:1px solid #edf0f3}th{position:sticky;top:0;background:#f7f8fa;color:#465261;font-size:12px;z-index:1}td:first-child{font-weight:600}td a,a,summary{color:#94192b}td strong{font-size:13px}td details{max-width:400px}td details button{margin-top:6px}details{padding:8px 0}summary{cursor:pointer;font-weight:600}tr[data-group=pendente] td:first-child{border-left:3px solid var(--red)}tr:target{outline:2px solid #b5c0cc;outline-offset:-2px}.attendance{padding:14px 18px;display:flex;align-items:center;flex-wrap:wrap;gap:12px}.attendance form{margin-left:auto;align-items:end;flex-wrap:wrap}.attendance form label{min-width:120px}a:focus-visible,button:focus-visible,input:focus-visible,select:focus-visible,textarea:focus-visible,summary:focus-visible{outline:3px solid #216da0;outline-offset:2px}[hidden]{display:none!important}.login{max-width:420px;margin:8vh auto;padding:22px}.login label{margin-top:12px}.login button{margin-top:14px}
@media(hover:hover){nav a:hover,tr:not(:first-child):hover td{background:#f6f8fa}.indicators a.on:hover{background:#9f172a;color:white}button:hover{filter:brightness(.94)}}
@media(max-width:740px){.metrics{grid-template-columns:1fr 1fr}.live{text-align:left}.attendance form{margin:0;width:100%}.filters label,.tools label{flex:1;min-width:130px}th,td{padding:9px}.weekmark{font-size:12px}}
@media(prefers-reduced-motion:no-preference){button,a,input,select{transition:background-color .14s,border-color .14s,box-shadow .14s}.performance,.attendance{animation:arrive .16s ease-out}@keyframes arrive{from{opacity:.75;transform:translateY(2px)}to{opacity:1;transform:translateY(0)}}}"""
apresentacao.STYLES['reuniao'] += """.evidence-row td{padding:2px 12px 12px}.evidence-loader{padding:4px 0}.evidence-content{padding:8px 0}.evidence-table-wrap{overflow:auto;max-height:48vh;border:1px solid var(--line);border-radius:8px}.evidence-table{min-width:780px;font-size:13px}.evidence-table th{position:sticky;top:0}.evidence-table td{vertical-align:top}.evidence-table details{padding:0}.evidence-table dl{display:grid;grid-template-columns:max-content minmax(120px,1fr);gap:3px 10px;max-width:620px;margin:8px 0}.evidence-table dt{font-weight:650;color:var(--muted)}.evidence-table dd{margin:0;overflow-wrap:anywhere}.metric-breakdown{font-size:10px;font-weight:500;color:var(--muted);display:grid;grid-template-columns:minmax(0,1fr) auto;column-gap:8px;row-gap:1px;line-height:1.35;margin-top:4px;white-space:nowrap}.metric-detail-label{font-weight:500;text-align:left}.metric-detail-value{font-size:10px;font-weight:700;color:var(--ink);text-align:right}"""
# Os registros operacionais da Central ficam no PostgreSQL da VM via JT API.
# O SQLite local é usado somente como cache transacional da aplicação no Render.
REMOTE_TABLES=(
    ('users','id'),('goals','id'),('results','goal_id'),('result_history','id'),
    ('justifications','id'),('offending_bases','id'),('base_justifications','id'),
    ('base_reviews','id'),('reviews','id'),('meetings','id'),('audit','id'),
    ('sync_log','id'),('clarifications','id'),('base_limits',('metric','since')),
    ('weekly_actions',('uid','metric','code','reviewed')),('daily_notes','day'),
    ('sheet_notes',('day','uid')),
)
REMOTE_TABLE_PREFIX='jpm_central_app_'

def _vm_table_rows(local_name):
    remote=REMOTE_TABLE_PREFIX+local_name
    try:return operacional.request_rows('SELECT * FROM public.'+remote,[],())
    except ValueError as exc:
        message=str(exc)
        if 'HTTP 400' in message or 'HTTP 404' in message:return []
        raise

def restore_from_vm():
    if not REMOTE_PERSISTENCE:return
    with app.db() as c:
        for local_name,_key in REMOTE_TABLES:
            rows=_vm_table_rows(local_name)
            if not rows:continue
            local_cols=[r['name'] for r in c.execute('PRAGMA table_info('+local_name+')')]
            cols=[name for name in local_cols if name in rows[0]]
            if not cols:continue
            marks=','.join('?' for _ in cols)
            sql='INSERT OR REPLACE INTO '+local_name+'('+','.join(cols)+') VALUES('+marks+')'
            for row in rows:c.execute(sql,tuple(row.get(name) for name in cols))

def sync_to_vm(c,changed_tables):
    if not REMOTE_PERSISTENCE:return
    table_map={name:key for name,key in REMOTE_TABLES}
    for local_name in table_map:
        if local_name not in changed_tables:continue
        columns=[r['name'] for r in c.execute('PRAGMA table_info('+local_name+')')]
        rows=[dict(zip(columns,tuple(row))) for row in c.execute('SELECT * FROM '+local_name)]
        if not rows:continue
        remote=REMOTE_TABLE_PREFIX+local_name;key=table_map[local_name]
        for offset in range(0,len(rows),100):pg_import(remote,key,rows[offset:offset+100],True)

def sync_orlean_management():
    """Importa os perfis atuais de Orlean pela JT API e mantém senhas locais no Render."""
    import importar_gestao_v041 as management
    required=('codigo','nome','rm','coordenador','supervisor','sc','tipo_sc','situacao')
    rows=operacional.request_rows(management.SQL,[],required)
    if not rows:
        raise ValueError('A API não retornou registros da gestão Orlean.')

    live_names=set()
    for original in rows:
        row=dict(original)
        if app.norm(str(row.get('rm') or '')) != app.norm(app.RM):
            continue
        status=app.norm(str(row.get('situacao') or ''))
        if any(flag in status for flag in ('inativ','desativ','encerrad')):
            continue
        code=str(row.get('codigo') or '').strip()
        if code.endswith('.0') and code[:-2].isdigit():
            code=code[:-2]
        override=management.GESTAO_OVERRIDES.get(code)
        name=(override['sc'] if override else
              str(row.get('coordenador') or row.get('supervisor') or '').strip())
        if name and 'darley wallace' not in app.norm(name):
            live_names.add(app.norm(name))
    if not live_names:
        raise ValueError('A consulta da gestão não encontrou S/C ativos.')

    # Reaproveita as validações e correções oficiais do importador atual.
    management.FOCAIS=frozenset(live_names | {
        app.norm(name) for name,_,_ in management.GESTAO_LEGACY.values()
    })
    profiles,ignored=management.group(rows)
    if not profiles:
        raise ValueError('A gestão Orlean não produziu perfis válidos.')

    created=updated_count=unchanged=base_count=0
    with app.db() as c:
        c.execute('BEGIN IMMEDIATE')
        admin=c.execute("SELECT id FROM users WHERE role='admin' AND active=1").fetchone()
        if not admin:
            raise ValueError('Conta administradora não encontrada.')
        current={str(row['username']):row for row in
                 c.execute("SELECT * FROM users WHERE role='sc'").fetchall()}
        for login,profile in sorted(profiles.items()):
            name=profile['name']
            role=profile['role']
            bases=', '.join(profile['bases'])
            base_count+=len(profile['bases'])
            user=current.get(login)
            if user:
                changed=(user['name'],user['job'],user['source_name'],user['bases'],user['active']) != (
                    name,role,name,bases,1)
                if changed:
                    c.execute('UPDATE users SET name=?,job=?,source_name=?,bases=?,active=1 WHERE id=?',
                              (name,role,name,bases,user['id']))
                    app.audit(c,admin['id'],'gestao_api_update',user['id'])
                    updated_count+=1
                else:
                    unchanged+=1
            else:
                app.add_user(c,login,name,'sc',role,name,bases,app.generated_password())
                app.audit(c,admin['id'],'gestao_api_create',login)
                created+=1
    print(f'Gestão Orlean API: {len(profiles)} S/C, {base_count} vínculos; '
          f'{created} novos, {updated_count} atualizados, {unchanged} sem alteração; '
          f'{dict(ignored)}',flush=True)
    return len(profiles)

def import_management_with_fallback():
    try:
        return sync_orlean_management()
    except Exception as exc:
        message=str(exc)
        if message.startswith('JT API HTTP '):
            detail=message.split(' (',1)[0]
        elif message in ('JT_API_KEY ausente: configure JPM_ENV_FILE ou variável de ambiente.',
                         'URL JT API inválida.',
                         'JT API indisponível ou timeout.',
                         'Resposta inesperada do PostgreSQL.',
                         'A API não retornou registros da gestão Orlean.',
                         'A consulta da gestão não encontrou S/C ativos.',
                         'Conta administradora não encontrada.'):
            detail=message.split(':',1)[0]
        else:
            detail='validação dos registros retornados pela gestão'
        print('Gestão Orlean API: sincronização não concluída; '+detail+'.',flush=True)
        return 0

if RENDER_PERSISTENCE:
    import render_persistence
    # Prepare the PostgreSQL schema and restore data before the web server accepts traffic.
    # The restore routine creates all missing jpm_central_app_* tables idempotently.
    with app.db() as c:
        render_persistence.restore(c)
    print('Render PostgreSQL: schema e dados restaurados.',flush=True)
    persistencia.configure_remote_sync(render_persistence.sync)
    persistencia.configure_remote_restore(render_persistence.restore)
    import_management_with_fallback()
elif REMOTE_PERSISTENCE:
    restore_from_vm()
    persistencia.configure_remote_sync(sync_to_vm)

PORT=int(os.environ.get('PORT',os.environ.get('JT_CENTRAL_PORT','8765')))
if not 1<=PORT<=65535:sys.exit('PORT deve ficar entre 1 e 65535.')
sys.argv=[str(Path(__file__)),'--port',str(PORT)]
try:
    app.main()
except OSError as exc:
    if getattr(exc,'winerror',None)==10048 or getattr(exc,'errno',None) in (98,10048):
        sys.exit(f'A porta local {PORT} já está em uso. Encerre a outra Central com Ctrl+C e tente novamente.')
    raise


"""
AFIP · CX — Importação de pesquisas de experiência (NPS) exportadas do BI da IT4D
Aplicação Streamlit in Snowflake

O que faz:
  1. Recebe a planilha exportada do BI (layouts CHECKUP e SONO), sem de-para e sem ler nada fora do
     próprio schema do app.
  2. Valida em 3 etapas: Estrutura -> Conteúdo -> Comparação com as cargas anteriores.
  3. Grava só o que mudou, como nova versão (ID_CARGA). Nunca sobrescreve nem apaga.
  4. Disponibiliza o dado vigente em views (VW_<PREFIXO>_<LAYOUT>_VIGENTE).

Objetos criados em <DATABASE>.<SCHEMA> (PREFIXO = CX_PESQ por padrão):
  <PREFIXO>_CARGAS              uma linha por carga (arquivo, modo, contadores, hash, login, role, data)
  <PREFIXO>_VALIDACOES          um achado por linha (etapa, nível, regra, linha, chave, coluna, valor)
  <PREFIXO>_ALTERACOES          INCLUIDO / ALTERADO / REMOVIDO por chave, com valor anterior e novo
  <PREFIXO>_<LAYOUT>            dados versionados por ID_CARGA (uma tabela por layout)
  VW_<PREFIXO>_<LAYOUT>_VIGENTE           último estado de cada chave (sem as removidas)
  VW_<PREFIXO>_<LAYOUT>_VIGENTE_SEM_PII   igual, sem nome e com celular mascarado
  VW_<PREFIXO>_<LAYOUT>_ULTIMA_CARGA      linhas gravadas pela última carga válida

Regras de projeto: definição declarativa (Coluna/Layout), sem regra de coluna espalhada no código,
sem edição de dados pela tela, sem de-para, sem consulta a tabelas fora do schema do app.
"""
from __future__ import annotations

import base64
import hashlib
import html
import io
import json
import os
import re
import unicodedata
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal

import numpy as np
import pandas as pd
import streamlit as st
from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Importação de pesquisas · AFIP CX", layout="wide")
session = get_active_session()

# ======================================================================================
# 1. PARÂMETROS (ajuste aqui; nada abaixo desta seção precisa mudar para trocar destino)
# ======================================================================================
APP_VERSAO = "1.0.0"
RELEASES = [
    ("1.0.0", "2026-12-08",
     "Versão inicial: layouts CHECKUP e SONO (export por resposta do BI da IT4D), validação em 3 etapas, "
     "carga versionada por ID_CARGA, views vigentes e DDL gerado pelo app."),
]

DATABASE = "DB_CX"            # AJUSTAR: banco de destino
SCHEMA = "RAW"                # AJUSTAR: schema de destino
PREFIXO = "CX_PESQ"           # tabelas <PREFIXO>_*, views VW_<PREFIXO>_*

# Quem grava. Os demais consultam e fazem pré-análise. Lista vazia nas duas = todos podem gravar.
ROLES_EDITORES: list[str] = []        # AJUSTAR: ex. ["CX_EDITOR"]
USUARIOS_EDITORES: list[str] = []     # alternativa por login (e-mail/usuário), se não houver role

# Limites da comparação com cargas anteriores (viram ALERTA)
LIMITE_QUEDA_PCT = 20.0        # queda do nº de linhas do arquivo vs vigente no mesmo período
LIMITE_REMOVIDOS_PCT = 10.0    # % das linhas vigentes do escopo marcadas como REMOVIDO
LIMITE_VARIACAO_NPS = 5.0      # pontos de NPS de diferença vs vigente no mesmo período
MIN_LINHAS_COMPARACAO = 30     # abaixo disso a variação de NPS não é avaliada
LIMITE_LACUNA_DIAS = 7         # dias sem cobertura entre o fim da última carga e o início da nova
TOLERANCIA_TOTAL_NPS = 0.1     # tolerância na conferência do NPS informado

MAX_ACHADOS_GRAVADOS_POR_REGRA = 500   # achados por linha gravados por regra (o resto vira 1 linha-resumo)
LIMITE_LINHAS_TELA = 50000
TTL_CONSULTAS = 60

FUSO = "America/Sao_Paulo"
TS_AGORA = f"CONVERT_TIMEZONE('{FUSO}', CURRENT_TIMESTAMP())::TIMESTAMP_NTZ"

# Barra superior (identidade visual AFIP: vermelho, branco e cinza)
NOME_ROTINA = "Importação de pesquisas de experiência"
SUBTITULO_ROTINA = "CX · NPS exportado do BI da IT4D"
ARQUIVOS_LOGO = ["Afip_logo_branco_fundo_vermelho.png"]   # procurado na pasta do app
STAGE_LOGO = ""                                            # alternativa: "@DB.SCHEMA.STAGE/logo.png"
COR_BARRA = "#FF1A41"
COR_TEXTO_BARRA = "#FFFFFF"

MODO_COMPLETA, MODO_INCREMENTAL, MODO_PERIODO = "COMPLETA", "INCREMENTAL", "PERIODO"
ROTULO_MODO = {
    MODO_INCREMENTAL: "Incremental por chave — inclui e altera; nunca remove",
    MODO_PERIODO: "Incremental por período — o arquivo substitui o período que cobre (chave ausente no período = REMOVIDO)",
    MODO_COMPLETA: "Completa — o arquivo é toda a base (chave ausente = REMOVIDO)",
}

RE_IDENT = re.compile(r"^[A-Z_][A-Z0-9_$]{0,254}$")
RE_PERIODO_RODAPE = re.compile(r"depois de (\d{2}/\d{2}/\d{4}) e est[aá] antes de (\d{2}/\d{2}/\d{4})")
RE_EXCLUIDOS_RODAPE = re.compile(r"Exclu[ií]dos \((\d+)\)")


# ======================================================================================
# 2. DEFINIÇÃO DECLARATIVA (arquivo novo = definição nova)
# ======================================================================================
@dataclass(frozen=True)
class Coluna:
    arquivo: str                       # nome exato no cabeçalho do arquivo
    tabela: str                        # nome da coluna na tabela
    tipo: str = "TEXTO"                # TEXTO | INTEIRO | NUMERO | DATA | BOOLEANO
    obrigatoria: bool = False
    tamanho: int | None = None         # máximo de caracteres (TEXTO)
    formato: str = ""                  # DATA: formatos strptime separados por "|"; NUMERO: "," ou "."
    dominio: tuple = ()                # valores aceitos (comparação sem acento/maiúsculas); grava a forma canônica
    normalizacao: tuple = ()           # "trim" | "upper" | "digitos" | "colapsar"
    chave: bool = False
    no_hash: bool = True               # entra no hash da linha (comparação com o vigente)
    regex: str = ""                    # formato esperado do valor já normalizado
    nivel_regex: str = "ALERTA"
    minimo: float | None = None
    maximo: float | None = None
    verdadeiro: tuple = ("sim", "s", "1", "true", "verdadeiro")
    falso: tuple = ("nao", "n", "0", "false", "falso")
    pii: str = ""                      # "NOME" | "CELULAR": dado pessoal (view SEM_PII e tela)
    por_prefixo: bool = False          # casa o cabeçalho pelo início (perguntas longas)
    exemplos: tuple = ()               # valores do arquivo modelo gerado pelo app
    nota: str = ""


@dataclass(frozen=True)
class Layout:
    codigo: str
    titulo: str
    origem: str
    colunas: tuple
    aba: str = "Export"
    linha_cabecalho: int = 1
    formato: str = "xlsx"              # xlsx | csv
    csv_sep: str = ";"
    csv_encoding: str = "utf-8"
    modos: tuple = (MODO_INCREMENTAL, MODO_PERIODO, MODO_COMPLETA)
    modo_padrao: str = MODO_INCREMENTAL
    chave_repetida: str = "BLOQUEIA"   # BLOQUEIA | MANTEM_PRIMEIRA | MANTEM_ULTIMA | DESCARTA
    chave_derivada: tuple = ()         # sem coluna-chave: chave = hash dessas colunas + nº da ocorrência
    coluna_periodo: str = "DATA_RESPOSTA"
    coluna_grupo: str = "UNIDADE"      # escopo de remoção e de comparação (não remove grupo ausente do arquivo)
    constantes: tuple = ()             # (("COLUNA", "valor"),) colunas fixas do layout, fora do arquivo
    totais: tuple = ("LINHAS", "NPS")  # totais de controle que a tela aceita informar
    checagens: tuple = ("periodo_rodape", "data_futura", "duplicidade_provavel", "nps_x_classificacao")
    colunas_duplicidade: tuple = ("DATA_RESPOSTA", "CELULAR", "NPS", "COMENTARIO")
    rodape_prefixos: tuple = ("Filtros aplicados",)
    casos_conhecidos: str = ""


_COMENT = "Para nos ajudar a melhorar cada vez mais sua experiência, deixe abaixo comentários e/ou sugestões:"
_MULTI = "Atendimento excelente!\nEquipe muito atenciosa."

C_DATA = Coluna("Data", "DATA_RESPOSTA", "DATA", True, formato="%d/%m/%Y|%Y-%m-%d",
                exemplos=(date(2026, 1, 6), date(2026, 1, 7), date(2026, 1, 8)),
                nota="Aceita data do Excel ou texto dd/mm/aaaa e aaaa-mm-dd")
C_NOME = Coluna("Nome", "NOME", tamanho=300, normalizacao=("trim", "colapsar"), pii="NOME",
                exemplos=("Paciente Exemplo", "", ""), nota="Opcional; no Check-up vem vazio")
C_CELULAR = Coluna("Celular", "CELULAR", tamanho=30, normalizacao=("trim", "digitos"), regex=r"^\d{10,11}$",
                   nivel_regex="ALERTA", pii="CELULAR", exemplos=("(11) 99999-0001", "(11)999990002", ""),
                   nota="Grava só dígitos (DDD + número); fora de 10 ou 11 dígitos = ALERTA")
C_AUTORIZ = Coluna("Autorização telefônico", "AUTORIZACAO_TELEFONICO", "BOOLEANO", True,
                   exemplos=("Sim", "Não", "Sim"), nota="Sim/Não")
C_CLASSIF = Coluna("Classificação", "CLASSIFICACAO", obrigatoria=True, tamanho=20,
                   dominio=("Elogio", "Sugestão", "Reclamação"), exemplos=("Elogio", "Sugestão", "Reclamação"),
                   nota="Classificação do comentário; não deriva do NPS")
C_NPS = Coluna("NPS", "NPS", "INTEIRO", True, minimo=0, maximo=10, exemplos=(10, 8, 3),
               nota="Nota de 0 a 10 (no export vem como texto)")
C_COMENT = Coluna(_COMENT, "COMENTARIO", tamanho=4000, por_prefixo=True, normalizacao=("trim",),
                  exemplos=("Atendimento excelente!", "", _MULTI), nota="Opcional; texto livre com quebras de linha")
C_ID = Coluna("satisfacao_id", "SATISFACAO_ID", "TEXTO", True, tamanho=20, chave=True, normalizacao=("trim",),
              regex=r"^\d{1,20}$", nivel_regex="ERRO", exemplos=("9000000001", "9000000002", "9000000003"),
              nota="ID da resposta no BI da IT4D; chave do Sono")
C_UNIDADE = Coluna("Unidade", "UNIDADE", obrigatoria=True, tamanho=30, dominio=("Marselhesa", "Napoleão"),
                   exemplos=("Marselhesa", "Napoleão", "Marselhesa"), nota="Unidade do Instituto do Sono")

LAYOUT_SONO = Layout(
    codigo="SONO", titulo="Instituto do Sono (Marselhesa e Napoleão)",
    origem="BI da IT4D · relatório por resposta de NPS · uma planilha com as duas unidades",
    colunas=(C_ID, C_DATA, C_NOME, C_CELULAR, C_UNIDADE, C_AUTORIZ, C_CLASSIF, C_NPS, C_COMENT),
    modo_padrao=MODO_INCREMENTAL, chave_repetida="BLOQUEIA",
    casos_conhecidos="Par de IDs diferentes com mesmo celular, dia e nota, sem comentário (ALERTA de duplicidade provável).",
)
LAYOUT_CHECKUP = Layout(
    codigo="CHECKUP", titulo="Brasil Private Check-up",
    origem="BI da IT4D · relatório por resposta de NPS · sem ID e sem unidade no export",
    colunas=(C_DATA, C_NOME, C_CELULAR, C_AUTORIZ, C_CLASSIF, C_NPS, C_COMENT),
    modo_padrao=MODO_PERIODO, chave_derivada=("DATA_RESPOSTA", "CELULAR", "AUTORIZACAO_TELEFONICO",
                                             "CLASSIFICACAO", "NPS", "COMENTARIO"),
    constantes=(("UNIDADE", "Check-up"),),
    casos_conhecidos="Export sem ID: a chave é o hash do conteúdo + nº da ocorrência. Nome vem 100% vazio. "
                     "O relatório pode excluir registros por filtro (rodapé informa).",
)
LAYOUTS = [LAYOUT_SONO, LAYOUT_CHECKUP]
LAYOUT_POR_CODIGO = {l.codigo: l for l in LAYOUTS}


# ---- Regras de negócio (nível declarado aqui e mostrado na tela "Regras de negócio") ----
@dataclass(frozen=True)
class Regra:
    id: str
    etapa: str
    nivel: str
    descricao: str


NIVEIS = ["ERRO", "CRÍTICO", "ALERTA", "INFO", "OK"]      # ordem de gravidade
ORDEM_NIVEL = {n: i for i, n in enumerate(NIVEIS)}
ETAPAS = ["Estrutura", "Conteúdo", "Comparação"]

REGRAS = [
    Regra("ES00", "Estrutura", "OK", "Estrutura do arquivo conferida sem erros"),
    Regra("ES01", "Estrutura", "ERRO", "A aba esperada do layout existe no arquivo"),
    Regra("ES02", "Estrutura", "ERRO", "Todas as colunas do layout estão no cabeçalho"),
    Regra("ES03", "Estrutura", "ALERTA", "Colunas não previstas no layout (ignoradas)"),
    Regra("ES04", "Estrutura", "ALERTA", "Colunas em ordem diferente do arquivo modelo"),
    Regra("ES05", "Estrutura", "ERRO", "Cabeçalho sem nomes repetidos"),
    Regra("ES06", "Estrutura", "INFO", "Linhas totalmente vazias descartadas"),
    Regra("ES07", "Estrutura", "INFO", "Rodapé de filtros do BI descartado (período e exclusões informados)"),
    Regra("ES08", "Estrutura", "INFO", "Abas ocultas no arquivo"),
    Regra("ES09", "Estrutura", "ERRO", "O arquivo tem linhas de dados"),
    Regra("CT00", "Conteúdo", "OK", "Conteúdo do arquivo conferido sem erros"),
    Regra("CT01", "Conteúdo", "ERRO", "Campo obrigatório preenchido"),
    Regra("CT02", "Conteúdo", "ERRO", "Valor converte para o tipo da coluna (data, inteiro, número, Sim/Não)"),
    Regra("CT03", "Conteúdo", "ERRO", "Texto dentro do tamanho máximo"),
    Regra("CT04", "Conteúdo", "ALERTA", "Valor no formato esperado (nível definido pela coluna)"),
    Regra("CT05", "Conteúdo", "ERRO", "Valor dentro do domínio fechado da coluna"),
    Regra("CT06", "Conteúdo", "ERRO", "Valor dentro do intervalo permitido"),
    Regra("CT07", "Conteúdo", "ERRO", "Chave repetida no arquivo (tratamento definido pelo layout)"),
    Regra("CT08", "Conteúdo", "INFO", "Campos opcionais vazios (contagem)"),
    Regra("CT09", "Conteúdo", "CRÍTICO", "Data dentro do período informado no rodapé do BI"),
    Regra("CT10", "Conteúdo", "ERRO", "Data não é futura"),
    Regra("CT11", "Conteúdo", "ALERTA", "Provável duplicidade (mesma data, celular, nota e comentário com chaves diferentes)"),
    Regra("CT12", "Conteúdo", "INFO", "Nota e classificação coerentes (NPS ≤ 6 com Elogio ou NPS ≥ 9 com Reclamação)"),
    Regra("CT14", "Conteúdo", "ERRO", "Total de controle: nº de linhas informado confere com o arquivo"),
    Regra("CT15", "Conteúdo", "ALERTA", "Total de controle: NPS informado confere com o calculado"),
    Regra("CT17", "Conteúdo", "INFO", "Resumo do arquivo (linhas, período e NPS por unidade)"),
    Regra("CP00", "Comparação", "OK", "Comparação com cargas anteriores concluída"),
    Regra("CP01", "Comparação", "INFO", "Incluídos, alterados, removidos e inalterados em relação ao vigente"),
    Regra("CP02", "Comparação", "ALERTA", "Queda do nº de linhas acima do limite no mesmo período"),
    Regra("CP03", "Comparação", "ALERTA", "Removidos acima do limite do escopo vigente"),
    Regra("CP04", "Comparação", "ALERTA", "Variação do NPS acima do limite no mesmo período"),
    Regra("CP05", "Comparação", "INFO", "Período já coberto por carga anterior"),
    Regra("CP06", "Comparação", "ALERTA", "Período faltante entre a última carga e este arquivo"),
    Regra("CP07", "Comparação", "INFO", "Carga inicial (não há vigente para comparar)"),
    Regra("CP08", "Comparação", "INFO", "Arquivo idêntico já carregado antes"),
    Regra("CP90", "Comparação", "INFO", "Comparação não executada"),
]
REGRA = {r.id: r for r in REGRAS}


# ======================================================================================
# 3. UTILITÁRIOS
# ======================================================================================
def normalizar(txt) -> str:
    """Sem acento, minúsculo, espaços simples e sem bordas (para comparar cabeçalhos e domínios)."""
    txt = unicodedata.normalize("NFKD", str(txt)).encode("ascii", "ignore").decode()
    return re.sub(r"\s+", " ", txt).strip().lower()


def vazio(v) -> bool:
    return (v is None or v is pd.NaT or v is pd.NA or (isinstance(v, float) and np.isnan(v))
            or (isinstance(v, str) and not v.strip()))


def _norm(v) -> str:
    """Forma canônica para hash e comparação: nulo = '', número sem ruído, data ISO, Sim/Não como 1/0."""
    if v is None or v is pd.NaT or v is pd.NA:
        return ""
    if isinstance(v, (bool, np.bool_)):
        return "1" if v else "0"
    if isinstance(v, (pd.Timestamp, datetime)):
        return v.date().isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, Decimal):
        v = float(v)
    if isinstance(v, (float, np.floating)):
        return "" if np.isnan(v) else format(float(v), ".10g")
    if isinstance(v, (int, np.integer)):
        return format(float(v), ".10g")
    return str(v).strip()


def _exibir(v):
    """Valor legível para o log de alterações."""
    return None if vazio(v) and not isinstance(v, (bool, np.bool_)) else _norm(v) if not isinstance(v, str) else v


def _juntar(df: pd.DataFrame, cols: list[str], sep: str = "\x1f") -> pd.Series:
    if df.empty:
        return pd.Series([], index=df.index, dtype=object)
    return pd.Series([sep.join(_norm(df[c].iat[i]) for c in cols) for i in range(len(df))],
                     index=df.index, dtype=object)


def _sha1(txt: str) -> str:
    return hashlib.sha1(txt.encode("utf-8")).hexdigest()


def calc_nps(serie) -> float | None:
    """NPS padrão de mercado: promotores 9-10, neutros 7-8, detratores 0-6."""
    s = pd.to_numeric(pd.Series(list(serie)), errors="coerce").dropna()
    if s.empty:
        return None
    return round(float(((s >= 9).sum() - (s <= 6).sum()) / len(s) * 100), 1)


def fmt_int(n) -> str:
    return f"{int(n):,}".replace(",", ".")


def hoje_br() -> date:
    return pd.Timestamp.now(tz=FUSO).date()


def obter_login() -> str:
    """Login de quem usa o app (não do dono do app)."""
    for atributo in ("user", "experimental_user"):
        usuario = getattr(st, atributo, None)
        if usuario is None:
            continue
        for chave in ("user_name", "login_name", "email"):
            try:
                valor = usuario.get(chave) if hasattr(usuario, "get") else getattr(usuario, chave, None)
            except Exception:
                valor = None
            if valor:
                return str(valor)
    return session.sql("SELECT CURRENT_USER()").collect()[0][0]


def obter_role() -> str:
    try:
        return str(session.sql("SELECT CURRENT_ROLE()").collect()[0][0])
    except Exception:
        return ""


def pode_gravar(login: str, role: str) -> bool:
    """ROLES_EDITORES (role da sessão) ou USUARIOS_EDITORES (login). Nas duas vazias, todos gravam."""
    if not ROLES_EDITORES and not USUARIOS_EDITORES:
        return True
    if role.upper() in {r.upper() for r in ROLES_EDITORES}:
        return True
    for r in ROLES_EDITORES:
        try:
            if session.sql("SELECT IS_ROLE_IN_SESSION(?)", params=[r]).collect()[0][0]:
                return True
        except Exception:
            pass
    return login.upper() in {u.upper() for u in USUARIOS_EDITORES}


def rerun():
    """Chame sempre FORA de try/except: o rerun é implementado lançando uma exceção interna."""
    (getattr(st, "rerun", None) or st.experimental_rerun)()


def _bind(params: list | None) -> list:
    """Converte escalares numpy/pandas (float64, int64, NaN, NaT) em tipos Python aceitos no binding."""
    out = []
    for v in params or []:
        if v is not None and not isinstance(v, (str, bytes, list, dict)) and pd.isna(v):
            v = None
        elif hasattr(v, "item") and not isinstance(v, (str, bytes)):
            v = v.item()
        out.append(v)
    return out


def sql_df(query: str, params: list | None = None) -> pd.DataFrame:
    return session.sql(query, params=_bind(params)).to_pandas()


def sql_exec(query: str, params: list | None = None):
    return session.sql(query, params=_bind(params)).collect()


# ======================================================================================
# 4. DESTINO E DDL (gerado das definições)
# ======================================================================================
@dataclass
class Destino:
    database: str
    schema: str
    prefixo: str

    def fq(self, objeto: str) -> str:
        return f"{self.database}.{self.schema}.{objeto}"

    # nomes simples
    @property
    def n_cargas(self): return f"{self.prefixo}_CARGAS"
    @property
    def n_validacoes(self): return f"{self.prefixo}_VALIDACOES"
    @property
    def n_alteracoes(self): return f"{self.prefixo}_ALTERACOES"

    def n_dados(self, l: Layout): return f"{self.prefixo}_{l.codigo}"
    def n_vigente(self, l: Layout): return f"VW_{self.prefixo}_{l.codigo}_VIGENTE"
    def n_sem_pii(self, l: Layout): return f"VW_{self.prefixo}_{l.codigo}_VIGENTE_SEM_PII"
    def n_ultima(self, l: Layout): return f"VW_{self.prefixo}_{l.codigo}_ULTIMA_CARGA"

    # nomes qualificados
    @property
    def cargas(self): return self.fq(self.n_cargas)
    @property
    def validacoes(self): return self.fq(self.n_validacoes)
    @property
    def alteracoes(self): return self.fq(self.n_alteracoes)

    def dados(self, l): return self.fq(self.n_dados(l))
    def vigente(self, l): return self.fq(self.n_vigente(l))

    def nomes_tabelas(self) -> list[str]:
        return [self.n_cargas, self.n_validacoes, self.n_alteracoes] + [self.n_dados(l) for l in LAYOUTS]

    def nomes_views(self) -> list[str]:
        return [f(l) for l in LAYOUTS for f in (self.n_vigente, self.n_sem_pii, self.n_ultima)]

    def identificadores(self) -> dict:
        ids = {"Database": self.database, "Schema": self.schema, "Prefixo": self.prefixo}
        ids.update({f"Objeto {n}": n for n in self.nomes_tabelas() + self.nomes_views()})
        return ids


COLUNAS_TEC = [("ID_CARGA", "VARCHAR(36) NOT NULL"), ("NR_LINHA_ARQUIVO", "NUMBER(10,0)"),
               ("CHAVE_LINHA", "VARCHAR(200)"), ("HASH_LINHA", "VARCHAR(40)"),
               ("TIPO_ALTERACAO", "VARCHAR(20)"),      # INCLUIDO | ALTERADO | REMOVIDO
               ("FLAG_CRITICA", "NUMBER(1,0)"), ("FLAG_ALERTA", "NUMBER(1,0)")]

COLUNAS_CARGAS = [
    ("ID_CARGA", "VARCHAR(36) NOT NULL"), ("LAYOUT", "VARCHAR(20) NOT NULL"), ("ARQUIVO", "VARCHAR"),
    ("MODO_CARGA", "VARCHAR(20)"), ("LINHAS_LIDAS", "NUMBER(18,0)"), ("LINHAS_GRAVADAS", "NUMBER(18,0)"),
    ("LINHAS_DESCARTADAS", "NUMBER(18,0)"), ("QTD_INCLUIDOS", "NUMBER(18,0)"), ("QTD_ALTERADOS", "NUMBER(18,0)"),
    ("QTD_REMOVIDOS", "NUMBER(18,0)"), ("QTD_INALTERADOS", "NUMBER(18,0)"), ("QTD_ERROS", "NUMBER(18,0)"),
    ("QTD_CRITICOS", "NUMBER(18,0)"), ("QTD_ALERTAS", "NUMBER(18,0)"), ("PERIODO_INI", "DATE"),
    ("PERIODO_FIM", "DATE"), ("NPS_ARQUIVO", "FLOAT"), ("HASH_ARQUIVO", "VARCHAR(64)"),
    ("TAMANHO_BYTES", "NUMBER(18,0)"), ("ABA_ORIGEM", "VARCHAR"), ("LOGIN_USUARIO", "VARCHAR NOT NULL"),
    ("ROLE_USUARIO", "VARCHAR"), ("DT_UPLOAD", "TIMESTAMP_NTZ NOT NULL"), ("STATUS", "VARCHAR(20) NOT NULL"),
    ("MENSAGEM_ERRO", "VARCHAR"), ("OBSERVACAO", "VARCHAR"), ("APP_VERSAO", "VARCHAR(20)"),
    ("RESUMO_VALIDACAO", "VARCHAR"),
]
COLUNAS_VALIDACOES = [
    ("ID_CARGA", "VARCHAR(36) NOT NULL"), ("ETAPA", "VARCHAR(20)"), ("NIVEL", "VARCHAR(10)"), ("REGRA", "VARCHAR"),
    ("QTD", "NUMBER(18,0)"), ("LINHA_ARQUIVO", "NUMBER(10,0)"), ("CHAVE", "VARCHAR(200)"), ("COLUNA", "VARCHAR"),
    ("VALOR", "VARCHAR"), ("MENSAGEM", "VARCHAR"),
]
COLUNAS_ALTERACOES = [
    ("ID_CARGA", "VARCHAR(36) NOT NULL"), ("LAYOUT", "VARCHAR(20)"), ("ID_CARGA_ANTERIOR", "VARCHAR(36)"),
    ("TIPO_ALTERACAO", "VARCHAR(20) NOT NULL"), ("CHAVE_LINHA", "VARCHAR(200)"), ("CAMPO", "VARCHAR"),
    ("VALOR_ANTERIOR", "VARCHAR"), ("VALOR_NOVO", "VARCHAR"), ("NR_LINHA_ARQUIVO", "NUMBER(10,0)"),
]


def sql_tipo(c: Coluna) -> str:
    return {"TEXTO": f"VARCHAR({c.tamanho})" if c.tamanho else "VARCHAR", "INTEIRO": "NUMBER(10,0)",
            "NUMERO": "FLOAT", "DATA": "DATE", "BOOLEANO": "BOOLEAN"}[c.tipo]


def colunas_dados(l: Layout) -> list[tuple[str, str]]:
    """Colunas de negócio da tabela do layout (arquivo + constantes), na ordem do arquivo."""
    return [(c.tabela, sql_tipo(c)) for c in l.colunas] + [(n, "VARCHAR") for n, _ in l.constantes]


def colunas_tabela(l: Layout) -> list[tuple[str, str]]:
    return COLUNAS_TEC + colunas_dados(l)


def _defs(cols: list[tuple[str, str]]) -> str:
    return ",\n    ".join(f"{n:<22} {t}" for n, t in cols)


def ddl_views(d: Destino, l: Layout) -> list[str]:
    todas = [n for n, _ in colunas_tabela(l)]
    lista = ", ".join(todas)
    vigente = f"""CREATE OR REPLACE VIEW {d.fq(d.n_vigente(l))} AS
SELECT {lista}
FROM (
    SELECT t.*,
           ROW_NUMBER() OVER (PARTITION BY t.CHAVE_LINHA ORDER BY c.DT_UPLOAD DESC, c.ID_CARGA DESC) AS RN_VIGENTE
    FROM {d.dados(l)} t
    JOIN {d.cargas} c ON c.ID_CARGA = t.ID_CARGA AND c.STATUS = 'CONCLUIDO'
) x
WHERE RN_VIGENTE = 1 AND TIPO_ALTERACAO <> 'REMOVIDO'"""
    sem_pii = []
    for n in todas:
        pii = next((c.pii for c in l.colunas if c.tabela == n), "")
        if pii == "NOME":
            continue
        if pii == "CELULAR":
            sem_pii.append(f"CASE WHEN {n} IS NULL THEN NULL ELSE SUBSTR({n}, 1, 2) || '*****' || "
                           f"SUBSTR({n}, -4) END AS {n}")
        else:
            sem_pii.append(n)
    vw_sem_pii = f"""CREATE OR REPLACE VIEW {d.fq(d.n_sem_pii(l))} AS
SELECT {", ".join(sem_pii)}
FROM {d.fq(d.n_vigente(l))}"""
    ultima = f"""CREATE OR REPLACE VIEW {d.fq(d.n_ultima(l))} AS
SELECT {lista}
FROM {d.dados(l)}
WHERE ID_CARGA = (SELECT ID_CARGA FROM {d.cargas}
                  WHERE LAYOUT = '{l.codigo}' AND STATUS = 'CONCLUIDO'
                  ORDER BY DT_UPLOAD DESC, ID_CARGA DESC LIMIT 1)"""
    return [vigente, vw_sem_pii, ultima]


def ddl_tabelas(d: Destino) -> list[str]:
    cmds = [
        f"""CREATE TABLE IF NOT EXISTS {d.cargas} (
    {_defs(COLUNAS_CARGAS)},
    CONSTRAINT PK_{d.n_cargas} PRIMARY KEY (ID_CARGA)
) COMMENT = 'Controle de cargas: arquivo, modo, contadores, hash, login, role e data (America/Sao_Paulo)'""",
        f"""CREATE TABLE IF NOT EXISTS {d.validacoes} (
    {_defs(COLUNAS_VALIDACOES)}
) COMMENT = 'Achados de validacao por carga: um por linha (etapa, nivel, regra, linha, chave, coluna, valor)'""",
        f"""CREATE TABLE IF NOT EXISTS {d.alteracoes} (
    {_defs(COLUNAS_ALTERACOES)}
) COMMENT = 'INCLUIDO / ALTERADO / REMOVIDO por chave, com valor anterior e novo'""",
    ]
    for l in LAYOUTS:
        cmds.append(f"""CREATE TABLE IF NOT EXISTS {d.dados(l)} (
    {_defs(colunas_tabela(l))}
) COMMENT = '{l.titulo}: linhas versionadas por ID_CARGA (so grava o que mudou)'""")
    return cmds


def ddl_completo(d: Destino) -> list[str]:
    cmds = ddl_tabelas(d)
    for l in LAYOUTS:
        cmds += ddl_views(d, l)
    return cmds


def estrutura_esperada(d: Destino) -> dict[str, list[str]]:
    esp = {d.n_cargas: [n for n, _ in COLUNAS_CARGAS], d.n_validacoes: [n for n, _ in COLUNAS_VALIDACOES],
           d.n_alteracoes: [n for n, _ in COLUNAS_ALTERACOES]}
    for l in LAYOUTS:
        esp[d.n_dados(l)] = [n for n, _ in colunas_tabela(l)]
    return esp


def verificar_estrutura(d: Destino) -> dict:
    """Compara objetos e colunas esperados com o INFORMATION_SCHEMA do schema do app (só este schema)."""
    objs = sql_df(f"SELECT TABLE_NAME, TABLE_TYPE FROM {d.database}.INFORMATION_SCHEMA.TABLES "
                  f"WHERE TABLE_SCHEMA = ?", [d.schema])
    existentes = dict(zip(objs["TABLE_NAME"], objs["TABLE_TYPE"]))
    cols = sql_df(f"SELECT TABLE_NAME, COLUMN_NAME FROM {d.database}.INFORMATION_SCHEMA.COLUMNS "
                  f"WHERE TABLE_SCHEMA = ?", [d.schema])
    por_tabela = cols.groupby("TABLE_NAME")["COLUMN_NAME"].apply(set).to_dict() if len(cols) else {}
    faltam_colunas = {}
    for tabela, esperadas in estrutura_esperada(d).items():
        if tabela in existentes:
            f = [c for c in esperadas if c not in por_tabela.get(tabela, set())]
            if f:
                faltam_colunas[tabela] = f
    faltam_objetos = [n for n in d.nomes_tabelas() + d.nomes_views() if n not in existentes]
    return {"existentes": existentes, "faltam_objetos": faltam_objetos, "faltam_colunas": faltam_colunas,
            "ok": not faltam_objetos and not faltam_colunas}


def criar_objetos(d: Destino):
    for cmd in ddl_completo(d):
        sql_exec(cmd)


def migrar_estrutura(d: Destino, est: dict):
    """Acrescenta colunas que faltam (sem apagar dados) e recria as views."""
    tipos = {d.n_cargas: dict(COLUNAS_CARGAS), d.n_validacoes: dict(COLUNAS_VALIDACOES),
             d.n_alteracoes: dict(COLUNAS_ALTERACOES), **{d.n_dados(l): dict(colunas_tabela(l)) for l in LAYOUTS}}
    for tabela, faltam in est["faltam_colunas"].items():
        for c in faltam:
            tipo = tipos[tabela][c].replace(" NOT NULL", "")
            sql_exec(f"ALTER TABLE {d.fq(tabela)} ADD COLUMN IF NOT EXISTS {c} {tipo}")
    for cmd in ddl_tabelas(d):          # tabelas que ainda não existem
        sql_exec(cmd)
    for l in LAYOUTS:
        for cmd in ddl_views(d, l):
            sql_exec(cmd)


# ======================================================================================
# 5. ACHADOS
# ======================================================================================
class Achados:
    """Coleta os achados da validação (um por linha afetada; INFO/OK agregados em uma linha)."""

    def __init__(self):
        self.itens: list[dict] = []
        self.linhas_nivel = {"CRÍTICO": set(), "ALERTA": set()}
        self._contagem: dict[str, int] = {}

    def _novo(self, r: Regra, nivel, qtd, linha, chave, coluna, valor, mensagem):
        self.itens.append({"ETAPA": r.etapa, "NIVEL": nivel, "REGRA": f"{r.id} · {r.descricao}", "QTD": int(qtd),
                           "LINHA_ARQUIVO": linha, "CHAVE": chave, "COLUNA": coluna,
                           "VALOR": None if valor is None else str(valor)[:500], "MENSAGEM": mensagem})

    def add(self, regra: str, mensagem: str = "", qtd: int = 1, nivel: str | None = None, coluna=None):
        """Achado sem linha específica (resumo ou nível de arquivo)."""
        r = REGRA[regra]
        self._novo(r, nivel or r.nivel, qtd, None, None, coluna, None, mensagem)

    def add_linhas(self, regra: str, df: pd.DataFrame, mascara, coluna: str | None = None, mensagem: str = "",
                   valores=None, nivel: str | None = None):
        """Um achado por linha afetada (ERRO, CRÍTICO, ALERTA) ou um achado agregado (INFO)."""
        r = REGRA[regra]
        nivel = nivel or r.nivel
        sel = df.loc[np.asarray(mascara, dtype=bool)]
        n = len(sel)
        if n == 0:
            return
        if nivel in ("INFO", "OK"):
            self._novo(r, nivel, n, None, None, coluna, None, mensagem)
            return
        vals = None if valores is None else pd.Series(np.asarray(valores, dtype=object), index=df.index).loc[sel.index]
        gravados = 0
        for pos, (i, linha) in enumerate(sel.iterrows()):
            if nivel in self.linhas_nivel and not vazio(linha.get("NR_LINHA_ARQUIVO")):
                self.linhas_nivel[nivel].add(int(linha["NR_LINHA_ARQUIVO"]))
            if pos < MAX_ACHADOS_GRAVADOS_POR_REGRA:
                nr = linha.get("NR_LINHA_ARQUIVO")
                self._novo(r, nivel, 1, None if vazio(nr) else int(nr), linha.get("CHAVE_LINHA"), coluna,
                           None if vals is None else vals.loc[i], mensagem)
                gravados += 1
        if n > gravados:
            self._novo(r, nivel, n - gravados, None, None, coluna, None,
                       f"+{n - gravados} ocorrência(s) além das {gravados} detalhadas. {mensagem}")

    def nivel_etapa(self, etapa: str) -> str | None:
        niveis = [a["NIVEL"] for a in self.itens if a["ETAPA"] == etapa]
        return min(niveis, key=lambda n: ORDEM_NIVEL[n]) if niveis else None

    def tem_erro(self, etapa: str | None = None) -> bool:
        return any(a["NIVEL"] == "ERRO" and (etapa is None or a["ETAPA"] == etapa) for a in self.itens)

    def fechar_etapa(self, etapa: str, regra_ok: str):
        if not self.tem_erro(etapa):
            self.add(regra_ok, "Etapa concluída sem ERRO.")

    def df(self) -> pd.DataFrame:
        cols = ["ETAPA", "NIVEL", "REGRA", "QTD", "LINHA_ARQUIVO", "CHAVE", "COLUNA", "VALOR", "MENSAGEM"]
        d = pd.DataFrame(self.itens, columns=cols)
        d["LINHA_ARQUIVO"] = d["LINHA_ARQUIVO"].astype("Int64")
        return d

    def contagem_nivel(self, nivel: str) -> int:
        return int(sum(a["QTD"] for a in self.itens if a["NIVEL"] == nivel))


# ======================================================================================
# 6. LEITURA DO ARQUIVO
# ======================================================================================
@st.cache_data(show_spinner=False, max_entries=5)
def ler_arquivo(conteudo: bytes, codigo_layout: str) -> dict:
    """Lê a aba/arquivo bruto (tudo como texto/objeto) e separa cabeçalho, dados e rodapé do BI."""
    l = LAYOUT_POR_CODIGO[codigo_layout]
    info = {"abas": [], "ocultas": [], "aba_ok": True, "rodape": "", "linhas_vazias": 0}
    if l.formato == "csv":
        raw = pd.read_csv(io.BytesIO(conteudo), sep=l.csv_sep, encoding=l.csv_encoding, header=None,
                          dtype=object, keep_default_na=False, na_values=[], skip_blank_lines=False)
        info["abas"] = [l.aba]
    else:
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(conteudo), read_only=True)
        info["abas"] = list(wb.sheetnames)
        info["ocultas"] = [ws.title for ws in wb.worksheets if ws.sheet_state != "visible"]
        wb.close()
        if l.aba not in info["abas"]:
            info["aba_ok"] = False
            return info
        raw = pd.read_excel(io.BytesIO(conteudo), sheet_name=l.aba, header=None, dtype=object,
                            keep_default_na=False, na_values=[], engine="openpyxl")
    idx = l.linha_cabecalho - 1
    if len(raw) <= idx:
        info.update(cabecalho=[], dados=pd.DataFrame())
        return info
    cab = [str(x).strip() for x in raw.iloc[idx].tolist()]
    dados = raw.iloc[idx + 1:].copy()
    dados.columns = range(len(cab))
    dados.insert(0, "__linha", dados.index + 1)            # nº da linha na planilha (1 = primeira)
    dados = dados.reset_index(drop=True)
    # rodapé de filtros do BI
    primeira = dados.iloc[:, 1].map(lambda v: str(v).strip()) if len(dados) else pd.Series([], dtype=object)
    eh_rodape = primeira.map(lambda t: any(t.startswith(p) for p in l.rodape_prefixos))
    info["rodape"] = "\n".join(primeira[eh_rodape].tolist())
    dados = dados[~eh_rodape].copy()
    em_branco = dados.iloc[:, 1:].apply(lambda s: s.map(vazio)).all(axis=1) if len(dados) else pd.Series([], dtype=bool)
    info["linhas_vazias"] = int(em_branco.sum())
    dados = dados[~em_branco].reset_index(drop=True)
    info.update(cabecalho=cab, dados=dados)
    return info


def casa_cabecalho(c: Coluna, cab: str) -> bool:
    a, b = normalizar(c.arquivo), normalizar(cab)
    return a == b or (c.por_prefixo and b.startswith(a[:30]))


def periodo_do_rodape(rodape: str) -> tuple[date, date] | None:
    m = RE_PERIODO_RODAPE.search(rodape or "")
    if not m:
        return None
    ini = datetime.strptime(m.group(1), "%d/%m/%Y").date()
    fim = datetime.strptime(m.group(2), "%d/%m/%Y").date() - timedelta(days=1)   # "antes de" é exclusivo
    return ini, fim


# ======================================================================================
# 7. ETAPA 1 — ESTRUTURA
# ======================================================================================
def validar_estrutura(l: Layout, lido: dict, ach: Achados) -> dict | None:
    """Confere aba, cabeçalho e linhas. Devolve o mapa coluna_da_tabela -> posição no arquivo (ou None)."""
    if not lido["aba_ok"]:
        ach.add("ES01", f"Aba '{l.aba}' não encontrada. Abas do arquivo: {', '.join(lido['abas']) or '(nenhuma)'}.")
        return None
    if lido["ocultas"]:
        ach.add("ES08", "Abas ocultas: " + ", ".join(lido["ocultas"]), qtd=len(lido["ocultas"]))
    cab = lido.get("cabecalho", [])
    if not cab:
        ach.add("ES02", f"Cabeçalho não encontrado na linha {l.linha_cabecalho}.")
        return None

    mapa, usados = {}, set()
    for c in l.colunas:
        pos = [j for j, h in enumerate(cab) if casa_cabecalho(c, h) and j not in usados]
        if pos:
            mapa[c.tabela] = pos[0]
            usados.add(pos[0])
    faltam = [c.arquivo for c in l.colunas if c.tabela not in mapa]
    if faltam:
        sugestao = ""
        for outro in LAYOUTS:
            if outro.codigo != l.codigo and all(any(casa_cabecalho(c, h) for h in cab) for c in outro.colunas):
                sugestao = f" O arquivo parece ser do layout {outro.codigo} ({outro.titulo})."
        ach.add("ES02", "Colunas ausentes: " + "; ".join(faltam) + "." + sugestao, qtd=len(faltam))

    repetidos = [h for h in {normalizar(h) for h in cab if h} if sum(normalizar(x) == h for x in cab) > 1]
    if repetidos:
        ach.add("ES05", "Cabeçalhos repetidos: " + "; ".join(repetidos), qtd=len(repetidos))
    extras = [h for j, h in enumerate(cab) if j not in usados and h]
    dados = lido["dados"]
    sem_nome_com_dado = [j for j, h in enumerate(cab) if not h and len(dados) and not dados[j].map(vazio).all()]
    if extras or sem_nome_com_dado:
        ach.add("ES03", "; ".join(extras + ["(coluna sem nome)"] * len(sem_nome_com_dado)),
                qtd=len(extras) + len(sem_nome_com_dado))
    ordem = [mapa[c.tabela] for c in l.colunas if c.tabela in mapa]
    if ordem != sorted(ordem):
        ach.add("ES04", "Ordem do arquivo: " + " | ".join(cab[j] for j in sorted(ordem))[:400])

    if lido["linhas_vazias"]:
        ach.add("ES06", f"{lido['linhas_vazias']} linha(s) vazia(s).", qtd=lido["linhas_vazias"])
    if lido["rodape"]:
        extra = ""
        per = periodo_do_rodape(lido["rodape"])
        if per:
            extra += f" Período do filtro: {per[0]:%d/%m/%Y} a {per[1]:%d/%m/%Y}."
        m = RE_EXCLUIDOS_RODAPE.search(lido["rodape"])
        if m:
            extra += f" O relatório excluiu {m.group(1)} registro(s) por filtro."
        ach.add("ES07", "Linha de filtros aplicados descartada." + extra)
    if len(dados) == 0:
        ach.add("ES09", "Nenhuma linha de dados abaixo do cabeçalho.", qtd=0)
    if ach.tem_erro("Estrutura"):
        return None
    ach.fechar_etapa("Estrutura", "ES00")
    return mapa


# ======================================================================================
# 8. ETAPA 2 — CONTEÚDO (carga tipada + regras)
# ======================================================================================
def conv_valor(c: Coluna, v):
    """Converte uma célula. Devolve (valor, erro) com erro em {None, 'TIPO', 'DOMINIO'}.
    Valor que não converte vira achado de validação, não exceção."""
    if vazio(v):
        return None, None
    try:
        if c.tipo == "DATA":
            if isinstance(v, (pd.Timestamp, datetime)):
                return v.date(), None
            if isinstance(v, date):
                return v, None
            if isinstance(v, str):
                for f in c.formato.split("|"):
                    try:
                        return datetime.strptime(v.strip(), f).date(), None
                    except ValueError:
                        continue
            return None, "TIPO"
        if c.tipo == "INTEIRO":
            if isinstance(v, (bool, np.bool_)):
                return None, "TIPO"
            if isinstance(v, (int, np.integer)):
                return int(v), None
            if isinstance(v, (float, np.floating, Decimal)):
                return (int(v), None) if float(v).is_integer() else (None, "TIPO")
            s = str(v).strip().replace(",", ".")
            return (int(float(s)), None) if re.fullmatch(r"-?\d+(\.0+)?", s) else (None, "TIPO")
        if c.tipo == "NUMERO":
            if isinstance(v, (int, float, np.integer, np.floating, Decimal)) and not isinstance(v, bool):
                return float(v), None
            s = str(v).strip()
            s = s.replace(".", "").replace(",", ".") if c.formato == "," else s.replace(",", "")
            return float(s), None
        if c.tipo == "BOOLEANO":
            if isinstance(v, (bool, np.bool_)):
                return bool(v), None
            n = normalizar(v)
            if n in c.verdadeiro:
                return True, None
            if n in c.falso:
                return False, None
            return None, "TIPO"
        # TEXTO
        s = str(int(v)) if isinstance(v, float) and v.is_integer() else str(v)
        if "trim" in c.normalizacao or not c.normalizacao:
            s = s.strip()
        if "colapsar" in c.normalizacao:
            s = re.sub(r"\s+", " ", s).strip()
        if "upper" in c.normalizacao:
            s = s.upper()
        if "digitos" in c.normalizacao:
            s = re.sub(r"\D", "", s)
        if not s:
            return None, None
        if c.dominio:
            canon = {normalizar(x): x for x in c.dominio}
            if normalizar(s) in canon:
                return canon[normalizar(s)], None
            return s, "DOMINIO"
        return s, None
    except (ValueError, TypeError, OverflowError):
        return None, "TIPO"


def construir_chave(l: Layout, df: pd.DataFrame) -> pd.Series:
    """CHAVE_LINHA: colunas marcadas como chave ou, sem ID no arquivo, hash do conteúdo + nº da ocorrência."""
    if l.chave_derivada:
        h = _juntar(df, list(l.chave_derivada)).map(_sha1)
        return h.str[:16] + "#" + h.groupby(h).cumcount().astype(str)
    chaves = [c.tabela for c in l.colunas if c.chave]
    ch = _juntar(df, chaves, "|")
    nulo = pd.Series(False, index=df.index)
    for c in chaves:
        nulo |= df[c].map(vazio)
    return ch.where(~nulo, None)


def converter_dados(l: Layout, lido: dict, mapa: dict):
    """Aplica tipos e normalizações. Devolve (df tipado, erros por coluna, texto bruto por coluna)."""
    dados = lido["dados"]
    df = pd.DataFrame({"NR_LINHA_ARQUIVO": dados["__linha"].astype(int).to_numpy()})
    erros, brutos = {}, {}
    for c in l.colunas:
        origem = dados[mapa[c.tabela]].tolist()
        res = [conv_valor(c, v) for v in origem]
        df[c.tabela] = pd.Series([r[0] for r in res], index=df.index, dtype=object)
        erros[c.tabela] = pd.Series([r[1] for r in res], index=df.index, dtype=object)
        brutos[c.tabela] = pd.Series([None if vazio(v) else str(v) for v in origem], index=df.index, dtype=object)
    for nome, valor in l.constantes:
        df[nome] = valor
    return df, erros, brutos


def _checar_colunas(l: Layout, df, erros, brutos, ach: Achados):
    for c in l.colunas:
        col, val, err = c.tabela, df[c.tabela], erros[c.tabela]
        nulo = val.map(vazio) & err.isna()
        if c.obrigatoria:
            ach.add_linhas("CT01", df, nulo, col, f"{c.arquivo}: campo obrigatório vazio.")
        else:
            ach.add_linhas("CT08", df, nulo, col, f"{c.arquivo}: vazio (opcional).")
        ach.add_linhas("CT02", df, err.eq("TIPO"), col, f"{c.arquivo}: valor não converte para {c.tipo}.",
                       valores=brutos[col])
        ach.add_linhas("CT05", df, err.eq("DOMINIO"), col,
                       f"{c.arquivo}: fora do domínio ({', '.join(c.dominio)}).", valores=brutos[col])
        if c.tamanho and c.tipo == "TEXTO":
            ach.add_linhas("CT03", df, val.map(lambda v: isinstance(v, str) and len(v) > c.tamanho), col,
                           f"{c.arquivo}: acima de {c.tamanho} caracteres.", valores=val.map(lambda v: str(v)[:80]))
        if c.regex:
            ach.add_linhas("CT04", df, val.map(lambda v: isinstance(v, str) and not re.fullmatch(c.regex, v)), col,
                           f"{c.arquivo}: formato inesperado (esperado {c.regex}).", valores=val, nivel=c.nivel_regex)
        if c.minimo is not None or c.maximo is not None:
            def fora(v, c=c):
                if vazio(v) or isinstance(v, (str, date)):
                    return False
                return (c.minimo is not None and v < c.minimo) or (c.maximo is not None and v > c.maximo)
            ach.add_linhas("CT06", df, val.map(fora), col,
                           f"{c.arquivo}: fora do intervalo {c.minimo} a {c.maximo}.", valores=val)


def _tratar_chave_repetida(l: Layout, df: pd.DataFrame, ach: Achados) -> pd.DataFrame:
    """Aplica a regra de chave repetida do layout. Devolve o df sem as linhas descartadas."""
    if l.chave_derivada:
        return df
    comchave = df["CHAVE_LINHA"].notna()
    rep = comchave & df.duplicated("CHAVE_LINHA", keep=False)
    if not rep.any():
        return df
    regra = l.chave_repetida
    if regra == "BLOQUEIA":
        ach.add_linhas("CT07", df, rep, "CHAVE_LINHA", "Chave repetida: corrija o arquivo (layout bloqueia).",
                       valores=df["CHAVE_LINHA"])
        return df
    if regra == "MANTEM_PRIMEIRA":
        descartar = comchave & df.duplicated("CHAVE_LINHA", keep="first")
    elif regra == "MANTEM_ULTIMA":
        descartar = comchave & df.duplicated("CHAVE_LINHA", keep="last")
    else:  # DESCARTA
        descartar = rep
    ach.add_linhas("CT07", df, descartar, "CHAVE_LINHA", f"Chave repetida: linha descartada ({regra}).",
                   valores=df["CHAVE_LINHA"], nivel="ALERTA")
    return df[~descartar].reset_index(drop=True)


# ---- regras entre colunas do próprio arquivo (declaradas em Layout.checagens) ----
def _chk_periodo_rodape(l, df, ach, ctx):
    per = ctx["periodo_rodape"]
    if not per or l.coluna_periodo not in df:
        return
    d = df[l.coluna_periodo]
    fora = d.map(lambda v: isinstance(v, date) and not (per[0] <= v <= per[1]))
    ach.add_linhas("CT09", df, fora, l.coluna_periodo,
                   f"Data fora do período do filtro do BI ({per[0]:%d/%m/%Y} a {per[1]:%d/%m/%Y}).", valores=d)


def _chk_data_futura(l, df, ach, ctx):
    hoje = hoje_br()
    d = df[l.coluna_periodo]
    ach.add_linhas("CT10", df, d.map(lambda v: isinstance(v, date) and v > hoje), l.coluna_periodo,
                   "Data posterior a hoje.", valores=d)


def _chk_duplicidade_provavel(l, df, ach, ctx):
    cols = [c for c in l.colunas_duplicidade if c in df]
    com_celular = df["CELULAR"].map(lambda v: not vazio(v)) if "CELULAR" in df else pd.Series(True, index=df.index)
    chave = _juntar(df, cols)
    dup = com_celular & chave.duplicated(keep=False)
    ach.add_linhas("CT11", df, dup, "CELULAR",
                   "Mesma data, celular, nota e comentário em mais de uma linha (chaves diferentes).",
                   valores=df["CHAVE_LINHA"])


def _chk_nps_x_classificacao(l, df, ach, ctx):
    n, cl = df["NPS"], df["CLASSIFICACAO"]
    incoerente = (n.map(lambda v: isinstance(v, int) and v <= 6) & cl.eq("Elogio")) | \
                 (n.map(lambda v: isinstance(v, int) and v >= 9) & cl.eq("Reclamação"))
    if incoerente.any():
        ach.add("CT12", f"{int(incoerente.sum())} linha(s) com nota e classificação em sentidos opostos "
                        "(a classificação vem do comentário, não da nota).", qtd=int(incoerente.sum()))


CHECAGENS = {"periodo_rodape": _chk_periodo_rodape, "data_futura": _chk_data_futura,
             "duplicidade_provavel": _chk_duplicidade_provavel, "nps_x_classificacao": _chk_nps_x_classificacao}


def validar_conteudo(l: Layout, lido: dict, mapa: dict, controles: dict, ach: Achados):
    """Conteúdo: carga tipada, obrigatórios, domínios, chave, regras entre colunas e totais de controle.
    Devolve o df pronto para comparar (com CHAVE_LINHA e HASH_LINHA) e o período do arquivo."""
    df, erros, brutos = converter_dados(l, lido, mapa)
    n_lidas = len(df)
    _checar_colunas(l, df, erros, brutos, ach)
    df["CHAVE_LINHA"] = construir_chave(l, df)
    df = _tratar_chave_repetida(l, df, ach)
    descartadas = n_lidas - len(df)

    per_rodape = periodo_do_rodape(lido["rodape"])
    ctx = {"periodo_rodape": per_rodape}
    for nome in l.checagens:
        CHECAGENS[nome](l, df, ach, ctx)

    # totais de controle informados na tela
    if controles.get("LINHAS") not in (None, 0) and "LINHAS" in l.totais:
        esperado = int(controles["LINHAS"])
        if esperado != len(df):
            ach.add("CT14", f"Linhas informadas pela origem: {fmt_int(esperado)}; no arquivo: {fmt_int(len(df))} "
                            f"(diferença {len(df) - esperado:+d}).")
    nps_arq = calc_nps(df["NPS"]) if "NPS" in df else None
    if controles.get("NPS") is not None and "NPS" in l.totais and nps_arq is not None:
        if abs(controles["NPS"] - nps_arq) > TOLERANCIA_TOTAL_NPS:
            ach.add("CT15", f"NPS informado: {controles['NPS']:.1f}; calculado no arquivo: {nps_arq:.1f}.")

    # período do arquivo: do filtro do BI quando informado; senão, menor e maior data
    datas = df[l.coluna_periodo].dropna()
    datas = datas[datas.map(lambda v: isinstance(v, date))]
    per_dados = (min(datas), max(datas)) if len(datas) else None
    periodo = per_rodape or per_dados

    # resumo para conferência humana
    partes = [f"{fmt_int(len(df))} linha(s)"]
    if periodo:
        partes.append(f"período {periodo[0]:%d/%m/%Y} a {periodo[1]:%d/%m/%Y}" + (" (rodapé do BI)" if per_rodape else ""))
    if nps_arq is not None:
        por_grupo = [f"{g} {calc_nps(s['NPS'])} ({fmt_int(len(s))})".replace(".", ",") for g, s in
                     df.groupby(l.coluna_grupo, sort=True)] if l.coluna_grupo in df else []
        partes.append("NPS " + f"{nps_arq}".replace(".", ",") + (" · " + " · ".join(por_grupo) if por_grupo else ""))
    ach.add("CT17", " | ".join(partes))
    ach.fechar_etapa("Conteúdo", "CT00")

    # hash da linha (conteúdo) e flags
    cols_hash = [c.tabela for c in l.colunas if c.no_hash] + [n for n, _ in l.constantes]
    df["HASH_LINHA"] = _juntar(df, cols_hash).map(_sha1)
    df["FLAG_CRITICA"] = df["NR_LINHA_ARQUIVO"].isin(ach.linhas_nivel["CRÍTICO"]).astype(int)
    df["FLAG_ALERTA"] = df["NR_LINHA_ARQUIVO"].isin(ach.linhas_nivel["ALERTA"]).astype(int)
    return df.reset_index(drop=True), periodo, descartadas, nps_arq


# ======================================================================================
# 9. ETAPA 3 — COMPARAÇÃO COM O VIGENTE E COM CARGAS ANTERIORES
# ======================================================================================
def ler_vigente(d: Destino, l: Layout) -> pd.DataFrame:
    cols = ", ".join(n for n, _ in colunas_tabela(l))
    return sql_df(f"SELECT {cols} FROM {d.vigente(l)}")


def ler_historico_layout(d: Destino, l: Layout) -> pd.DataFrame:
    return sql_df(f"SELECT ID_CARGA, ARQUIVO, DT_UPLOAD, PERIODO_INI, PERIODO_FIM, HASH_ARQUIVO "
                  f"FROM {d.cargas} WHERE LAYOUT = ? AND STATUS = 'CONCLUIDO' ORDER BY DT_UPLOAD DESC", [l.codigo])


def _datas(serie) -> pd.Series:
    return pd.to_datetime(serie, errors="coerce").dt.date


def comparar_com_vigente(l: Layout, novo: pd.DataFrame, vig: pd.DataFrame, modo: str, periodo) -> dict:
    """Classifica cada linha do arquivo contra o vigente (mesma CHAVE_LINHA):
    INCLUIDO (chave nova), ALTERADO (hash diferente), INALTERADO (hash igual; não é regravada).
    Ausentes do arquivo viram REMOVIDO só na carga COMPLETA ou POR PERÍODO, e só nos grupos (unidades)
    que aparecem no arquivo e, no período, dentro das datas cobertas."""
    novo = novo.copy()
    campos = [c.tabela for c in l.colunas if c.no_hash and not c.chave]
    log = []

    def reg(tipo, chave, campo=None, ant=None, nov=None, nr=None, id_ant=None):
        log.append({"ID_CARGA_ANTERIOR": id_ant, "TIPO_ALTERACAO": tipo, "CHAVE_LINHA": chave, "CAMPO": campo,
                    "VALOR_ANTERIOR": ant, "VALOR_NOVO": nov, "NR_LINHA_ARQUIVO": nr})

    if vig.empty:
        novo["TIPO_ALTERACAO"] = "INCLUIDO"
        for ch, nr in zip(novo["CHAVE_LINHA"], novo["NR_LINHA_ARQUIVO"]):
            reg("INCLUIDO", ch, nr=int(nr))
        return {"novo": novo, "gravar": novo.copy(), "removidos": vig.copy(), "carga_inicial": True,
                "log": pd.DataFrame(log), "vig": vig,
                "resumo": {"incluidos": len(novo), "alterados": 0, "removidos": 0, "inalterados": 0}}

    vig = vig.drop_duplicates("CHAVE_LINHA").set_index("CHAVE_LINHA", drop=False)
    existe = novo["CHAVE_LINHA"].isin(vig.index)
    hash_vig = novo["CHAVE_LINHA"].map(vig["HASH_LINHA"])
    novo["TIPO_ALTERACAO"] = np.where(~existe, "INCLUIDO",
                                      np.where(hash_vig == novo["HASH_LINHA"], "INALTERADO", "ALTERADO"))
    for _, r in novo[novo["TIPO_ALTERACAO"] == "INCLUIDO"].iterrows():
        reg("INCLUIDO", r["CHAVE_LINHA"], nr=int(r["NR_LINHA_ARQUIVO"]))
    for _, r in novo[novo["TIPO_ALTERACAO"] == "ALTERADO"].iterrows():
        v = vig.loc[r["CHAVE_LINHA"]]
        achou = False
        for c in campos:
            if _norm(r[c]) != _norm(v[c]):
                achou = True
                reg("ALTERADO", r["CHAVE_LINHA"], c, _exibir(v[c]), _exibir(r[c]), int(r["NR_LINHA_ARQUIVO"]),
                    v["ID_CARGA"])
        if not achou:      # hash diferente sem campo diferente: definição do hash mudou entre versões do app
            reg("ALTERADO", r["CHAVE_LINHA"], "(hash)", v["HASH_LINHA"], r["HASH_LINHA"],
                int(r["NR_LINHA_ARQUIVO"]), v["ID_CARGA"])

    # ausentes -> REMOVIDO
    ausentes = vig[~vig.index.isin(set(novo["CHAVE_LINHA"]))]
    if modo == MODO_INCREMENTAL:
        ausentes = ausentes.iloc[0:0]
    else:
        if l.coluna_grupo in novo and l.coluna_grupo in ausentes:
            ausentes = ausentes[ausentes[l.coluna_grupo].isin(set(novo[l.coluna_grupo].dropna()))]
        if modo == MODO_PERIODO and periodo:
            d = _datas(ausentes[l.coluna_periodo])
            ausentes = ausentes[(d >= periodo[0]) & (d <= periodo[1])]
    removidos = ausentes.copy()
    if len(removidos):
        removidos["TIPO_ALTERACAO"] = "REMOVIDO"
        removidos["NR_LINHA_ARQUIVO"] = pd.array([None] * len(removidos), dtype="Int64")
        removidos["FLAG_CRITICA"] = 0
        removidos["FLAG_ALERTA"] = 0
        for _, r in removidos.iterrows():
            reg("REMOVIDO", r["CHAVE_LINHA"], id_ant=r["ID_CARGA"])
    gravar = pd.concat([novo[novo["TIPO_ALTERACAO"].isin(["INCLUIDO", "ALTERADO"])], removidos[novo.columns]],
                       ignore_index=True) if len(removidos) else novo[novo["TIPO_ALTERACAO"].isin(
        ["INCLUIDO", "ALTERADO"])].copy()
    contagem = novo["TIPO_ALTERACAO"].value_counts()
    resumo = {"incluidos": int(contagem.get("INCLUIDO", 0)), "alterados": int(contagem.get("ALTERADO", 0)),
              "removidos": len(removidos), "inalterados": int(contagem.get("INALTERADO", 0))}
    return {"novo": novo, "gravar": gravar, "removidos": removidos, "carga_inicial": False,
            "log": pd.DataFrame(log), "vig": vig.reset_index(drop=True), "resumo": resumo}


def checagens_comparacao(l: Layout, df: pd.DataFrame, comp: dict, hist: pd.DataFrame, periodo, modo: str,
                         hash_arquivo: str, ach: Achados):
    r = comp["resumo"]
    if comp["carga_inicial"]:
        ach.add("CP07", f"{fmt_int(r['incluidos'])} linha(s) serão gravadas como carga inicial.")
    else:
        ach.add("CP01", f"{fmt_int(r['incluidos'])} incluído(s) · {fmt_int(r['alterados'])} alterado(s) · "
                        f"{fmt_int(r['removidos'])} removido(s) · {fmt_int(r['inalterados'])} inalterado(s).")
    if not hist.empty and (hist["HASH_ARQUIVO"] == hash_arquivo).any():
        ult = hist[hist["HASH_ARQUIVO"] == hash_arquivo].iloc[0]
        ach.add("CP08", f"Mesmo arquivo carregado em {pd.Timestamp(ult['DT_UPLOAD']):%d/%m/%Y %H:%M}. "
                        "Nada será gravado se não houver diferenças.")

    vig = comp["vig"]
    if not comp["carga_inicial"] and periodo:
        dv = vig.copy()
        dv = dv[(_datas(dv[l.coluna_periodo]) >= periodo[0]) & (_datas(dv[l.coluna_periodo]) <= periodo[1])]
        grupos = sorted(df[l.coluna_grupo].dropna().unique()) if l.coluna_grupo in df else [None]
        for g in grupos:
            f = df if g is None else df[df[l.coluna_grupo] == g]
            v = dv if g is None else dv[dv[l.coluna_grupo] == g]
            rot = g or "Total"
            if len(v) and len(f) < len(v) * (1 - LIMITE_QUEDA_PCT / 100):
                ach.add("CP02", f"{rot}: {fmt_int(len(f))} linha(s) no arquivo contra {fmt_int(len(v))} vigentes no "
                                f"período ({(len(f) / len(v) - 1) * 100:+.0f}%; limite -{LIMITE_QUEDA_PCT:.0f}%).")
            if len(v) >= MIN_LINHAS_COMPARACAO and len(f) >= MIN_LINHAS_COMPARACAO:
                a, b = calc_nps(f["NPS"]), calc_nps(v["NPS"])
                if a is not None and b is not None and abs(a - b) > LIMITE_VARIACAO_NPS:
                    ach.add("CP04", f"{rot}: NPS do arquivo {a:.1f} contra {b:.1f} vigente no mesmo período "
                                    f"({a - b:+.1f} pts; limite ±{LIMITE_VARIACAO_NPS:.0f}).")
    if r["removidos"] and len(vig):
        base = len(vig)
        if r["removidos"] / base * 100 > LIMITE_REMOVIDOS_PCT:
            ach.add("CP03", f"{fmt_int(r['removidos'])} de {fmt_int(base)} linhas vigentes "
                            f"({r['removidos'] / base:.0%}) seriam removidas; limite {LIMITE_REMOVIDOS_PCT:.0f}%.")

    if periodo and not hist.empty:
        ini_h, fim_h = _datas(hist["PERIODO_INI"]), _datas(hist["PERIODO_FIM"])
        sobrepoe = hist[(ini_h <= periodo[1]) & (fim_h >= periodo[0])]
        if len(sobrepoe):
            u = sobrepoe.iloc[0]
            ach.add("CP05", f"Período já coberto por {len(sobrepoe)} carga(s); a mais recente em "
                            f"{pd.Timestamp(u['DT_UPLOAD']):%d/%m/%Y %H:%M} ({u['ARQUIVO']}).", qtd=len(sobrepoe))
        ultimo_fim = fim_h.dropna().max() if fim_h.notna().any() else None
        if ultimo_fim and (periodo[0] - ultimo_fim).days > LIMITE_LACUNA_DIAS:
            ach.add("CP06", f"Última carga cobre até {ultimo_fim:%d/%m/%Y}; este arquivo começa em "
                            f"{periodo[0]:%d/%m/%Y} ({(periodo[0] - ultimo_fim).days} dias sem cobertura).")
    ach.fechar_etapa("Comparação", "CP00")


# ======================================================================================
# 10. ORQUESTRAÇÃO DA PRÉ-ANÁLISE (nada é gravado aqui)
# ======================================================================================
def analisar(l: Layout, conteudo: bytes, modo: str, controles: dict, d: Destino, objetos_ok: bool) -> dict:
    ach = Achados()
    hash_arquivo = hashlib.sha256(conteudo).hexdigest()
    res = {"layout": l, "ach": ach, "df": None, "comparacao": None, "periodo": None, "descartadas": 0,
           "nps": None, "hash": hash_arquivo, "tamanho": len(conteudo), "modo": modo, "lido": None}
    try:
        lido = ler_arquivo(conteudo, l.codigo)
    except Exception as e:
        ach.add("ES01", f"Não foi possível abrir o arquivo: {e}")
        return res
    res["lido"] = lido
    mapa = validar_estrutura(l, lido, ach)
    if mapa is None:
        ach.add("CP90", "Etapas 2 e 3 não executadas: corrija a estrutura do arquivo.")
        return res
    df, periodo, descartadas, nps = validar_conteudo(l, lido, mapa, controles, ach)
    res.update(df=df, periodo=periodo, descartadas=descartadas, nps=nps)
    if ach.tem_erro():
        ach.add("CP90", "Comparação não executada: corrija os ERROS das etapas anteriores.")
        return res
    if not objetos_ok:
        ach.add("CP90", "Comparação não executada: os objetos de destino ainda não existem.")
        return res
    vig = ler_vigente(d, l)
    hist = ler_historico_layout(d, l)
    comp = comparar_com_vigente(l, df, vig, modo, periodo)
    checagens_comparacao(l, df, comp, hist, periodo, modo, hash_arquivo, ach)
    res["comparacao"] = comp
    return res


# ======================================================================================
# 11. GRAVAÇÃO
# ======================================================================================
def _write(d: Destino, df: pd.DataFrame, tabela: str):
    session.write_pandas(df, tabela, database=d.database, schema=d.schema, quote_identifiers=True,
                         auto_create_table=False, overwrite=False)


def _df_para_gravar(l: Layout, df: pd.DataFrame, id_carga: str) -> pd.DataFrame:
    cols = [n for n, _ in colunas_tabela(l)]
    out = df.copy()
    out["ID_CARGA"] = id_carga
    out = out[cols]
    for c in l.colunas:
        if c.tipo == "INTEIRO":
            out[c.tabela] = pd.array([None if vazio(v) else int(v) for v in out[c.tabela]], dtype="Int64")
        elif c.tipo == "BOOLEANO":
            out[c.tabela] = pd.array([None if vazio(v) else bool(v) for v in out[c.tabela]], dtype="boolean")
    out["NR_LINHA_ARQUIVO"] = pd.array([None if vazio(v) else int(v) for v in out["NR_LINHA_ARQUIVO"]], dtype="Int64")
    return out


def gravar_carga(d: Destino, analise: dict, meta: dict, login: str, role: str, observacao: str) -> str:
    """Grava controle -> dados -> validações -> alterações -> CONCLUIDO. Em falha, apaga o que gravou e marca ERRO."""
    l, comp, ach = analise["layout"], analise["comparacao"], analise["ach"]
    r = comp["resumo"]
    gravar = comp["gravar"]
    id_carga = str(uuid.uuid4())
    per = analise["periodo"] or (None, None)
    sql_exec(
        f"""INSERT INTO {d.cargas} (ID_CARGA, LAYOUT, ARQUIVO, MODO_CARGA, LINHAS_LIDAS, LINHAS_GRAVADAS,
               LINHAS_DESCARTADAS, QTD_INCLUIDOS, QTD_ALTERADOS, QTD_REMOVIDOS, QTD_INALTERADOS, QTD_ERROS,
               QTD_CRITICOS, QTD_ALERTAS, PERIODO_INI, PERIODO_FIM, NPS_ARQUIVO, HASH_ARQUIVO, TAMANHO_BYTES,
               ABA_ORIGEM, LOGIN_USUARIO, ROLE_USUARIO, DT_UPLOAD, STATUS, OBSERVACAO, APP_VERSAO, RESUMO_VALIDACAO)
            SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, {TS_AGORA}, 'EM_CARGA', ?, ?, ?""",
        [id_carga, l.codigo, meta["nome"], analise["modo"], len(analise["df"]) + analise["descartadas"], len(gravar),
         analise["descartadas"], r["incluidos"], r["alterados"], r["removidos"], r["inalterados"],
         ach.contagem_nivel("ERRO"), ach.contagem_nivel("CRÍTICO"), ach.contagem_nivel("ALERTA"),
         per[0], per[1], analise["nps"], analise["hash"], analise["tamanho"], l.aba, login, role,
         (observacao or "").strip() or None, APP_VERSAO,
         json.dumps({"modo": analise["modo"], "resumo": r, "controles": meta.get("controles", {})},
                    ensure_ascii=False, default=str)],
    )
    try:
        if len(gravar):
            _write(d, _df_para_gravar(l, gravar, id_carga), d.n_dados(l))
            n = sql_exec(f"SELECT COUNT(*) FROM {d.dados(l)} WHERE ID_CARGA = ?", [id_carga])[0][0]
            if n != len(gravar):
                raise RuntimeError(f"Conferência falhou: {n} linhas gravadas de {len(gravar)}.")
        val = ach.df()
        val.insert(0, "ID_CARGA", id_carga)
        _write(d, val, d.n_validacoes)
        log = comp["log"]
        if len(log):
            log = log.copy()
            log.insert(0, "LAYOUT", l.codigo)
            log.insert(0, "ID_CARGA", id_carga)
            log["NR_LINHA_ARQUIVO"] = log["NR_LINHA_ARQUIVO"].astype("Int64")
            _write(d, log[[n for n, _ in COLUNAS_ALTERACOES]], d.n_alteracoes)
        sql_exec(f"UPDATE {d.cargas} SET STATUS = 'CONCLUIDO' WHERE ID_CARGA = ?", [id_carga])
    except Exception as erro:
        try:
            for tabela in (d.dados(l), d.validacoes, d.alteracoes):
                sql_exec(f"DELETE FROM {tabela} WHERE ID_CARGA = ?", [id_carga])
        finally:
            sql_exec(f"UPDATE {d.cargas} SET STATUS = 'ERRO', MENSAGEM_ERRO = ? WHERE ID_CARGA = ?",
                     [str(erro)[:4000], id_carga])
        raise
    finally:
        limpar_caches()
    return id_carga


# ======================================================================================
# 12. CONSULTAS DE TELA (cache com TTL; limpo após gravação)
# ======================================================================================
@st.cache_data(ttl=TTL_CONSULTAS, show_spinner=False)
def q_vigente(view: str, coluna_ordem: str, limite: int) -> pd.DataFrame:
    return sql_df(f"SELECT * FROM {view} ORDER BY {coluna_ordem} DESC, CHAVE_LINHA LIMIT {int(limite)}")


@st.cache_data(ttl=TTL_CONSULTAS, show_spinner=False)
def q_historico(cargas: str) -> pd.DataFrame:
    return sql_df(f"SELECT DT_UPLOAD, LAYOUT, ARQUIVO, MODO_CARGA, STATUS, LOGIN_USUARIO, ROLE_USUARIO, LINHAS_LIDAS, "
                  f"LINHAS_GRAVADAS, LINHAS_DESCARTADAS, QTD_INCLUIDOS, QTD_ALTERADOS, QTD_REMOVIDOS, "
                  f"QTD_INALTERADOS, QTD_ERROS, QTD_CRITICOS, QTD_ALERTAS, PERIODO_INI, PERIODO_FIM, NPS_ARQUIVO, "
                  f"OBSERVACAO, MENSAGEM_ERRO, APP_VERSAO, ID_CARGA FROM {cargas} ORDER BY DT_UPLOAD DESC LIMIT 500")


@st.cache_data(ttl=TTL_CONSULTAS, show_spinner=False)
def q_detalhe(tabela: str, id_carga: str, ordem: str, limite: int = 5000) -> pd.DataFrame:
    return sql_df(f"SELECT * FROM {tabela} WHERE ID_CARGA = ? ORDER BY {ordem} LIMIT {int(limite)}", [id_carga])


@st.cache_data(ttl=TTL_CONSULTAS, show_spinner=False)
def q_contagem(tabela: str) -> int:
    return int(sql_df(f"SELECT COUNT(*) AS N FROM {tabela}")["N"].iloc[0])


def limpar_caches():
    for f in (q_vigente, q_historico, q_detalhe, q_contagem):
        f.clear()


# ======================================================================================
# 13. ARQUIVO MODELO (gerado da definição das colunas)
# ======================================================================================
def gerar_modelo(l: Layout) -> bytes:
    cab = [c.arquivo for c in l.colunas]
    linhas = [[(c.exemplos[i] if i < len(c.exemplos) else None) for c in l.colunas] for i in range(3)]
    linhas = [[None if v == "" else v for v in ln] for ln in linhas]
    if l.formato == "csv":
        df = pd.DataFrame(linhas, columns=cab)
        return df.to_csv(index=False, sep=l.csv_sep).encode(l.csv_encoding)
    import openpyxl
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = l.aba
    for _ in range(l.linha_cabecalho - 1):
        ws.append([])
    ws.append(cab)
    for ln in linhas:
        ws.append(ln)
    for j, c in enumerate(l.colunas, start=1):
        ws.column_dimensions[openpyxl.utils.get_column_letter(j)].width = min(max(len(c.arquivo), 14), 45)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def mascarar_pii(df: pd.DataFrame, l: Layout) -> pd.DataFrame:
    out = df.copy()
    for c in l.colunas:
        if c.pii == "NOME" and c.tabela in out:
            out = out.drop(columns=[c.tabela])
        elif c.pii == "CELULAR" and c.tabela in out:
            out[c.tabela] = out[c.tabela].map(lambda v: None if vazio(v) else str(v)[:2] + "*****" + str(v)[-4:])
    return out


# ======================================================================================
# 14. BARRA SUPERIOR
# ======================================================================================
def _mime(b: bytes) -> str:
    if b[:8] == b"\x89PNG\r\n\x1a\n":
        return "image/png"
    if b[:3] == b"\xff\xd8\xff":
        return "image/jpeg"
    if b"<svg" in b[:500].lower():
        return "image/svg+xml"
    return "application/octet-stream"


@st.cache_data(ttl=600, show_spinner=False)
def carregar_logo() -> dict:
    """Procura o logo na pasta do app; se não achar, no STAGE_LOGO. Sem logo, a barra mostra o texto AFIP."""
    try:
        pasta_app = os.path.dirname(os.path.abspath(__file__))
    except NameError:
        pasta_app = os.getcwd()
    alvos = {n.lower() for n in ARQUIVOS_LOGO}
    for pasta in dict.fromkeys([pasta_app, os.getcwd(), "/opt/app", "/tmp/appRoot"]):
        if os.path.isdir(pasta):
            nome = next((a for a in sorted(os.listdir(pasta)) if a.lower() in alvos), None)
            if nome:
                with open(os.path.join(pasta, nome), "rb") as f:
                    b = f.read()
                return {"bytes": b, "mime": _mime(b)}
    if STAGE_LOGO:
        try:
            with session.file.get_stream(STAGE_LOGO) as s:
                b = s.read()
            return {"bytes": b, "mime": _mime(b)}
        except Exception:
            pass
    return {"bytes": None, "mime": None}


def barra_superior(login: str, role: str, destino_txt: str):
    logo = carregar_logo()
    if logo["bytes"]:
        logo_html = (f'<img src="data:{logo["mime"]};base64,{base64.b64encode(logo["bytes"]).decode()}" alt="AFIP" '
                     f'style="height:40px;width:auto;border-radius:6px;">')
    else:
        logo_html = (f'<span style="font-weight:700;font-size:20px;letter-spacing:1px;background:#FFF;'
                     f'color:{COR_BARRA};border-radius:6px;padding:4px 10px;">AFIP</span>')
    st.markdown(f"""
<style>
  header[data-testid="stHeader"] {{ background: transparent; }}
  .block-container {{ padding-top: 1.2rem; }}
  div[class*="st-key-cancelar_"] button {{ background-color: {COR_BARRA} !important; color: #FFFFFF !important;
      border-color: {COR_BARRA} !important; }}
  div[class*="st-key-cancelar_"] button p {{ color: #FFFFFF !important; }}
</style>
<div style="display:flex;align-items:center;gap:16px;background:{COR_BARRA};border-radius:10px;padding:12px 20px;margin-bottom:1rem;">
  {logo_html}
  <div style="width:1px;align-self:stretch;background:rgba(255,255,255,.35);"></div>
  <div>
    <p style="font-size:20px;font-weight:600;line-height:1.2;margin:0;color:{COR_TEXTO_BARRA};">{html.escape(NOME_ROTINA)}</p>
    <p style="font-size:13px;opacity:.85;margin:0;color:{COR_TEXTO_BARRA};">{html.escape(SUBTITULO_ROTINA)}</p>
  </div>
  <div style="margin-left:auto;text-align:right;font-size:12px;line-height:1.5;color:{COR_TEXTO_BARRA};">
    <div><span style="opacity:.75;">Usuário</span> {html.escape(login)} · <span style="opacity:.75;">Role</span> {html.escape(role or "—")}</div>
    <div><span style="opacity:.75;">Destino</span> {html.escape(destino_txt)} · v{html.escape(APP_VERSAO)}</div>
  </div>
</div>
""", unsafe_allow_html=True)


# ======================================================================================
# 15. INTERFACE
# ======================================================================================
login = obter_login()
if "_role" not in st.session_state:
    st.session_state["_role"] = obter_role()
role = st.session_state["_role"]
editor = pode_gravar(login, role)

destino = Destino(DATABASE, SCHEMA, PREFIXO)
barra_superior(login, role, f"{destino.database}.{destino.schema}")
_invalidos = {k: v for k, v in destino.identificadores().items() if not RE_IDENT.match(v or "")}
if _invalidos:
    st.error("Identificadores inválidos (letras, números, _ ou $, começando por letra ou _): "
             + ", ".join(f"{k} = '{v}'" for k, v in _invalidos.items()))
    st.stop()

CHAVE_ESTRUTURA = f"_estrutura::{destino.database}.{destino.schema}.{destino.prefixo}"


def estrutura_atual(forcar: bool = False) -> dict:
    """Consulta o INFORMATION_SCHEMA uma vez por sessão (e após criar/atualizar objetos)."""
    if forcar or CHAVE_ESTRUTURA not in st.session_state:
        st.session_state[CHAVE_ESTRUTURA] = verificar_estrutura(destino)
    return st.session_state[CHAVE_ESTRUTURA]


try:
    estrutura = estrutura_atual()
except Exception as e:
    st.error(f"Não foi possível acessar {destino.database}.{destino.schema}. Verifique se existem e se o dono do app "
             f"tem USAGE, CREATE TABLE/VIEW e ALTER sobre eles.\n\n{e}")
    st.stop()
objetos_ok = estrutura["ok"]

(aba_upload, aba_vig, aba_hist, aba_regras, aba_cfg, aba_ddl, aba_versao) = st.tabs(
    ["Upload", "Versões vigentes", "Histórico de cargas", "Regras de negócio", "Configuração", "DDL e estrutura",
     "Controle de versão"])

# --------------------------------------------------------------------------------------
# Upload
# --------------------------------------------------------------------------------------
with aba_upload:
    if not objetos_ok:
        st.warning("Faltam objetos ou colunas no destino. Veja a aba 'DDL e estrutura'.")
        if editor and st.button("Criar objetos agora", key="criar_upload"):
            criou = False
            try:
                criar_objetos(destino)
                estrutura_atual(forcar=True)
                criou = True
            except Exception as e:
                st.error(f"Falha ao criar objetos: {e}")
            if criou:
                rerun()
    if not editor:
        st.info("Seu usuário pode consultar e fazer a pré-análise dos arquivos, mas não pode gravar cargas "
                f"(roles de edição: {', '.join(ROLES_EDITORES) or '—'}).")

    seq = st.session_state.setdefault("upload_seq", 0)

    def nova_carga():
        st.session_state["upload_seq"] += 1
        for k in [k for k in st.session_state if k.startswith("_analise::")] + ["ultimo_hash_gravado", "msg_carga"]:
            st.session_state.pop(k, None)

    c_l, c_m = st.columns([2, 3])
    layout = c_l.selectbox("Tipo de arquivo (layout)", LAYOUTS, format_func=lambda x: x.titulo,
                           key=f"layout_{seq}")
    modo = c_m.radio("Modo de carga", list(layout.modos), format_func=ROTULO_MODO.get,
                     index=list(layout.modos).index(layout.modo_padrao), key=f"modo_{seq}_{layout.codigo}")
    st.caption(f"Origem: {layout.origem}. Aba `{layout.aba}`, cabeçalho na linha {layout.linha_cabecalho}. "
               + (f"Chave: `{', '.join(c.tabela for c in layout.colunas if c.chave)}` (repetida: "
                  f"{layout.chave_repetida})." if not layout.chave_derivada else
                  "Sem ID no arquivo: a chave é o hash do conteúdo da linha + nº da ocorrência."))
    st.download_button("Baixar modelo", data=gerar_modelo(layout),
                       file_name=f"modelo_{layout.codigo.lower()}.xlsx" if layout.formato == "xlsx"
                       else f"modelo_{layout.codigo.lower()}.csv",
                       mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                       key=f"modelo_{seq}", help="Cabeçalho idêntico ao que o app exige, gerado da definição.")

    arquivo = st.file_uploader("Arquivo exportado do BI", type=["xlsx", "xlsm", "csv"], key=f"arquivo_{seq}")

    controles = {}
    with st.expander("Totais de controle informados pela origem (opcional)"):
        cc1, cc2 = st.columns(2)
        if "LINHAS" in layout.totais:
            n_esp = cc1.number_input("Linhas esperadas (0 = não conferir)", min_value=0, value=0, step=1,
                                     key=f"ctl_linhas_{seq}")
            controles["LINHAS"] = int(n_esp) or None
        if "NPS" in layout.totais:
            txt = cc2.text_input("NPS esperado (ex.: 86,8)", key=f"ctl_nps_{seq}").strip().replace(",", ".")
            try:
                controles["NPS"] = float(txt) if txt else None
            except ValueError:
                controles["NPS"] = None
                cc2.warning("NPS esperado inválido; ignorado.")

    if arquivo is not None:
        conteudo = arquivo.getvalue()
        chave_analise = (f"_analise::{hashlib.sha256(conteudo).hexdigest()}::{layout.codigo}::{modo}::"
                         f"{json.dumps(controles, sort_keys=True)}::{estrutura['ok']}")
        if chave_analise not in st.session_state:
            with st.spinner("Lendo, validando e comparando com o vigente..."):
                try:
                    st.session_state[chave_analise] = analisar(layout, conteudo, modo, controles, destino, objetos_ok)
                except Exception as e:
                    st.error(f"Não foi possível analisar o arquivo: {e}")
                    st.stop()
        analise = st.session_state[chave_analise]
        ach, df, comp = analise["ach"], analise["df"], analise["comparacao"]
        ach_df = ach.df()

        n_err, n_cri, n_ale = (ach.contagem_nivel(x) for x in ("ERRO", "CRÍTICO", "ALERTA"))
        m = st.columns(6)
        m[0].metric("Linhas lidas", fmt_int(len(df) + analise["descartadas"]) if df is not None else "—")
        m[1].metric("NPS do arquivo", f"{analise['nps']:.1f}".replace(".", ",") if analise["nps"] is not None else "—")
        m[2].metric("Erros", n_err)
        m[3].metric("Críticos", n_cri)
        m[4].metric("Alertas", n_ale)
        m[5].metric("Linhas a gravar", fmt_int(len(comp["gravar"])) if comp is not None else "—")

        st.subheader("Validação por etapa")
        cols_etapa = st.columns(3)
        for col, etapa in zip(cols_etapa, ETAPAS):
            nv = ach.nivel_etapa(etapa)
            col.metric(etapa, nv if nv else "não executada")
        resumo = (ach_df.groupby(["ETAPA", "NIVEL", "REGRA"], as_index=False)["QTD"].sum()
                  .assign(_e=lambda x: x["ETAPA"].map(ETAPAS.index), _n=lambda x: x["NIVEL"].map(ORDEM_NIVEL))
                  .sort_values(["_e", "_n", "REGRA"]).drop(columns=["_e", "_n"]))
        st.dataframe(resumo, use_container_width=True, hide_index=True)

        with st.expander(f"Achados detalhados ({fmt_int(len(ach_df))} linhas)"):
            f1, f2 = st.columns(2)
            f_etapa = f1.multiselect("Etapa", ETAPAS, default=ETAPAS, key=f"f_etapa_{seq}")
            f_nivel = f2.multiselect("Nível", NIVEIS, default=[n for n in NIVEIS if n != "OK"], key=f"f_nivel_{seq}")
            filtrado = ach_df[ach_df["ETAPA"].isin(f_etapa) & ach_df["NIVEL"].isin(f_nivel)]
            st.dataframe(filtrado, use_container_width=True, hide_index=True)
            st.download_button("Baixar achados (CSV)", data=ach_df.to_csv(index=False, sep=";").encode("utf-8-sig"),
                               file_name=f"achados_{layout.codigo.lower()}.csv", mime="text/csv",
                               key=f"dl_achados_{seq}")

        if df is not None:
            with st.expander("Prévia das primeiras linhas e tipos detectados"):
                st.dataframe(df.head(50), use_container_width=True, hide_index=True)
                tipos = pd.DataFrame([{"Coluna": c.tabela, "Tipo definido": c.tipo,
                                       "Preenchidas": int(df[c.tabela].map(lambda v: not vazio(v)).sum()),
                                       "Vazias": int(df[c.tabela].map(vazio).sum()),
                                       "Distintas": int(df[c.tabela].dropna().astype(str).nunique()),
                                       "Exemplo": next((str(v) for v in df[c.tabela] if not vazio(v)), "")[:60]}
                                      for c in layout.colunas])
                st.dataframe(tipos, use_container_width=True, hide_index=True)
        if comp is not None and len(comp["log"]):
            with st.expander(f"Alterações em relação ao vigente ({fmt_int(len(comp['log']))} registros)"):
                tipos_sel = st.multiselect("Mostrar", ["INCLUIDO", "ALTERADO", "REMOVIDO"],
                                           default=["ALTERADO", "REMOVIDO"] if not comp["carga_inicial"]
                                           else ["INCLUIDO"], key=f"f_tipo_{seq}")
                st.dataframe(comp["log"][comp["log"]["TIPO_ALTERACAO"].isin(tipos_sel)].head(2000),
                             use_container_width=True, hide_index=True)

        st.subheader("Gravar")
        sem_alteracao = comp is not None and len(comp["gravar"]) == 0
        if sem_alteracao:
            st.info("Nenhuma diferença em relação ao vigente: não há o que gravar.")
        observacao = st.text_area("Observação sobre esta carga (opcional)", max_chars=4000, key=f"obs_{seq}",
                                  placeholder="Ex.: export de jan a out/2026 pedido pela Camila.")
        ja_gravado = st.session_state.get("ultimo_hash_gravado") == analise["hash"]
        bloqueado = (comp is None or n_err > 0 or not objetos_ok or not editor or sem_alteracao or ja_gravado)

        if ja_gravado:
            st.success(st.session_state.get("msg_carga", "Carga concluída."))
            st.button("Nova carga", key=f"nova_{seq}", on_click=nova_carga, type="primary")
        else:
            if n_err:
                st.error("Corrija os ERROS acima para habilitar a gravação.")
            elif not editor:
                st.warning("Seu usuário não tem permissão para gravar.")
            gravou = False
            b1, b2, _ = st.columns([1, 1, 3])
            b2.button("Cancelar", key=f"cancelar_{seq}", on_click=nova_carga)
            if b1.button("Gravar carga no Snowflake", type="primary", disabled=bloqueado, key=f"gravar_{seq}"):
                meta = {"nome": arquivo.name, "controles": {k: v for k, v in controles.items() if v}}
                try:
                    with st.spinner(f"Gravando {fmt_int(len(comp['gravar']))} linhas..."):
                        id_carga = gravar_carga(destino, analise, meta, login, role, observacao)
                    r = comp["resumo"]
                    st.session_state["ultimo_hash_gravado"] = analise["hash"]
                    st.session_state["msg_carga"] = (
                        f"Carga concluída: {fmt_int(len(comp['gravar']))} linha(s) gravada(s) — "
                        f"{fmt_int(r['incluidos'])} incluída(s), {fmt_int(r['alterados'])} alterada(s), "
                        f"{fmt_int(r['removidos'])} removida(s). ID_CARGA: {id_carga}")
                    gravou = True
                except Exception as e:
                    st.error(f"A carga falhou e foi revertida (status ERRO na tabela de cargas): {e}")
            if gravou:
                rerun()      # fora do try: o rerun lança uma exceção interna do Streamlit

# --------------------------------------------------------------------------------------
# Versões vigentes
# --------------------------------------------------------------------------------------
with aba_vig:
    if not objetos_ok:
        st.info("Crie os objetos de destino para consultar as versões vigentes.")
    else:
        v1, v2 = st.columns([2, 3])
        lv = v1.selectbox("Layout", LAYOUTS, format_func=lambda x: x.titulo, key="layout_vig")
        busca = v2.text_input("Buscar em qualquer coluna", key="busca_vig")
        mostrar_pii = st.checkbox("Mostrar nome e celular completos", value=False, key="pii_vig",
                                  help="Desmarcado: sem nome e com celular mascarado (igual à view SEM_PII).")
        try:
            vdf = q_vigente(destino.vigente(lv), lv.coluna_periodo, LIMITE_LINHAS_TELA)
        except Exception as e:
            st.error(f"Não foi possível consultar {destino.vigente(lv)}: {e}")
            vdf = pd.DataFrame()
        if vdf.empty:
            st.info("Nenhuma linha vigente ainda para este layout.")
        else:
            if not mostrar_pii:
                vdf = mascarar_pii(vdf, lv)
            if busca.strip():
                alvo = busca.strip().lower()
                vdf = vdf[vdf.astype(str).apply(lambda s: s.str.lower().str.contains(alvo, regex=False, na=False))
                          .any(axis=1)]
            k = st.columns(3)
            k[0].metric("Linhas vigentes", fmt_int(len(vdf)))
            k[1].metric("NPS (linhas exibidas)", f"{calc_nps(vdf['NPS'])}".replace(".", ",") if len(vdf) else "—")
            if len(vdf):
                dts = _datas(vdf[lv.coluna_periodo]).dropna()
                k[2].metric("Período", f"{min(dts):%d/%m/%Y} a {max(dts):%d/%m/%Y}" if len(dts) else "—")
            st.dataframe(vdf, use_container_width=True, hide_index=True)
            st.download_button("Baixar CSV", data=vdf.to_csv(index=False, sep=";").encode("utf-8-sig"),
                               file_name=f"vigente_{lv.codigo.lower()}.csv", mime="text/csv", key="dl_vig")
            st.caption(f"View: `{destino.vigente(lv)}` · sem dados pessoais: `{destino.fq(destino.n_sem_pii(lv))}`")

# --------------------------------------------------------------------------------------
# Histórico
# --------------------------------------------------------------------------------------
with aba_hist:
    if not objetos_ok:
        st.info("Crie os objetos de destino para ver o histórico.")
    else:
        if st.button("Atualizar", key="atualizar_hist"):
            limpar_caches()
        hist = q_historico(destino.cargas)
        if hist.empty:
            st.info("Nenhuma carga registrada.")
        else:
            h1, h2, h3 = st.columns(3)
            f_l = h1.multiselect("Layout", sorted(hist["LAYOUT"].unique()), default=sorted(hist["LAYOUT"].unique()),
                                 key="h_layout")
            f_s = h2.multiselect("Status", sorted(hist["STATUS"].unique()), default=sorted(hist["STATUS"].unique()),
                                 key="h_status")
            f_u = h3.multiselect("Login", sorted(hist["LOGIN_USUARIO"].unique()),
                                 default=sorted(hist["LOGIN_USUARIO"].unique()), key="h_login")
            hf = hist[hist["LAYOUT"].isin(f_l) & hist["STATUS"].isin(f_s) & hist["LOGIN_USUARIO"].isin(f_u)] \
                .reset_index(drop=True)
            sel = st.dataframe(hf, use_container_width=True, hide_index=True, on_select="rerun",
                               selection_mode="single-row")
            linhas_sel = sel.get("selection", {}).get("rows", []) if sel else []
            if linhas_sel:
                id_sel = hf.iloc[linhas_sel[0]]["ID_CARGA"]
                st.subheader(f"Carga {id_sel[:8]}…")
                t_val, t_alt = st.tabs(["Validações", "Alterações"])
                with t_val:
                    st.dataframe(q_detalhe(destino.validacoes, id_sel, "ETAPA, NIVEL, REGRA"),
                                 use_container_width=True, hide_index=True)
                with t_alt:
                    st.dataframe(q_detalhe(destino.alteracoes, id_sel, "TIPO_ALTERACAO, CHAVE_LINHA, CAMPO"),
                                 use_container_width=True, hide_index=True)
            else:
                st.caption("Selecione uma carga para ver validações e alterações.")

# --------------------------------------------------------------------------------------
# Regras de negócio (geradas da definição)
# --------------------------------------------------------------------------------------
with aba_regras:
    st.subheader("Regras de validação")
    st.caption("ERRO é o único nível que bloqueia a gravação. CRÍTICO marca FLAG_CRITICA na linha; ALERTA marca "
               "FLAG_ALERTA; INFO e OK só informam. O nível de cada regra está declarado no código.")
    st.dataframe(pd.DataFrame([{"Etapa": r.etapa, "Regra": r.id, "Nível": r.nivel, "Descrição": r.descricao}
                               for r in REGRAS]), use_container_width=True, hide_index=True)
    st.subheader("Limites parametrizados")
    st.dataframe(pd.DataFrame([
        {"Parâmetro": "LIMITE_QUEDA_PCT", "Valor": LIMITE_QUEDA_PCT, "Efeito": "CP02: queda de linhas no mesmo período"},
        {"Parâmetro": "LIMITE_REMOVIDOS_PCT", "Valor": LIMITE_REMOVIDOS_PCT, "Efeito": "CP03: removidos sobre o vigente"},
        {"Parâmetro": "LIMITE_VARIACAO_NPS", "Valor": LIMITE_VARIACAO_NPS, "Efeito": "CP04: variação de NPS (pontos)"},
        {"Parâmetro": "MIN_LINHAS_COMPARACAO", "Valor": MIN_LINHAS_COMPARACAO, "Efeito": "mínimo de linhas para avaliar NPS"},
        {"Parâmetro": "LIMITE_LACUNA_DIAS", "Valor": LIMITE_LACUNA_DIAS, "Efeito": "CP06: dias sem cobertura"},
        {"Parâmetro": "TOLERANCIA_TOTAL_NPS", "Valor": TOLERANCIA_TOTAL_NPS, "Efeito": "CT15: tolerância do NPS informado"},
    ]), use_container_width=True, hide_index=True)
    for lay in LAYOUTS:
        st.subheader(f"Layout {lay.codigo} · {lay.titulo}")
        st.markdown(
            f"- **Origem:** {lay.origem}\n- **Modo padrão:** {lay.modo_padrao} · **modos:** {', '.join(lay.modos)}\n"
            f"- **Chave:** " + (f"`{', '.join(c.tabela for c in lay.colunas if c.chave)}`, repetida = {lay.chave_repetida}"
                                if not lay.chave_derivada else
                                "hash de " + ", ".join(f"`{x}`" for x in lay.chave_derivada) + " + nº da ocorrência")
            + f"\n- **Granularidade:** uma linha = uma resposta de NPS\n- **Totais de controle:** {', '.join(lay.totais)}"
            + (f"\n- **Casos conhecidos:** {lay.casos_conhecidos}" if lay.casos_conhecidos else ""))
        st.dataframe(pd.DataFrame([{
            "No arquivo": c.arquivo[:60] + ("…" if len(c.arquivo) > 60 else ""), "Na tabela": c.tabela, "Tipo": c.tipo,
            "Obrigatória": "S" if c.obrigatoria else "N", "Tamanho": c.tamanho or "", "Formato": c.formato or c.regex,
            "Domínio": ", ".join(c.dominio), "Normalização": ", ".join(c.normalizacao), "Chave": "S" if c.chave else "",
            "No hash": "S" if c.no_hash else "N", "Dado pessoal": c.pii, "Observação": c.nota} for c in lay.colunas]),
            use_container_width=True, hide_index=True)

# --------------------------------------------------------------------------------------
# Configuração
# --------------------------------------------------------------------------------------
with aba_cfg:
    st.subheader("Parâmetros do app")
    st.dataframe(pd.DataFrame([
        {"Parâmetro": "DATABASE.SCHEMA", "Valor": f"{DATABASE}.{SCHEMA}"}, {"Parâmetro": "PREFIXO", "Valor": PREFIXO},
        {"Parâmetro": "ROLES_EDITORES", "Valor": ", ".join(ROLES_EDITORES) or "(vazio)"},
        {"Parâmetro": "USUARIOS_EDITORES", "Valor": ", ".join(USUARIOS_EDITORES) or "(vazio)"},
        {"Parâmetro": "Sessão atual", "Valor": f"{login} · role {role or '—'} · "
                                               f"{'pode gravar' if editor else 'só consulta e pré-análise'}"},
        {"Parâmetro": "Fuso", "Valor": FUSO}, {"Parâmetro": "APP_VERSAO", "Valor": APP_VERSAO}]),
        use_container_width=True, hide_index=True)
    if not ROLES_EDITORES and not USUARIOS_EDITORES:
        st.warning("ROLES_EDITORES e USUARIOS_EDITORES estão vazios: qualquer usuário do app pode gravar.")
    st.subheader("Estado dos objetos")
    tipo_esp = {n: "Tabela" for n in destino.nomes_tabelas()} | {n: "View" for n in destino.nomes_views()}
    linhas_obj = []
    for n, t in tipo_esp.items():
        ex = estrutura["existentes"].get(n)
        linhas_obj.append({"Objeto": destino.fq(n), "Esperado": t, "Existe": "Sim" if ex else "Não",
                           "Colunas faltando": ", ".join(estrutura["faltam_colunas"].get(n, [])) or ""})
    st.dataframe(pd.DataFrame(linhas_obj), use_container_width=True, hide_index=True)
    if objetos_ok:
        st.subheader("Volume")
        vol = [{"Tabela": n, "Linhas": q_contagem(destino.fq(n))} for n in
               [destino.n_cargas, destino.n_validacoes, destino.n_alteracoes] + [destino.n_dados(x) for x in LAYOUTS]]
        st.dataframe(pd.DataFrame(vol), use_container_width=True, hide_index=True)

# --------------------------------------------------------------------------------------
# DDL e estrutura
# --------------------------------------------------------------------------------------
with aba_ddl:
    st.caption("DDL completo gerado das definições de layout. Idempotente: tabelas com IF NOT EXISTS e views com "
               "CREATE OR REPLACE.")
    script = ";\n\n".join(ddl_completo(destino)) + ";\n"
    st.download_button("Baixar DDL (.sql)", data=script.encode("utf-8"), file_name="ddl_importacao_pesquisas_cx.sql",
                       mime="text/plain", key="dl_ddl")
    st.code(script, language="sql")
    st.subheader("Verificador de estrutura")
    if st.button("Verificar agora", key="verificar"):
        estrutura = estrutura_atual(forcar=True)
    if estrutura["ok"]:
        st.success("Todos os objetos e colunas esperados existem.")
    else:
        if estrutura["faltam_objetos"]:
            st.error("Objetos ausentes: " + ", ".join(estrutura["faltam_objetos"]))
        for t, cs in estrutura["faltam_colunas"].items():
            st.error(f"{t}: colunas ausentes {', '.join(cs)}")
        if editor and st.button("Criar/atualizar estrutura", key="migrar"):
            migrou = False
            try:
                migrar_estrutura(destino, estrutura)
                estrutura_atual(forcar=True)
                migrou = True
            except Exception as e:
                st.error(f"Falha ao atualizar a estrutura: {e}")
            if migrou:
                rerun()

# --------------------------------------------------------------------------------------
# Controle de versão
# --------------------------------------------------------------------------------------
with aba_versao:
    st.metric("APP_VERSAO", APP_VERSAO)
    st.dataframe(pd.DataFrame(RELEASES, columns=["Versão", "Data", "Mudanças"]), use_container_width=True,
                 hide_index=True)
    st.caption("A versão do app que gravou cada carga fica em APP_VERSAO na tabela de cargas. Se a definição do "
               "hash de um layout mudar, suba a versão: a primeira carga seguinte marca as linhas como ALTERADO.")
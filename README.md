# DBT_CX

Projeto dbt do CX da AFIP (NPS das pesquisas de Sono e Check-up). Roda no Snowflake (Workspaces, dbt Projects on Snowflake).

## Fluxo dos dados
```
Streamlit (app/) → RAW (views *_VIGENTE) → STG → TRUSTED → REFINED → (relatório por e-mail, a construir)
```

## Modelos
| Camada | Modelo | O que faz |
|---|---|---|
| STG | `stg_cx_pesq_sono`, `stg_cx_pesq_checkup` | limpa e padroniza |
| TRUSTED | `trs_cx_nps_resposta` | une Sono e Check-up, grupo de NPS, marca duplicata |
| REFINED | `fct_cx_nps_resposta` | respostas válidas, sem dado pessoal |
| REFINED | `fct_cx_nps_mensal` | NPS por unidade e mês, variação, base pequena |
| REFINED | `fct_cx_nps_acumulado_ano` | NPS acumulado do ano por unidade |
| Seed | `dim_cx_unidade` | lista das unidades |

## Checklist operacional (primeira vez)
1. Rodar `Setup_CX.sql` no Snowsight (resource monitor, warehouse, schemas).
2. No workspace: apagar a pasta antiga `models/cx` e subir os arquivos novos.
3. Mover `AGENTS.md` para a raiz do workspace.
4. **Deps** com a EAI `DBT_DEPS_EAI` (baixa o dbt_utils).
5. **Compile**.
6. Argumentos `seed --select dim_cx_unidade` (carrega a lista de unidades).
7. **Run** com `--select stg+` (ou por camada: `--select stg`, `--select trusted`, `--select refined`).
8. **Test**.
9. Conferir os números de referência (ver `docs/estado_projeto.md`).
10. **Deploy** em `DB_CX.APP`, nome `DBT_CX`, EAI `DBT_DEPS_EAI`.
11. Só então rodar `Limpeza_CX.sql`.

## Rotina
- Carga nova no Streamlit → rodar o dbt (`build`) → conferir o relatório.
- Unidade nova: linha nova em `seeds/dim_cx_unidade.csv` e `seed --select dim_cx_unidade`.
- Agendamento (depois): `EXECUTE DBT PROJECT DB_CX.APP.DBT_CX ARGS='build --target dev'`.

## Segurança
Sem senha em arquivo. E-mails de destinatários nunca no git. Nunca enviar e-mail real nem ligar task sem pedido explícito.

-- Reconciliação: a soma das respostas nos agregados (mensal e acumulado do ano)
-- é igual ao total de respostas da fato.

with fato as (

    select count(*) as qt from {{ ref('fct_cx_nps_resposta') }}

),

mensal as (

    select sum(qt_respostas) as qt from {{ ref('fct_cx_nps_mensal') }}

),

ano as (

    select sum(qt_respostas) as qt from {{ ref('fct_cx_nps_acumulado_ano') }}

)

select fato.qt as qt_fato, mensal.qt as qt_mensal, ano.qt as qt_ano
from fato
cross join mensal
cross join ano
where fato.qt <> mensal.qt
   or fato.qt <> ano.qt

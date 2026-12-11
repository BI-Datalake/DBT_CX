-- NPS acumulado no ano, por unidade. Alimenta o bloco "como o NPS se forma" do relatório.
-- Grão: ds_unidade + nr_ano.
-- Sem regra nova: só agrega a fct_cx_nps_resposta.

with resposta as (

    select * from {{ ref('fct_cx_nps_resposta') }}

),

ano as (

    select
        ds_frente,
        ds_unidade,
        year(dt_mes_referencia)                             as nr_ano,
        min(dt_mes_referencia)                              as dt_primeiro_mes,
        max(dt_mes_referencia)                              as dt_ultimo_mes,
        count(*)                                            as qt_respostas,
        count_if(ds_grupo_nps = 'PROMOTOR')                 as qt_promotores,
        count_if(ds_grupo_nps = 'NEUTRO')                   as qt_neutros,
        count_if(ds_grupo_nps = 'DETRATOR')                 as qt_detratores
    from resposta
    group by 1, 2, 3

),

final as (

    select
        *,
        round(qt_promotores * 100.0 / qt_respostas, 1)      as pc_promotores,
        round(qt_neutros    * 100.0 / qt_respostas, 1)      as pc_neutros,
        round(qt_detratores * 100.0 / qt_respostas, 1)      as pc_detratores,
        round((qt_promotores - qt_detratores) * 100.0 / qt_respostas, 1) as vl_nps
    from ano

)

select * from final

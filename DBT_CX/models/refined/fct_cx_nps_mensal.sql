-- NPS por unidade e mês, com variação contra o mês calendário anterior.
-- Grão: ds_unidade + dt_mes_referencia.
-- NPS = (promotores - detratores) / total de respostas * 100. Neutros só entram no total.
-- Base pequena: menos de var('cx_base_pequena') respostas no mês (padrão 30).
-- Sem regra nova: só agrega a fct_cx_nps_resposta.

with resposta as (

    select * from {{ ref('fct_cx_nps_resposta') }}

),

mes as (

    select
        ds_frente,
        ds_unidade,
        dt_mes_referencia,
        count(*)                                            as qt_respostas,
        count_if(ds_grupo_nps = 'PROMOTOR')                 as qt_promotores,
        count_if(ds_grupo_nps = 'NEUTRO')                   as qt_neutros,
        count_if(ds_grupo_nps = 'DETRATOR')                 as qt_detratores
    from resposta
    group by 1, 2, 3

),

calc as (

    select
        *,
        round(qt_promotores * 100.0 / qt_respostas, 1)      as pc_promotores,
        round(qt_neutros    * 100.0 / qt_respostas, 1)      as pc_neutros,
        round(qt_detratores * 100.0 / qt_respostas, 1)      as pc_detratores,
        round((qt_promotores - qt_detratores) * 100.0 / qt_respostas, 1) as vl_nps,
        (qt_respostas < {{ var('cx_base_pequena') }})       as fl_base_pequena
    from mes

),

final as (

    select
        c.*,
        a.vl_nps                                            as vl_nps_mes_anterior,
        round(c.vl_nps - a.vl_nps, 1)                       as vl_variacao_pts
    from calc c
    left join calc a
        on  a.ds_unidade = c.ds_unidade
        and a.dt_mes_referencia = dateadd(month, -1, c.dt_mes_referencia)

)

select * from final

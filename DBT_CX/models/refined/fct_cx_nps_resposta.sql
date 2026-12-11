-- Fato do relatório de NPS: uma linha por resposta válida.
-- Grão: id_resposta.
-- Sem dados pessoais (sem nome e sem celular), decisão de 10/12/2026.
-- Fora daqui: duplicatas prováveis e respostas sem nota. Sem regra nova: só filtra a trusted.

with trusted as (

    select * from {{ ref('trs_cx_nps_resposta') }}

),

final as (

    select
        id_resposta,
        ds_frente,
        ds_unidade,
        data_resposta,
        dt_mes_referencia,
        vl_nps,
        ds_grupo_nps,
        ds_classificacao,
        ds_comentario,
        (ds_comentario is not null)                         as fl_tem_comentario
    from trusted
    where fl_duplicata_provavel = false
      and vl_nps is not null

)

select * from final

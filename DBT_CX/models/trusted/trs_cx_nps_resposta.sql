-- Uma linha por resposta de NPS, Sono e Check-up juntos.
-- Grão: id_resposta.
-- Guarda nome e celular completos (decisão de 10/12/2026: a trusted guarda os dados pessoais;
-- a refined tira).
--
-- Regras de negócio:
--   1. Grupo de NPS (padrão de mercado, confirmado em 03/12/2026):
--      9-10 promotor, 7-8 neutro, 0-6 detrator.
--   2. Duplicidade provável (decisão de 10/12/2026): mesma unidade + dia + celular + nota.
--      Fica a primeira (menor id_resposta); as demais ganham fl_duplicata_provavel = true.
--      Resposta sem celular nunca é marcada como duplicata.
--      As duplicatas continuam aqui, para rastrear, e saem na refined.
--      Caso que motivou: par de IDs 1104053209 e 1104053464 no Sono (linhas 774 e 775 do arquivo).

with sono as (

    select * from {{ ref('stg_cx_pesq_sono') }}

),

checkup as (

    select * from {{ ref('stg_cx_pesq_checkup') }}

),

unida as (

    select * from sono
    union all by name
    select * from checkup

),

ordenada as (

    select
        *,
        case
            when nr_celular is null then 1
            else row_number() over (
                partition by ds_unidade, data_resposta, nr_celular, vl_nps
                order by id_resposta
            )
        end as nr_ocorrencia
    from unida

),

final as (

    select
        id_resposta,
        ds_frente,
        ds_unidade,
        data_resposta,
        date_trunc('month', data_resposta)                  as dt_mes_referencia,
        vl_nps,
        case
            when vl_nps >= 9 then 'PROMOTOR'
            when vl_nps >= 7 then 'NEUTRO'
            when vl_nps >= 0 then 'DETRATOR'
        end                                                 as ds_grupo_nps,
        ds_classificacao,
        ds_comentario,
        nm_cliente,
        nr_celular,
        fl_autoriza_contato,
        (nr_ocorrencia > 1)                                 as fl_duplicata_provavel,
        fl_critica,
        fl_alerta,
        cd_satisfacao_bi,
        id_carga
    from ordenada

)

select * from final

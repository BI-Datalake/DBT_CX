-- Check-up, uma linha por resposta vigente.
-- Grão: id_resposta ('CHECKUP|' + chave_linha).
-- O relatório do BI não traz ID: a chave é hash do conteúdo + ocorrência (chave_linha).
-- Mesmas colunas do stg_cx_pesq_sono, para a trusted unir os dois.

with fonte as (

    select * from {{ source('cx_raw', 'vw_cx_pesq_checkup_vigente') }}

),

final as (

    select
        'CHECKUP'                                           as ds_frente,
        'CHECKUP|' || chave_linha                           as id_resposta,
        cast(null as varchar)                               as cd_satisfacao_bi,
        id_carga,
        chave_linha,
        nr_linha_arquivo,
        data_resposta,
        {{ clean_text('nome') }}                            as nm_cliente,
        {{ clean_text("regexp_replace(celular, '[^0-9]', '')") }} as nr_celular,
        trim(unidade)                                       as ds_unidade,
        autorizacao_telefonico                              as fl_autoriza_contato,
        {{ clean_text('classificacao') }}                   as ds_classificacao,
        nps                                                 as vl_nps,
        {{ clean_text('comentario') }}                      as ds_comentario,
        flag_critica                                        as fl_critica,
        flag_alerta                                         as fl_alerta
    from fonte

)

select * from final

-- Instituto do Sono (Marselhesa e Napoleão), uma linha por resposta vigente.
-- Grão: id_resposta ('SONO|' + satisfacao_id do BI).
-- Só limpeza e padronização de nomes: texto sem espaço sobrando, celular só com dígitos.
-- Regra de negócio (grupo de NPS, duplicidade) fica na trusted.

with fonte as (

    select * from {{ source('cx_raw', 'vw_cx_pesq_sono_vigente') }}

),

final as (

    select
        'SONO'                                              as ds_frente,
        'SONO|' || satisfacao_id                            as id_resposta,
        satisfacao_id                                       as cd_satisfacao_bi,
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

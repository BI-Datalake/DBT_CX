-- Reconciliação: a fato tem exatamente as respostas da trusted que não são duplicata e têm nota.

with fato as (

    select count(*) as qt from {{ ref('fct_cx_nps_resposta') }}

),

trusted as (

    select count(*) as qt
    from {{ ref('trs_cx_nps_resposta') }}
    where fl_duplicata_provavel = false
      and vl_nps is not null

)

select fato.qt as qt_fato, trusted.qt as qt_trusted
from fato
cross join trusted
where fato.qt <> trusted.qt

-- Falha se alguma linha de NPS mensal tiver NPS fora de -100 a 100
-- ou se promotores + neutros + detratores não somarem o total de respostas.

select *
from {{ ref('fct_cx_nps_mensal') }}
where vl_nps not between -100 and 100
   or qt_promotores + qt_neutros + qt_detratores <> qt_respostas

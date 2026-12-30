{% macro cur_flag(col) %}
    case when {{ col }} is null then 'Y' else 'N' end
{% endmacro %}
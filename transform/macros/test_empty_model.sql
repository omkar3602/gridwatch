{% test empty_model(model) %}
select * from {{ model }}
{% endtest %}

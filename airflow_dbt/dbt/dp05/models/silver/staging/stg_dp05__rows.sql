/*
    All vintages stacked into one relation. No business logic here on purpose:
    keeping staging dumb means the label-path logic below has exactly one input
    shape, regardless of how many bronze tables exist.
*/
{{ union_bronze_years([
    'survey_year',
    'dataset_id',
    'source_file',
    'file_sha256',
    'geography_name',
    'source_row_number',
    'indent_level',
    'label_raw',
    'estimate_raw',
    'moe_raw',
    'percent_raw',
    'percent_moe_raw',
    'ingested_at',
]) }}

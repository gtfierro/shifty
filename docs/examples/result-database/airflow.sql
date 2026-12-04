SELECT vav.focus, vals.value AS airflow
FROM [ex:VavShape] AS vav
JOIN _shifty_result_values AS vals USING (result_id)
WHERE vals.field_name = 'airflow'
ORDER BY vav.focus, vals.value;

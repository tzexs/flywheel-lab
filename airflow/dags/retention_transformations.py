"""Airflow DAG growth_retention_transformations: the retention dbt models.

Tasks, sensors and closing tasks all come from the simplified dbt manifest; see
airflow/plugins/flywheel/dbt_dag_extended.py. One DAG per file keeps task start-up fast.
"""

from flywheel.dbt_dag_extended import transformation_dag

dag = transformation_dag("retention")
